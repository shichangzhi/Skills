#!/usr/bin/env python3
"""Transfer local Codex conversations without changing their session IDs."""

import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import hashlib
from itertools import chain
import json
import os
from pathlib import Path, PurePosixPath, PureWindowsPath
from queue import Empty, Queue
import re
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import uuid
import zipfile


from rollout import ROLLOUT_NAME, Rollouts, TransferError, canonical_id, json_line, merge, millis, read_meta, write_rollout


FORMAT = "codex-conversation-transfer"
SCHEMA_VERSION = 2
ROLLOUT_ROOTS = ("sessions", "archived_sessions")
STATE_DB = re.compile(r"state_(\d+)\.sqlite")
MANIFEST = "manifest.json"



class RpcError(TransferError):
    pass


def home_directory(args):
    configured = os.environ.get("CODEX_HOME")
    home = Path(configured or "~/.codex").expanduser().resolve()
    if not home.is_dir():
        raise TransferError(f"Codex home does not exist: {home}")
    if not configured and (thread_id := current_id()):
        sqlite_home = getattr(args, "sqlite_home", None) or os.environ.get("CODEX_SQLITE_HOME")
        database = source_database(home, sqlite_home)
        rows = indexed_rows(database, thread_id) if database else legacy_rows(home, thread_id)
        if not rows:
            raise TransferError(f"The current conversation is absent from the instance directory {home}.")
    return home


def current_id():
    value = os.environ.get("CODEX_THREAD_ID") or os.environ.get("CODEX_SESSION_ID")
    return canonical_id(value) if value else None


def source_database(home, sqlite_home):
    directory = Path(sqlite_home).expanduser().resolve() if sqlite_home else home
    candidates = [
        (int(match[1]), path)
        for path in directory.glob("state_*.sqlite")
        if (match := STATE_DB.fullmatch(path.name)) and path.is_file()
    ]
    if candidates:
        return max(candidates)[1]
    if sqlite_home:
        raise TransferError(f"No Codex state database found in {directory}")
    return None


def resolve_rollout(home, raw_path, thread_id, archived):
    root = home / ("archived_sessions" if archived else "sessions")
    indexed = Path(raw_path)
    names = [indexed.name, indexed.name + ".zst"]
    # Copied homes can retain absolute paths from the old machine.
    roots = [home / part for part in ROLLOUT_ROOTS]
    def candidates():
        yield indexed
        yield indexed.with_name(names[1])
        for name in names:
            yield from root.rglob(name)

    for path in candidates():
        path = path.resolve()
        if path.is_file() and any(path.is_relative_to(base) for base in roots):
            if path.name.endswith(".jsonl.zst"):
                return path
            if path.name.endswith(".jsonl"):
                with path.open("rb") as stream:
                    if read_meta(stream)["payload"]["id"] == thread_id:
                        return path
    raise TransferError(f"No local rollout found for {thread_id} under {home}")


def load_index(db_path, selected, uri_options):
    with closing(sqlite3.connect(db_path.as_uri() + uri_options, uri=True)) as db:
        db.row_factory = sqlite3.Row
        columns = {row[1] for row in db.execute("PRAGMA table_info(threads)")}
        if not {"id", "rollout_path", "archived", "cwd", "title"} <= columns:
            raise TransferError(f"Unsupported Codex state database: {db_path}")
        title = "COALESCE(NULLIF(name, ''), title)" if "name" in columns else "title"
        extra = ", ".join(column for column in ("project_id", "created_at_ms", "updated_at_ms",
                                                       "model_provider") if column in columns)
        query = f"SELECT id, rollout_path, archived, cwd, {title} AS name"
        if extra:
            query += ", " + extra
        query += " FROM threads"
        filters = (" WHERE id = ?", (selected,)) if selected else ("", ())
        return [dict(row) for row in db.execute(query + filters[0] + " ORDER BY id", filters[1])]


def indexed_rows(db_path, selected):
    try:
        return load_index(db_path, selected, "?mode=ro")
    except sqlite3.OperationalError:
        # Some SQLite builds cannot open a closed WAL database in read-only
        # mode until sidecars exist. Only read immutable data without a WAL.
        wal = db_path.with_name(db_path.name + "-wal")
        before = db_path.stat()
        if wal.exists():
            raise
        rows = load_index(db_path, selected, "?mode=ro&immutable=1")
        after = db_path.stat()
        if wal.exists() or (before.st_mtime_ns, before.st_size) != (after.st_mtime_ns, after.st_size):
            raise TransferError("The Codex index changed during export. Retry the export.")
        return rows


def legacy_rows(home, selected, accept_compressed=False):
    if isinstance(selected, str):
        selected = {selected}
    names = {}
    index = home / "session_index.jsonl"
    if index.is_file():
        with index.open("rb") as stream:
            for line in stream:
                try:
                    entry = json.loads(line)
                    names[entry["id"]] = entry.get("thread_name") or ""
                except (ValueError, TypeError, KeyError):
                    continue
    rows = {}
    for folder in ROLLOUT_ROOTS:
        root = home / folder
        for path in sorted(root.rglob("rollout-*.jsonl*")):
            if not path.is_file() or not path.resolve().is_relative_to(root):
                continue
            match = ROLLOUT_NAME.fullmatch(path.name)
            if selected and match and match[1] not in selected:
                continue
            if path.name.endswith(".zst"):
                if not match or not accept_compressed:
                    raise TransferError("Compressed rollouts require the source instance's state database.")
                meta = {"id": match[1]}
            elif path.suffix == ".jsonl":
                with path.open("rb") as stream:
                    meta = read_meta(stream)["payload"]
            else:
                continue
            thread_id = meta["id"]
            if selected and thread_id not in selected:
                continue
            prior = rows.get(thread_id)
            if prior and path.stat().st_mtime_ns <= Path(prior["rollout_path"]).stat().st_mtime_ns:
                continue
            rows[thread_id] = dict(id=thread_id, rollout_path=str(path),
                                   archived=folder == "archived_sessions",
                                   cwd=meta.get("cwd") or "", name=names.get(thread_id, ""))
    return list(rows.values())


def sqlite_directory(args):
    return args.sqlite_home or os.environ.get("CODEX_SQLITE_HOME")


def load_projects(db):
    projects = {}
    if not db.execute("PRAGMA table_info(projects)").fetchone():
        return projects
    sql = """SELECT p.id, p.name, r.path FROM projects p
             LEFT JOIN project_roots r ON r.project_id = p.id ORDER BY p.position, r.position"""
    for project_id, name, path in db.execute(sql):
        project = projects.setdefault(project_id, dict(id=project_id, name=name, roots=[]))
        if path:
            project["roots"].append(path)
    return projects


def existing_projects(database):
    if database is None:
        return {}
    try:
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
            return load_projects(db)
    except sqlite3.OperationalError:
        wal = database.with_name(database.name + "-wal")
        if wal.exists():
            raise
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            projects = load_projects(db)
        if wal.exists():
            raise TransferError("The Codex project index changed during export. Retry the export.")
        return projects


def project_for_path(projects, cwd):
    if not cwd or not Path(cwd).is_absolute():
        return None
    path = Path(cwd).resolve()
    matches = [(len(root.parts), entry["id"]) for entry in projects.values()
               for raw in entry["roots"] if path.is_relative_to(root := Path(raw).resolve())]
    if not matches:
        return None
    depth = max(size for size, _ in matches)
    best = {ident for size, ident in matches if size == depth}
    return next(iter(best)) if len(best) == 1 else None


def choose_project(projects, selector):
    matches = [project for project in projects.values()
               if selector == project["id"] or selector in project["roots"]]
    if not matches:
        matches = [project for project in projects.values() if selector == project["name"]]
    if len(matches) != 1:
        if matches:
            raise TransferError("More than one project matches. Use its root path or project ID. "
                                + ", ".join(str(p["roots"] or p["id"]) for p in matches))
        raise TransferError(f"Codex project not found: {selector}")
    return matches[0]


def collect_rollouts(home, args):
    selected = None
    if not args.all and not args.project:
        selected = args.thread or current_id()
        if not selected:
            raise TransferError("No current Codex thread ID. Pass --thread with a conversation UUID.")
        canonical_id(selected)
    db_path = source_database(home, sqlite_directory(args))
    rows = indexed_rows(db_path, selected) if db_path else legacy_rows(home, selected)
    projects = existing_projects(db_path)
    for row in rows:
        if row.get("project_id") not in projects:
            row["project_id"] = project_for_path(projects, row["cwd"])
    if selected and not rows:
        raise TransferError(f"Thread {selected} is absent from the instance directory {home}.")
    if args.project:
        project = choose_project(projects, args.project)
        rows = [row for row in rows if row.get("project_id") == project["id"]]
        return "project", project["name"], [project], rows
    if args.all:
        return "all", "all", list(projects.values()), rows
    project = projects.get(rows[0].get("project_id"))
    name = project["name"] if project else "projectless"
    label = clean_filename(name, 75) + "-" + clean_filename(rows[0]["name"] or selected, 120)
    return "session", label, [project] if project else [], rows


def clean_filename(value, max_bytes):
    value = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "-", value).strip(" .") or "untitled"
    value = value.encode("utf-8")[:max_bytes].decode("utf-8", errors="ignore").rstrip(" .")
    return value or "untitled"


def copy_and_hash(source, destination):
    digest = hashlib.sha256()
    for block in iter(lambda: source.read(1024 * 1024), b""):
        digest.update(block)
        destination.write(block)
    return digest.hexdigest()


def export_bundle(args):
    home = home_directory(args)
    scope, label, projects, rows = collect_rollouts(home, args)
    if scope == "project":
        label = clean_filename(label, 195)
    stamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    directory = Path(args.output_directory or (Path.home() / "Downloads")).expanduser()
    output = (directory / f"{label}-{stamp}.zip").resolve()
    if output.exists():
        raise TransferError(f"Export already exists: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    entries = []
    with TemporaryDirectory(prefix=".codex-export-", dir=output.parent) as tmp:
        staging = Path(tmp)
        staged = staging / "bundle.zip"
        rollouts = Rollouts(home, staging)
        with zipfile.ZipFile(staged, "w", zipfile.ZIP_DEFLATED) as bundle:
            staged.chmod(0o600)
            for row in rows:
                thread_id = canonical_id(row["id"])
                path = resolve_rollout(home, row["rollout_path"], thread_id, row["archived"])
                filename = f"rollouts/{thread_id}.jsonl"
                snapshot = staging / "snapshot.jsonl"
                with snapshot.open("wb") as out:
                    write_rollout(out, rollouts.standalone(path, thread_id))
                with snapshot.open("rb") as src, bundle.open(filename, "w", force_zip64=True) as dst:
                    digest = copy_and_hash(src, dst)
                entries.append(dict(id=thread_id, name=row["name"] or "", cwd=row["cwd"] or "",
                                    project_id=row.get("project_id"), archived=bool(row["archived"]),
                                    created_at_ms=row.get("created_at_ms"), updated_at_ms=row.get("updated_at_ms"),
                                    rollout=filename, sha256=digest))
            manifest = dict(format=FORMAT, version=SCHEMA_VERSION, scope=scope, projects=projects,
                            exported_at=datetime.now(timezone.utc).isoformat(), threads=entries)
            bundle.writestr(MANIFEST, json.dumps(manifest, ensure_ascii=False))
        os.link(staged, output)
    return dict(codex_home=str(home), archive=str(output), scope=scope, projects=len(projects),
                threads=len(entries), archived=sum(entry["archived"] for entry in entries))


def selected_archive(args):
    if args.file:
        return Path(args.file).expanduser().resolve()
    if not args.choose:
        raise TransferError("Provide a ZIP file path or use --choose on macOS.")
    if sys.platform != "darwin":
        raise TransferError("Pass the ZIP file path on this operating system.")
    pick = subprocess.run(
        ["/usr/bin/osascript", "-e", 'POSIX path of (choose file with prompt "Choose a Codex conversation ZIP")'],
        capture_output=True, text=True, check=False,
    )
    if pick.returncode:
        raise TransferError("No file selected.")
    return Path(pick.stdout.rstrip("\n")).resolve()


def archive_path(raw):
    windows = PureWindowsPath(raw)
    return windows if windows.is_absolute() else PurePosixPath(raw)


def validate_bundle(bundle):
    names = bundle.namelist()
    if len(names) != len(set(names)) or MANIFEST not in names:
        raise TransferError("Invalid Codex conversation archive manifest.")
    if bundle.getinfo(MANIFEST).file_size > 16 * 1024 * 1024:
        raise TransferError("Codex conversation manifest exceeds 16 MiB.")
    manifest = json.loads(bundle.read(MANIFEST))
    if not isinstance(manifest, dict) or manifest.get("format") != FORMAT or (
        type(manifest.get("version")) is not int or manifest["version"] not in (1, SCHEMA_VERSION)
    ):
        raise TransferError("Unsupported Codex conversation archive format or version.")
    entries = manifest.get("threads")
    projects = manifest.get("projects", [])
    if not isinstance(entries, list) or not isinstance(projects, list):
        raise TransferError("Invalid conversation or project list in archive.")
    if manifest["version"] == SCHEMA_VERSION:
        scope = manifest.get("scope")
        if (scope not in ("session", "project", "all")
                or (scope == "session" and (len(entries) != 1 or len(projects) > 1))
                or (scope == "project" and len(projects) != 1)):
            raise TransferError("Invalid export scope in the archive.")
    project_ids = set()
    for project in projects:
        if not isinstance(project, dict):
            raise TransferError("Invalid project in the archive.")
        ident = canonical_id(project.get("id"))
        roots = project.get("roots")
        if (ident in project_ids or not isinstance(project.get("name"), str)
                or not isinstance(roots, list) or any(
                    not isinstance(root, str) or "\x00" in root or not archive_path(root).is_absolute() for root in roots
                )):
            raise TransferError(f"Invalid archive project: {ident}")
        project_ids.add(ident)
    expected = {MANIFEST}
    ids = set()
    for entry in entries:
        if not isinstance(entry, dict):
            raise TransferError("Invalid conversation in the archive manifest.")
        thread_id = canonical_id(entry.get("id"))
        path = f"rollouts/{thread_id}.jsonl"
        name = entry.get("rollout")
        digest = entry.get("sha256")
        project_id = entry.get("project_id")
        if (thread_id in ids or name not in (path, path + ".zst")
                or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                or type(entry.get("archived")) is not bool
                or any(not isinstance(entry.get(key), str) or "\x00" in entry[key] for key in ("name", "cwd"))
                or (project_id is not None and (not isinstance(project_id, str) or project_id not in project_ids))
                or any(entry.get(key) is not None and type(entry[key]) is not int
                       for key in ("created_at_ms", "updated_at_ms"))):
            raise TransferError(f"Invalid archive manifest entry: {thread_id}")
        expected.add(name)
        ids.add(thread_id)
    if expected != set(names):
        raise TransferError("ZIP members differ from the manifest.")
    return entries, projects


def project_destinations(projects, rules):
    source_roots = {archive_path(root) for project in projects for root in project["roots"]}
    mappings = {}
    for original, target in rules:
        original_path = archive_path(original)
        target_path = Path(target).expanduser()
        if original_path not in source_roots:
            raise TransferError(f"Project root is not in the ZIP: {original}")
        if not target_path.is_absolute():
            raise TransferError(f"Target project root must be an absolute path: {target}")
        if original_path in mappings:
            raise TransferError(f"More than one target path for {original}")
        mappings[original_path] = str(target_path.resolve())
    assigned = {}
    result = []
    for project in projects:
        roots = []
        for original in project["roots"]:
            source = archive_path(original)
            target = mappings.get(source, original if Path(original).is_absolute() else None)
            if target is not None:
                key = Path(target).resolve()
                previous = assigned.setdefault(key, source)
                if previous != source and (previous in mappings or source in mappings):
                    raise TransferError(f"Different project roots map to the same directory: {target}")
            roots.append(target)
        result.append(dict(project, roots=roots, source_roots=project["roots"]))
    return result


class AppServer:
    def __init__(self, executable, home, timeout, sqlite_home=None):
        self.executable = executable
        self.home = home
        self.timeout = timeout
        self.sqlite_home = sqlite_home
        self.responses = Queue()
        self.request_id = 0

    def __enter__(self):
        env = dict(os.environ, CODEX_HOME=str(self.home))
        env.pop("CODEX_THREAD_ID", None)
        env.pop("CODEX_SESSION_ID", None)
        if self.sqlite_home:
            env["CODEX_SQLITE_HOME"] = str(self.sqlite_home)
        self.process = subprocess.Popen(
            [self.executable, "app-server"], cwd=self.home, env=env,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, encoding="utf-8",
        )
        Thread(target=self.read_messages, daemon=True).start()
        try:
            result = self.call("initialize", clientInfo={"name": FORMAT, "version": "1.0.0"},
                               capabilities={"experimentalApi": True})
            if Path(result.get("codexHome") or ".").resolve() != self.home:
                raise TransferError(f"Codex app-server did not confirm destination {self.home}")
            self.send({"method": "initialized"})
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        try:
            self.process.stdin.close()
        except BrokenPipeError:
            pass
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        self.process.stdout.close()

    def read_messages(self):
        try:
            for line in self.process.stdout:
                message = json.loads(line)
                if "id" in message and ("result" in message or "error" in message):
                    self.responses.put(message)
        except (OSError, ValueError) as exc:
            self.responses.put(exc)
        finally:
            self.responses.put(None)

    def send(self, message):
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def call(self, method, **params):
        self.request_id += 1
        self.send(dict(id=self.request_id, method=method, params=params))
        try:
            response = self.responses.get(timeout=self.timeout)
        except Empty:
            raise TransferError(f"Codex app-server timed out on {method}") from None
        if not isinstance(response, dict) or response.get("id") != self.request_id:
            raise TransferError(f"Codex app-server stopped or returned an invalid response on {method}")
        if "error" in response:
            raise RpcError(f"{method}: {response['error'].get('message', 'Codex RPC error')}")
        return response["result"]


@contextmanager
def import_lock(path):
    descriptor = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise TransferError(f"Could not acquire the import lock for {path.parent}: {exc}") from exc
        yield
    finally:
        os.close(descriptor)


def target_rows(home, database, ids):
    if not ids:
        return {}
    rows = indexed_rows(database, None) if database else []
    result = {row["id"]: row for row in rows if row["id"] in ids}
    missing = ids - result.keys()
    if missing:
        for row in legacy_rows(home, missing, accept_compressed=True):
            result[row["id"]] = dict(row, unindexed=True)
    return result


def rollout_revision(path):
    try:
        stat = path.stat()
    except FileNotFoundError:
        return None
    return [stat.st_size, stat.st_mtime_ns]


def import_plan(home, database, archive, entries, projects):
    rows = target_rows(home, database, {entry["id"] for entry in entries})
    conflicts = []
    for entry in entries:
        row = rows.get(entry["id"])
        if row:
            conflicts.append(dict(id=entry["id"], local_name=row["name"], imported_name=entry["name"]))
    missing = []
    root_pairs = {(original, target) for project in projects
                  for original, target in zip(project["source_roots"], project["roots"])}
    for path in sorted({target for _, target in root_pairs if target is not None}):
        directory = Path(path)
        if not directory.is_dir():
            if directory.exists() or directory.is_symlink():
                raise TransferError(f"Project root is not a directory: {path}")
            if any(parent.exists() and not parent.is_dir() for parent in directory.parents):
                raise TransferError(f"A parent of the project root is not a directory: {path}")
            missing.append(path)
    def row_identity(row):
        path = Path(row["rollout_path"])
        if not path.is_file():
            path = path.with_name(path.name + ".zst")
        return [row["id"], row["name"], row["archived"], row["cwd"], row.get("project_id"),
                row["rollout_path"], rollout_revision(path) if path.is_file() else None]
    revision = [str(home), str(archive), list(entries), list(projects), missing,
                [row_identity(row) for row in rows.values()]]
    plan_id = hashlib.sha256(json_line(revision)).hexdigest()
    result = dict(codex_home=str(home), archive=str(archive), plan_id=plan_id,
                  projects=len(projects), threads=len(entries),
                  archived=sum(entry["archived"] for entry in entries),
                  missing_directories=missing, conflicts=conflicts,
                  unmapped_roots=sorted({original for original, target in root_pairs if target is None}),
                  root_mappings=[dict(source=original, target=target) for original, target in sorted(root_pairs)
                                 if target is not None and original != target])
    return result, rows


def choices(args, plan):
    policies = {}
    valid_conflicts = {row["id"] for row in plan["conflicts"]}
    for rule in args.conflict_for:
        ident, separator, choice = rule.partition("=")
        if not separator or ident not in valid_conflicts or choice not in ("keep", "replace", "merge"):
            raise TransferError(f"Invalid conflict choice: {rule}")
        if ident in policies:
            raise TransferError(f"More than one conflict choice for {ident}")
        policies[ident] = choice
    missing_policy = args.missing_directories
    if plan["missing_directories"] and not missing_policy and sys.stdin.isatty():
        print("\n".join(f"Missing project directory: {path}" for path in plan["missing_directories"]),
              file=sys.stderr)
        value = input("1. Create empty directories   2. Cancel   [1/2] ").strip()
        missing_policy = {"1": "create", "2": "cancel"}.get(value)
    if missing_policy == "cancel":
        return missing_policy, policies, []
    options = {"1": "keep", "2": "replace", "3": "merge"}
    pending = [conflict for conflict in plan["conflicts"] if conflict["id"] not in policies]
    default_policy = args.conflict
    if not default_policy and len(pending) > 1 and sys.stdin.isatty():
        for conflict in pending:
            print(f"{conflict['id']}: {conflict['local_name']} / {conflict['imported_name']}", file=sys.stderr)
        value = input("1. Keep all local   2. Replace all   3. Merge all   4. Decide individually   [1/2/3/4] ").strip()
        if value != "4" and value not in options:
            return missing_policy, policies, [conflict["id"] for conflict in pending]
        default_policy = options.get(value)
    unanswered = []
    for conflict in pending:
        ident = conflict["id"]
        policy = default_policy
        if not policy and sys.stdin.isatty():
            print(f"{ident}: {conflict['local_name']} / {conflict['imported_name']}", file=sys.stderr)
            value = input("1. Keep local   2. Replace with imported   3. Merge   [1/2/3] ").strip()
            policy = options.get(value)
        if policy:
            policies[ident] = policy
        else:
            unanswered.append(ident)
    return missing_policy, policies, unanswered


def project_roots_key(roots):
    return tuple(sorted(str(Path(root).resolve()) for root in roots))


def import_projects(db, projects):
    existing = load_projects(db)
    mapped = {}
    by_roots = {}
    for existing_project in existing.values():
        roots = project_roots_key(existing_project["roots"])
        if roots:
            by_roots.setdefault(roots, existing_project["id"])
    position = db.execute("SELECT COALESCE(MAX(position), -1) FROM projects").fetchone()[0]
    now = int(datetime.now(timezone.utc).timestamp() * 1000)
    for project in projects:
        roots = project_roots_key(project["roots"])
        ident = project["id"]
        same = by_roots.get(roots) if roots else ident if ident in existing and not existing[ident]["roots"] else None
        if same:
            mapped[ident] = same
            continue
        target_id = ident if ident not in existing else str(uuid.uuid4())
        position += 1
        db.execute("INSERT INTO projects (id, name, position, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?)",
                   (target_id, project["name"], position, now, now))
        db.executemany("INSERT INTO project_roots (project_id, position, path) VALUES (?, ?, ?)",
                       ((target_id, i, root) for i, root in enumerate(project["roots"])))
        mapped[ident] = target_id
        existing[target_id] = project
        if roots:
            by_roots[roots] = target_id
    return mapped


def mapped_directory(raw, project):
    if not project or not raw:
        return None
    original = archive_path(raw)
    matches = []
    for old, new in zip(project["source_roots"], project["roots"]):
        root = archive_path(old)
        if original.is_absolute() and original.is_relative_to(root):
            matches.append((len(root.parts), root, Path(new)))
    if not matches:
        return None
    _, original_root, target_root = max(matches, key=lambda match: match[0])
    mapped = target_root.joinpath(*original.relative_to(original_root).parts).resolve()
    if mapped.is_relative_to(target_root.resolve()) and mapped.is_dir():
        return mapped
    return target_root


def choose_cwd(entry, project, fallback):
    mapped = mapped_directory(entry["cwd"], project)
    if mapped is not None:
        return mapped
    original = Path(entry["cwd"])
    if original.is_absolute() and original.is_dir():
        return original
    if project and project["roots"]:
        return Path(project["roots"][0])
    return fallback


def stored_rollout(home, row):
    return resolve_rollout(home, row["rollout_path"], row["id"], row["archived"])


def extract_bundle(bundle, entries, scratch, rollouts):
    paths = {}
    for entry in entries:
        path = scratch / Path(entry["rollout"]).name
        with bundle.open(entry["rollout"]) as source, path.open("wb") as out:
            if copy_and_hash(source, out) != entry["sha256"]:
                raise TransferError(f"Checksum mismatch for {entry['id']}")
        plain = rollouts.plain(path)
        with plain.open("rb") as source:
            header = read_meta(source)
        if header["payload"]["id"] != entry["id"]:
            raise TransferError(f"Rollout UUID does not match the archive: {entry['id']}")
        if header["payload"].get("history_base"):
            raise TransferError(f"Archive lacks inherited history for {entry['id']}. Re-export with the updated skill.")
        paths[entry["id"]] = plain
    return paths


def portable_header(header, cwd, provider, local_header=None, merged=False):
    meta = header["payload"]
    for key in ("history_base", "base_instructions", "subagent_history_start_ordinal",
                "parent_thread_id", "attached_thread", "creator_user_id", "creator_account_id"):
        meta.pop(key, None)
    meta["account_scoped"] = True
    if local_header:
        for key in ("creator_user_id", "creator_account_id"):
            if local_header["payload"].get(key):
                meta[key] = local_header["payload"][key]
    meta.update(cwd=str(cwd), runtime_workspace_roots=[str(cwd)], session_id=meta["id"],
                model_provider=provider)
    meta.setdefault("originator", "Codex Desktop")
    meta.setdefault("cli_version", "")
    meta.setdefault("source", "vscode")
    if merged:
        meta["history_mode"] = "paginated"
    return header


def rollout_destination(home, ident, archived, created, replace):
    when = datetime.fromtimestamp(created / 1000, timezone.utc).astimezone()
    prefix = when.strftime("%Y-%m-%dT%H-%M-%S")
    root = home / ("archived_sessions" if archived else "sessions")
    if not archived:
        root = root / when.strftime("%Y/%m/%d")
    base = f"rollout-{prefix}-{ident}"
    if replace:
        # Give the updated rollout a new physical ID. The previous file can
        # still be an ancestor of another thread and retains its projection.
        base += f"_{uuid.uuid4()}"
    return root / f"{base}.jsonl"


def table_columns(db, table):
    return {row[1] for row in db.execute(f"PRAGMA table_info({table})")}


def thread_data(row, entry, header, path, cwd, project_id, last_ms):
    meta = header["payload"]
    created = row.get("created_at_ms") or entry.get("created_at_ms") or millis(meta.get("timestamp")) or last_ms
    updated = max(created, last_ms or entry.get("updated_at_ms") or created)
    raw_source = meta.get("source") or "vscode"
    source = raw_source if isinstance(raw_source, str) else json.dumps(raw_source, separators=(",", ":"))
    mode = meta.get("history_mode") or "legacy"
    return dict(id=entry["id"], rollout_path=str(path), cwd=str(cwd), project_id=project_id,
                name=entry["name"] or None, title=entry["name"], preview=entry["name"],
                first_user_message=entry["name"], has_user_event=1, source=source,
                model_provider=meta.get("model_provider") or row.get("model_provider") or "openai",
                archived=int(entry["archived"]), archived_at=updated // 1000 if entry["archived"] else None,
                created_at=created // 1000, updated_at=updated // 1000, recency_at=updated // 1000,
                created_at_ms=created, updated_at_ms=updated, recency_at_ms=updated,
                history_mode=mode, creator_user_id=meta.get("creator_user_id"),
                creator_account_id=meta.get("creator_account_id"), thread_source=meta.get("thread_source"),
                originator=meta.get("originator") or "Codex Desktop", cli_version=meta.get("cli_version") or "")


def write_thread(db, columns, data, replace):
    values = {key: value for key, value in data.items() if key in columns}
    if replace:
        thread_id = values.pop("id")
        sql = "UPDATE threads SET " + ", ".join(f"{key}=?" for key in values) + " WHERE id=?"
        db.execute(sql, (*values.values(), thread_id))
        if table_columns(db, "thread_read_receipts"):
            db.execute("DELETE FROM thread_read_receipts WHERE thread_id=?", (thread_id,))
    else:
        values.update(sandbox_policy='{"type":"read-only"}', approval_mode="on-request")
        placeholders = ", ".join("?" for _ in values)
        db.execute(f"INSERT INTO threads ({', '.join(values)}) VALUES ({placeholders})", tuple(values.values()))


def remap_runtime_paths(rows, project):
    for row in rows:
        payload = row["payload"]
        if row["type"] == "turn_context" or (
            row["type"] == "event_msg" and payload.get("type") == "thread_settings_applied"
        ):
            settings = payload.get("thread_settings") or payload
            if isinstance(settings.get("cwd"), str):
                mapped = mapped_directory(settings["cwd"], project)
                if mapped is not None:
                    settings["cwd"] = str(mapped)
            roots = settings.get("runtime_workspace_roots")
            if isinstance(roots, list):
                settings["runtime_workspace_roots"] = [
                    str(mapped_directory(root, project) or root) if isinstance(root, str) else root
                    for root in roots
                ]
        yield row


def prepare_thread(local_rollouts, input_rollouts, path, entry, original, policy, scratch, cwd, provider, project):
    ident = entry["id"]
    local_header = None
    if original is not None:
        with local_rollouts.plain(original).open("rb") as stream:
            local_header = read_meta(stream)
    data = input_rollouts.standalone(path, ident)
    header = portable_header(next(data), cwd, provider, local_header, merged=policy == "merge")
    if project and project["source_roots"] != project["roots"]:
        data = remap_runtime_paths(data, project)
    if policy == "merge":
        local_data = local_rollouts.standalone(original, ident)
        next(local_data)
        data, changed = merge(local_data, data, header)
        if not changed:
            return None
    else:
        data = chain([header], data)
    ready = scratch / f"publish-{ident}.jsonl"
    with ready.open("wb") as out:
        ready.chmod(0o600)
        last = write_rollout(out, data, cwd)
    return ready, header, last


def ensure_project_directories(paths, created):
    for raw in paths:
        absent = []
        path = Path(raw)
        while not path.exists():
            absent.append(path)
            path = path.parent
        for parent in reversed(absent):
            try:
                parent.mkdir()
            except FileExistsError:
                if not parent.is_dir():
                    raise
            else:
                created.append(parent)


def apply_import(home, database, plan, projects, entries, policies, source_paths, fallback, scratch, provider):
    created = []
    published = []
    status = []
    project_by_id = {project["id"]: project for project in projects}
    original_revisions = {}
    local_rollouts = Rollouts(home, scratch)
    archive_rollouts = Rollouts(home, scratch)
    with closing(sqlite3.connect(database.as_uri() + "?mode=rw", uri=True)) as db:
        try:
            db.execute("BEGIN IMMEDIATE")
            latest, rows = import_plan(home, database, Path(plan["archive"]), entries, projects)
            if plan["plan_id"] != latest["plan_id"]:
                raise TransferError("Destination changed; inspect the archive again before importing.")
            columns = table_columns(db, "threads")
            if not {"id", "rollout_path", "project_id", "history_mode", "recency_at_ms"} <= columns:
                raise TransferError("This Codex state database does not support project-aware restoration.")
            ensure_project_directories(plan["missing_directories"], created)
            mappings = import_projects(db, projects)
            indexed_projects = load_projects(db) if mappings else {}
            restored_projects = [indexed_projects[ident] for ident in dict.fromkeys(mappings.values())]
            for entry in entries:
                ident = entry["id"]
                row = rows.get(ident)
                policy = policies.get(ident)
                if policy == "keep":
                    status.append(dict(id=ident, status="kept", project_id=row.get("project_id")))
                    continue
                project = project_by_id.get(entry.get("project_id"))
                project_id = mappings.get(entry.get("project_id"))
                current_entry = entry
                if policy == "merge":
                    current_entry = dict(entry, archived=bool(row["archived"]), name=row["name"] or entry["name"])
                    project_id = row.get("project_id") or project_id
                cwd = choose_cwd(current_entry, project, fallback)
                if policy == "merge" and Path(row["cwd"]).is_absolute() and Path(row["cwd"]).is_dir():
                    cwd = Path(row["cwd"])
                original = stored_rollout(home, row) if row else None
                revision = rollout_revision(original) if original is not None else None
                prepared = prepare_thread(local_rollouts, archive_rollouts, source_paths[ident],
                                          current_entry, original, policy, scratch, cwd, provider, project)
                if prepared is None:
                    status.append(dict(id=ident, status="unchanged", project_id=row.get("project_id")))
                    continue
                if original is not None:
                    original_revisions[ident] = (original, revision)
                ready, header, last = prepared
                created_at = ((row or {}).get("created_at_ms") or entry.get("created_at_ms")
                              or millis(header["payload"].get("timestamp")) or last)
                destination = rollout_destination(home, ident, current_entry["archived"], created_at, bool(row))
                if not destination.resolve().is_relative_to(home):
                    raise TransferError(f"Rollout destination is outside Codex home: {destination}")
                destination.parent.mkdir(parents=True, exist_ok=True)
                os.link(ready, destination)
                published.append(destination)
                values = thread_data(row or {}, current_entry, header, destination, cwd, project_id, last)
                write_thread(db, columns, values, bool(row and not row.get("unindexed")))
                result_status = {"merge": "merged", "replace": "replaced"}.get(policy, "imported")
                status.append(dict(id=ident, status=result_status, archived=current_entry["archived"],
                                   path=str(destination), history_mode=values["history_mode"], project_id=project_id))
            for ident, (path, revision) in original_revisions.items():
                if rollout_revision(path) != revision:
                    raise TransferError(f"Local history changed during import for {ident}. Inspect the archive again and retry.")
            db.commit()
        except BaseException:
            db.rollback()
            for path in published:
                path.unlink(missing_ok=True)
            for path in reversed(created):
                try:
                    path.rmdir()
                except OSError:
                    pass
            raise
    return status, [str(path) for path in created], restored_projects


def restore_desktop_projects(home, projects, conversations):
    path = home / ".codex-global-state.sqlite"
    if not path.is_file():
        raise TransferError(f"Codex Desktop project settings were not found in {home}.")

    types = {
        "local-projects": dict,
        "project-order": list,
        "app-server-project-id-by-legacy-project-id-by-host": dict,
        "thread-project-assignments": dict,
        "thread-project-membership-host-ids": dict,
        "projectless-thread-ids": list,
    }
    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db:
        db.execute("BEGIN IMMEDIATE")
        placeholders = ", ".join("?" for _ in types)
        saved = dict(db.execute(f"SELECT key, value FROM settings WHERE scope = 'global' AND key IN ({placeholders})",
                                tuple(types)))
        state = {key: json.loads(saved[key]) if key in saved else kind() for key, kind in types.items()}
        for key, kind in types.items():
            if not isinstance(state[key], kind):
                raise TransferError(f"Unexpected Codex Desktop project setting: {key}.")

        local_projects = state["local-projects"]
        order = state["project-order"]
        host_mappings = state["app-server-project-id-by-legacy-project-id-by-host"].setdefault(f"local:{home}", {})
        if not isinstance(host_mappings, dict):
            raise TransferError(f"Unexpected Codex Desktop project mappings for {home}.")
        by_roots = {}
        for ident, project in local_projects.items():
            roots = project.get("rootPaths", [])
            if roots:
                by_roots.setdefault(project_roots_key(roots), ident)
        by_native_id = {native_id: ident for ident, native_id in host_mappings.items() if ident in local_projects}
        restored = {}
        now = int(datetime.now(timezone.utc).timestamp() * 1000)
        for project in projects:
            native_id = project["id"]
            roots = project_roots_key(project["roots"])
            ident = by_roots.get(roots) if roots else by_native_id.get(native_id)
            if ident is None:
                ident = str(uuid.uuid4())
                local_projects[ident] = dict(id=ident, name=project["name"], rootPaths=project["roots"],
                                             createdAt=now, updatedAt=now)
                order.append(ident)
                if roots:
                    by_roots[roots] = ident
            host_mappings[ident] = native_id
            restored[native_id] = dict(id=ident, name=local_projects[ident]["name"], roots=project["roots"])

        assignments = state["thread-project-assignments"]
        membership_hosts = state["thread-project-membership-host-ids"]
        projectless = state["projectless-thread-ids"]
        restored_assignments = []
        for conversation in conversations:
            project = restored.get(conversation.get("project_id"))
            if project is None:
                continue
            ident = conversation["id"]
            assignment = dict(projectKind="local", projectId=project["id"])
            if conversation["status"] in ("kept", "merged", "unchanged") and (
                (ident in assignments and assignments[ident] != assignment) or ident in projectless
            ):
                continue
            assignments[ident] = assignment
            membership_hosts[ident] = "local"
            if ident in projectless:
                projectless.remove(ident)
            restored_assignments.append(dict(id=ident, project_id=project["id"]))

        updates = [(key, json.dumps(value, ensure_ascii=False, separators=(",", ":"))) for key, value in state.items()
                   if value != (json.loads(saved[key]) if key in saved else types[key]())]
        db.executemany("""INSERT INTO settings (scope, key, value) VALUES ('global', ?, ?)
                          ON CONFLICT(scope, key) DO UPDATE SET value = excluded.value""", updates)
        db.commit()
    return dict(projects=list(restored.values()), assignments=restored_assignments, changed=bool(updates))


def materialize(server, status, provider):
    errors = []
    for entry in status:
        if entry.get("history_mode") != "paginated":
            continue
        ident = entry["id"]
        restore_archive = False
        try:
            path = entry["path"]
            if entry["archived"]:
                opened = server.call("thread/unarchive", threadId=ident)
                restore_archive = True
                path = opened["thread"]["path"]
            thread = server.call("thread/resume", threadId=ident, path=path, modelProvider=provider,
                                 excludeTurns=True)["thread"]
            if thread["id"] != ident:
                raise TransferError("Codex returned a different session ID.")
            if not restore_archive:
                server.call("thread/unsubscribe", threadId=ident)
        except (KeyError, OSError, TransferError) as exc:
            errors.append(dict(id=ident, error=str(exc)))
        finally:
            if restore_archive:
                try:
                    server.call("thread/archive", threadId=ident)
                except (OSError, TransferError) as exc:
                    errors.append(dict(id=ident, error=f"Could not restore archive status: {exc}"))
    return errors


def import_bundle(args):
    archive = selected_archive(args)
    home = home_directory(args)
    database = source_database(home, sqlite_directory(args))
    with zipfile.ZipFile(archive) as bundle:
        entries, projects = validate_bundle(bundle)
        projects = project_destinations(projects, args.map_root)
        plan, _ = import_plan(home, database, archive, entries, projects)
        if args.inspect:
            return dict(plan, status="preview")
        if args.plan_id and args.plan_id != plan["plan_id"]:
            raise TransferError("Destination changed; inspect the archive again before importing.")
        if args.missing_directories == "cancel":
            return dict(plan, status="cancelled")
        if plan["unmapped_roots"]:
            return dict(plan, status="mapping-required")
        missing_policy, policies, unanswered = choices(args, plan)
        if missing_policy == "cancel":
            return dict(plan, status="cancelled")
        if unanswered or (plan["missing_directories"] and not missing_policy):
            return dict(plan, status="choices-required", unanswered=unanswered)
        executable = shutil.which(args.codex_bin or os.environ.get("CODEX_APP_RUNTIME_CLI_PATH") or "codex")
        if not executable:
            raise TransferError("Codex CLI was not found. Provide --codex-bin.")
        if args.timeout <= 0:
            raise TransferError("--timeout must be greater than zero.")
        fallback = Path(args.cwd).expanduser().resolve() if args.cwd else Path.cwd()
        if not fallback.is_dir():
            raise TransferError(f"Working directory does not exist: {fallback}")
        with TemporaryDirectory(prefix=".conversation-transfer-", dir=home) as directory:
            scratch = Path(directory)
            reader = Rollouts(home, scratch)
            wanted = [entry for entry in entries if policies.get(entry["id"]) != "keep"]
            source_paths = extract_bundle(bundle, wanted, scratch, reader)
            sqlite_home = database.parent if database else sqlite_directory(args)
            with import_lock(home / ".conversation-transfer.lock"), AppServer(
                executable, home, args.timeout, sqlite_home
            ) as server:
                if database is None:
                    database = source_database(home, sqlite_directory(args))
                    if database is None:
                        raise TransferError("Codex did not initialize a local conversation database.")
                provider = server.call("config/read").get("config", {}).get("model_provider") or "openai"
                conversations, created, restored_projects = apply_import(
                    home, database, plan, projects, entries, policies, source_paths, fallback, scratch, provider
                )
                warnings = materialize(server, conversations, provider)
                desktop_projects = None
                project_warning = None
                if restored_projects:
                    try:
                        desktop_projects = restore_desktop_projects(home, restored_projects, conversations)
                    except (KeyError, OSError, TypeError, ValueError, sqlite3.Error, TransferError) as exc:
                        project_warning = str(exc)
        result = dict(plan, status="imported", conversations=conversations, created_directories=created)
        if warnings:
            result["history_warnings"] = warnings
        if desktop_projects is not None:
            result["desktop_projects"] = desktop_projects
        if project_warning is not None:
            result["project_warning"] = project_warning
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    export = commands.add_parser("export", help="Export local conversations to a ZIP.")
    scope = export.add_mutually_exclusive_group()
    scope.add_argument("--current", action="store_true", help="Use the current Codex thread ID.")
    scope.add_argument("--thread", help="Choose a local conversation by UUID.")
    scope.add_argument("--project", help="Export a project selected by name, root path or ID.")
    scope.add_argument("--all", action="store_true", help="Export every project and local conversation.")
    export.add_argument("--sqlite-home", help="Source SQLite directory if configured separately.")
    export.add_argument("--output-directory", help="Directory for the generated filename. Defaults to Downloads.")
    importer = commands.add_parser("import", help="Import a ZIP as native conversations.")
    files = importer.add_mutually_exclusive_group(required=True)
    files.add_argument("--file", help="Path to an archive from this skill.")
    files.add_argument("--choose", action="store_true", help="Open the macOS file picker.")
    importer.add_argument("--sqlite-home", help="Destination SQLite directory if configured separately.")
    importer.add_argument("--map-root", action="append", nargs=2, default=[], metavar=("SOURCE", "TARGET"),
                          help="Use a different destination directory for a project root from the ZIP.")
    importer.add_argument("--missing-directories", choices=("create", "cancel"))
    importer.add_argument("--conflict", choices=("keep", "replace", "merge"),
                          help="Apply one action to all ID conflicts without an individual choice.")
    importer.add_argument("--conflict-for", action="append", default=[], metavar="UUID=CHOICE")
    importer.add_argument("--plan-id", help="Apply only the same destination state shown in a preview.")
    importer.add_argument("--codex-bin", help="Codex CLI executable.")
    importer.add_argument("--cwd", help="Working directory to use for imported conversations.")
    importer.add_argument("--timeout", type=int, default=120, help="Seconds to wait for a Codex RPC.")
    importer.add_argument("--inspect", action="store_true", help="Preview project directories and session ID conflicts.")
    args = parser.parse_args()
    try:
        result = export_bundle(args) if args.command == "export" else import_bundle(args)
    except (OSError, ValueError, sqlite3.Error, subprocess.CalledProcessError,
            zipfile.BadZipFile, TransferError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
