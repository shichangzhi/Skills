"""Materialize Codex rollout ancestry and merge complete conversation turns."""

from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import uuid


class TransferError(Exception):
    pass


UUID_PATTERN = r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
ROLLOUT_NAME = re.compile(
    rf"rollout-\d{{4}}-\d{{2}}-\d{{2}}T\d{{2}}-\d{{2}}-\d{{2}}-({UUID_PATTERN})(?:_({UUID_PATTERN}))?\.jsonl(?:\.zst)?"
)


def canonical_id(value):
    try:
        parsed = str(uuid.UUID(value))
    except (TypeError, ValueError, AttributeError):
        raise TransferError("Expected a Codex thread UUID.") from None
    if value != parsed:
        raise TransferError("Thread UUID must use its canonical lowercase spelling.")
    return parsed


def json_line(value):
    return (json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


def read_meta(stream):
    first = json.loads(stream.readline())
    if (not isinstance(first, dict) or first.get("type") != "session_meta"
            or not isinstance(first.get("payload"), dict)):
        raise TransferError("Missing session_meta in Codex rollout.")
    canonical_id(first["payload"].get("id"))
    return first


def snapshot_size(stream):
    end = os.fstat(stream.fileno()).st_size
    while end:
        start = max(0, end - 65536)
        stream.seek(start)
        last_newline = stream.read(end - start).rfind(b"\n")
        if last_newline >= 0:
            stream.seek(0)
            return start + last_newline + 1
        end = start
    raise TransferError("Rollout has no complete JSONL records.")


def records(stream, end):
    for line in stream:
        end -= len(line)
        if end < 0:
            break
        try:
            row = json.loads(line)
        except ValueError:
            raise TransferError("Invalid JSONL record in Codex rollout.") from None
        if not isinstance(row, dict) or not isinstance(row.get("payload"), dict):
            raise TransferError("Invalid Codex rollout record.")
        yield row
        if not end:
            break


def millis(value):
    if isinstance(value, (int, float)):
        return int(value if value >= 10**11 else value * 1000)
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return int((parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp() * 1000)
    except (OverflowError, ValueError, OSError):
        return 0


def timestamp(milliseconds):
    return datetime.fromtimestamp(milliseconds / 1000, timezone.utc).isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")


def decompress(source, destination):
    try:
        from compression import zstd
    except ImportError:
        zstd = None
    if zstd:
        with zstd.open(source, "rb") as stream, destination.open("wb") as out:
            shutil.copyfileobj(stream, out)
        return
    try:
        import zstandard
    except ImportError:
        zstandard = None
    if zstandard:
        with source.open("rb") as stream, destination.open("wb") as out:
            zstandard.ZstdDecompressor().copy_stream(stream, out)
        return
    executable = shutil.which("zstd")
    if executable:
        with destination.open("wb") as out:
            subprocess.run([executable, "-d", "-c", str(source)], stdout=out, check=True)
        return
    node = shutil.which(os.environ.get("CODEX_MCP_NODE_PATH") or "node")
    if node:
        helper = """
const fs = require("node:fs");
const { pipeline } = require("node:stream/promises");
const { createZstdDecompress } = require("node:zlib");
if (!createZstdDecompress) process.exit(2);
pipeline(fs.createReadStream(process.argv[1]), createZstdDecompress(),
         fs.createWriteStream(process.argv[2])).catch(error => {
    console.error(error.message);
    process.exitCode = 1;
});
"""
        result = subprocess.run([node, "-e", helper, str(source), str(destination),], check=False)
        if result.returncode == 0:
            return
        if result.returncode != 2:
            raise TransferError(f"Could not decompress {source.name}")
    raise TransferError("Compressed rollouts need Python 3.14+, zstandard, zstd, or Node.js with Zstandard.")


class Rollouts:
    def __init__(self, home, scratch):
        self.home = home
        self.scratch = scratch
        self.files = None
        self.plain_files = {}

    def catalog(self):
        if self.files is None:
            self.files = {}
            for folder in ("sessions", "archived_sessions"):
                root = self.home / folder
                for path in root.rglob("rollout-*.jsonl*"):
                    match = ROLLOUT_NAME.fullmatch(path.name)
                    if match and path.is_file() and path.resolve().is_relative_to(root):
                        self.files.setdefault(match[2] or match[1], []).append(path)
        return self.files

    def plain(self, path):
        if path.suffix != ".zst":
            return path
        if path not in self.plain_files:
            destination = self.scratch / f"{uuid.uuid4()}.jsonl"
            decompress(path, destination)
            self.plain_files[path] = destination
        return self.plain_files[path]

    def ancestor(self, base):
        if not isinstance(base, dict):
            raise TransferError("Invalid rollout ancestry.")
        rollout_id = canonical_id(base.get("thread_id"))
        offset = base.get("end_byte_offset")
        ordinal = base.get("end_ordinal_exclusive")
        if type(offset) is not int or offset <= 0 or type(ordinal) is not int or ordinal < 1:
            raise TransferError(f"Invalid rollout cutoff for {rollout_id}")
        for path in self.catalog().get(rollout_id, []):
            plain = self.plain(path)
            with plain.open("rb") as stream:
                stream.seek(offset - 1)
                if stream.read(1) != b"\n":
                    continue
                next_line = stream.readline()
                if next_line and json.loads(next_line).get("ordinal") != ordinal:
                    continue
                return plain, offset
        raise TransferError(f"Missing Codex history segment {rollout_id}")

    def standalone(self, path, thread_id):
        plain = self.plain(path)
        lineage = []
        seen = set()
        end = None
        while True:
            if plain in seen:
                raise TransferError(f"Cyclic history segments for {thread_id}")
            seen.add(plain)
            with plain.open("rb") as stream:
                size = snapshot_size(stream) if end is None else end
                header = read_meta(stream)
                data_start = stream.tell()
            lineage.append((plain, data_start, size))
            if len(lineage) == 1:
                first = header
                if first["payload"]["id"] != thread_id:
                    raise TransferError(f"Rollout UUID does not match {thread_id}")
            base = header["payload"].get("history_base")
            if base is None:
                break
            plain, end = self.ancestor(base)
        meta = first["payload"]
        meta.pop("history_base", None)
        meta.pop("subagent_history_start_ordinal", None)
        def content():
            yield first
            for segment, start, end in reversed(lineage):
                if start >= end:
                    continue
                with segment.open("rb") as stream:
                    stream.seek(start)
                    for row in records(stream, end - start):
                        if row["type"] != "session_meta":
                            yield row
        return content()


def normalized(value):
    return value.replace("\r\n", "\n").strip() if isinstance(value, str) else value


def message_content(items):
    result = []
    for item in items or []:
        kind = item.get("type", "").lower()
        if kind in {"text", "input_text", "output_text"}:
            result.append(("text", normalized(item.get("text", ""))))
        else:
            encoded = json.dumps(item, sort_keys=True, ensure_ascii=False)
            result.append((kind, hashlib.sha256(encoded.encode()).hexdigest()))
    return tuple(result)


def turn_info(group):
    questions, questions_legacy, questions_response = [], [], []
    answers, answers_legacy, answers_response = [], [], []
    turn_id = None
    question_ids = set()
    time = 0
    has_final = False
    for row in group:
        payload = row["payload"]
        kind = payload.get("type")
        if row["type"] == "response_item" and kind == "message":
            content = message_content(payload.get("content"))
            if payload.get("role") == "user":
                questions_response.append(content)
            if payload.get("role") == "assistant" and payload.get("phase") in {None, "final_answer"}:
                answers_response.append(content)
            continue
        if row["type"] != "event_msg":
            continue
        if kind == "task_started":
            turn_id = payload.get("turn_id")
        elif kind in ("item_completed", "item_started"):
            item = payload.get("item", {})
            item_kind = item.get("type")
            if item_kind in ("UserMessage", "userMessage"):
                ident = item.get("id")
                if ident and ident not in question_ids:
                    questions.append(message_content(item.get("content")))
                    question_ids.add(ident)
                    time = time or millis(payload.get("started_at_ms") or row.get("timestamp"))
            if (kind == "item_completed" and item_kind in ("AgentMessage", "agentMessage")
                    and item.get("phase") in {None, "final_answer"}):
                answers.append(message_content(item.get("content") or [{"type": "text", "text": item.get("text")}]))
                has_final |= item.get("phase") == "final_answer"
        elif kind == "user_message":
            content = [{"type": "text", "text": payload.get("message", "")}]
            content.extend({"type": "image", "url": url} for url in (payload.get("images") or []))
            questions_legacy.append(message_content(content))
            time = time or millis(row.get("timestamp"))
        elif kind == "agent_message" and payload.get("phase") in {None, "final_answer"}:
            answers_legacy.append((("text", normalized(payload.get("message"))),))
            has_final |= payload.get("phase") == "final_answer"
        elif kind == "task_complete" and payload.get("last_agent_message"):
            has_final = True
            if not answers and not answers_legacy and not answers_response:
                answers_legacy.append((("text", normalized(payload["last_agent_message"])),))
    question = tuple(questions or questions_legacy or questions_response)
    answer = tuple(answers or answers_legacy or answers_response)
    when = time or millis(group[0].get("timestamp"))
    return dict(records=group, id=turn_id, question=question, answer=answer,
                question_ids=question_ids, time=when, final=has_final)


def split_turns(rows):
    before, groups, group = [], [], []
    started = False
    for row in rows:
        kind = row["payload"].get("type") if row["type"] == "event_msg" else None
        if kind == "task_started":
            if group:
                groups.append(turn_info(group))
            started = True
            group = [row]
        elif kind == "thread_rolled_back":
            if group:
                groups.append(turn_info(group))
                group = []
            count = row["payload"].get("num_turns", 0)
            if type(count) is int and count > 0:
                del groups[-count:]
        elif started:
            group.append(row)
        else:
            before.append(row)
    if group:
        groups.append(turn_info(group))
    if not started and not groups:
        # Pre-task_started rollouts have user and assistant events in sequence.
        legacy, before = before, []
        group = []
        for row in legacy:
            if row["type"] == "event_msg" and row["payload"].get("type") == "user_message":
                if group:
                    groups.append(turn_info(group))
                group = [row]
            elif group:
                group.append(row)
            else:
                before.append(row)
        if group:
            groups.append(turn_info(group))
        if not groups and any(row["type"] == "response_item" for row in before):
            raise TransferError("Cannot identify turns in this legacy rollout for merging.")
    return before, groups


def modernize_legacy(group, thread_id, turn_id):
    """Add paginated UI events for older formats while preserving model items."""
    rows = group["records"]
    question, answer = group["question"], group["answer"]
    item_kinds = {
        row["payload"].get("item", {}).get("type")
        for row in rows if row["type"] == "event_msg"
    }
    number = 0
    when = group["time"]
    def event(kind, **payload):
        return dict(type="event_msg", timestamp=timestamp(when),
                    payload=dict(type=kind, thread_id=thread_id, turn_id=turn_id, **payload))

    def items(kind, messages):
        nonlocal number
        for message in messages:
            content = [{"type": "text" if kind == "UserMessage" else "Text", "text": value}
                       for part, value in message if part == "text" and isinstance(value, str)]
            if not content:
                continue
            number += 1
            ident = str(uuid.uuid5(uuid.UUID(turn_id), f"{kind}:{number}"))
            data = dict(type=kind, id=ident, content=content)
            if kind == "AgentMessage":
                data["phase"] = "final_answer"
            yield event("item_completed", item=data, started_at_ms=when, completed_at_ms=when)

    has_start = any(row["type"] == "event_msg" and row["payload"].get("type") == "task_started" for row in rows)
    has_end = False
    if not has_start:
        yield event("task_started", root_turn_id=turn_id, started_at=when // 1000,
                    model_context_window=100000)
    for row in rows:
        kind = row["payload"].get("type") if row["type"] == "event_msg" else None
        if kind in {"task_complete", "turn_aborted"}:
            if not {"AgentMessage", "agentMessage"} & item_kinds:
                yield from items("AgentMessage", answer)
                item_kinds.add("AgentMessage")
            has_end = True
        yield row
        if kind == "task_started" and not {"UserMessage", "userMessage"} & item_kinds:
            yield from items("UserMessage", question)
            item_kinds.add("UserMessage")
        if not has_start and kind == "user_message" and not {"UserMessage", "userMessage"} & item_kinds:
            yield from items("UserMessage", question)
            item_kinds.add("UserMessage")
    if not has_end:
        if not {"AgentMessage", "agentMessage"} & item_kinds:
            yield from items("AgentMessage", answer)
        if not has_start and answer:
            yield event("task_complete", root_turn_id=turn_id, completed_at=when // 1000)


def merge(local, imported, portable_header):
    """Return merged records and whether the imported side added a turn."""
    local_parts, local_turns = split_turns(local)
    _, incoming_turns = split_turns(imported)
    combined = [(group, False) for group in local_turns] + [(group, True) for group in incoming_turns]
    complete_ids = {group["id"] for group, _ in combined if group["id"] and group["final"]}
    complete_items = set().union(*(group["question_ids"] for group, _ in combined if group["final"]))
    seen = set()
    unique = []
    for group, incoming in combined:
        question, answer = group["question"], group["answer"]
        if not group["final"] and not answer and (group["id"] in complete_ids
                                                  or group["question_ids"] & complete_items):
            continue
        key = (question, answer) if question else ("turn", group["id"]) if group["id"] else None
        if key is not None and key in seen:
            continue
        if key is not None:
            seen.add(key)
        unique.append((group, incoming))
    changed = any(incoming for _, incoming in unique) or len(unique) != len(local_turns)
    if not changed:
        return (), False
    unique.sort(key=lambda pair: pair[0]["time"])
    counts = Counter()
    thread_id = portable_header["payload"]["id"]
    def merged():
        yield portable_header
        yield from local_parts
        for group, _ in unique:
            original = group["id"]
            counts[original] += 1
            turn_id = original
            try:
                canonical_id(turn_id)
            except TransferError:
                turn_id = None
            if not turn_id or counts[original] > 1:
                seed = json.dumps([original, group["time"], group["question"], group["answer"], counts[original]],
                                  ensure_ascii=False)
                turn_id = str(uuid.uuid5(uuid.UUID(thread_id), seed))
            for row in modernize_legacy(group, thread_id, turn_id):
                if turn_id != original and original:
                    data = row["payload"]
                    for obj in (data, data.get("turn_attribution") or {}):
                        for key in ("turn_id", "root_turn_id"):
                            if obj.get(key) == original:
                                obj[key] = turn_id
                yield row
    return merged(), True


def write_rollout(stream, rows, remap_cwd=None):
    last = 0
    for i, row in enumerate(rows):
        row["ordinal"] = i
        payload = row["payload"]
        if remap_cwd and row["type"] == "turn_context":
            if payload.get("cwd") and not Path(payload["cwd"]).is_dir():
                payload["cwd"] = str(remap_cwd)
        last = max(last, millis(row.get("timestamp")))
        stream.write(json_line(row))
    return last
