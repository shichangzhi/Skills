---
name: codex-conversation-transfer
description: Export a current Codex conversation, all conversations in a project, or every project and local conversation in one Codex instance to a ZIP. Import a ZIP into a local instance with original session IDs, resolving missing project directories and conflicting sessions with the user.
---

# Codex Conversation Transfer

Handle export and import requests in the Codex desktop chat. Run `python3 scripts/transfer.py` from the skill directory as an internal helper on the user's behalf. Collect the user's choices and report results in the chat. The helper uses the current instance's `CODEX_HOME` or `~/.codex`. Users can import in the instance where they made the ZIP or switch to another instance and import there.

For a move to another machine, export on the original machine and import from the ZIP available on the destination machine. Creating the ZIP does not authorize sending it outside the local machine.

## Export

- Use `export --current` for the current conversation. The script uses `CODEX_THREAD_ID` or `CODEX_SESSION_ID`. If the current ID is unavailable, obtain it from the user or app and pass `--thread <uuid>`. Never guess from the most recent conversation.
- Use `export --project <name>` for `导出项目 项目名` or `导出项目「项目名」`. Treat the outer `「」` as quotation marks around the project name. Include archived conversations. If names are ambiguous, use the root path or project ID.
- Use `export --all` for `导出全部`. Include all registered projects and all local conversations in the selected instance, including projectless and archived ones.
- Export uses the scope-specific ZIP filename and saves to Downloads by default. Pass `--output-directory <directory>` to save elsewhere with the same naming rules. Link to the resulting ZIP and report its counts.

## Import

1. For `$codex-conversation-transfer导入`, use `import --file <absolute-path.zip> --inspect` when the user provides a ZIP. Otherwise, on macOS use `import --choose --inspect` and reuse the returned absolute path. On other platforms, ask for the ZIP or its path. Use the same workflow for all three archive types.
2. If the user supplies a different location for a project on the destination machine, pass `--map-root <source-path> <destination-path>` on both preview and import. Repeat for each differing root. If the preview lists `unmapped_roots`, ask for destination paths for those roots. If it lists missing project directories, show the target paths and ask whether to create empty directories and continue, or cancel so the user can prepare them. Use `--missing-directories create` or `--missing-directories cancel` as chosen.
3. If session IDs conflict, show the titles and IDs. When several conflicts are present, offer all four options together. The user can keep all local versions, replace all local versions, merge all conflicts, or decide individually. For a single conflict, offer keep, replace, and merge. Use `--conflict keep|replace|merge` for the same action across all conflicts in this ZIP, or `--conflict-for <uuid>=keep|replace|merge` for individual choices. Merge orders turns by question time and keeps one copy of identical question-and-answer turns.
4. Run `import --file <absolute-path.zip> --plan-id <preview-plan-id>` with the user's choices. If the preview changes, show the changed information and obtain any new decisions before applying it. Import directly once the user supplies any needed choices. Report the original session IDs, destination instance, how conflicts were handled, and any history indexing warning.
5. After import, tell the user to quit and relaunch the same Codex desktop instance that performed the import. If the result includes `desktop_projects`, check the returned project IDs and conversation assignments in that client's listings after it restarts, or ask the user to confirm the sidebar. If `project_warning` is present, report the restored history and the separate project registration error.

For compatibility, older ZIPs, and database behavior, see [compatibility and recovery](references/compatibility.md).
