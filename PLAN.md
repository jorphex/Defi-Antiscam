# Clean up and commit Telegram event recording

Goal: commit the deployed Telegram JSONL recorder with its configuration, isolated storage mount, documentation and integration coverage.

Acceptance:
- Preserve runtime behavior, collected records, group configs and running containers.
- Keep credentials, runtime data and audit artifacts out of Git.
- Verify source hashes against the passing integration artifact; run the configured Ruff workflow and diff checks.
- Commit one coherent change and leave a clean worktree; no push or redeployment.

Steps:
- [x] Review the pending recorder, worker, configuration, deployment and integration changes.
- [x] Clean up documentation and verify the exact source/staged scope.
- [x] Commit and confirm a clean worktree with both services unchanged.

Native update_plan is unavailable in this session; PLAN.md does not update Dock.

Feature: per-group opt-in recording retains identity, available bio, complete text/caption, URLs, entities/rich payloads, edit versions, full rule reasons, skipped/error outcomes and processing timing. Records are private UTF-8 JSONL with roughly 50 MB rotation. Serialization/storage failures do not interrupt screening; no extra exemption lookups or private-chat capture.

Prior verification: isolated PTB/HTTP integration passed with 91 records, all four verdicts, edit versions, Unicode/hidden URLs, delivery/screening/storage failures, private modes, rotation and reopening. Evidence: `/tmp/antiscam-telegram-recording/image-result.json` and `runtime.json`.

Deployment: Yearn recording has been enabled since November 20, 11:26 UTC. Telegram-only deployment preserved filters, alert routing and Discord. False-positive/filter changes and Discord health-check expansion remain deferred.

Cleanup: wrapped the recording documentation and replaced stale implementation-task notes with this commit checklist. Runtime source and integration scenarios remain byte-identical to the passing image artifact. Full Ruff safe-fix/non-mutating checks, diff checks and Compose validation pass. No collection interruption or runtime data changes.

Outcome: one focused local commit records the deployed JSONL feature, integration coverage, template, container mount and documentation. Verified a clean worktree and unchanged Discord/Telegram start times; collected data remains untouched. No push.
