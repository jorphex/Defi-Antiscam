# Clean up and commit pending changes

Goal: record the already deployed Discord fixes, GitHub source switch, shared text filters, and Telegram observation pilot as four focused commits.

Acceptance:
- Keep runtime behavior, server/group configs, credentials, and running containers unchanged.
- Clean up only the pending changes and their documentation; preserve all authorized work.
- Existing regressions, both isolated integration runners, Ruff, and diff checks pass; integration runs produce JSON artifacts.
- Split shared files through the Git index so each commit has a coherent scope; finish with a clean worktree and no push.

Steps:
- [x] Inspect the worktree, dependencies, deployment state, and commit boundaries.
- [x] Clean up pending code/docs without changing detection or moderation behavior.
- [x] Run verification and review the staged content.
- [x] Commit Discord fixes, GitHub source switch, shared filters, and Telegram pilot; verify the final tree.

Constraints: Telegram noise/measurement changes and Discord health-check expansion remain deferred. No new unit tests, features, runtime changes, restarts, or external messages. Native update_plan is unavailable in this session; PLAN.md does not update Dock.

Deployment context: Discord loaded these changes on November 19 and successfully imported from imimim-alchemix/skmrs. Telegram has run the observation pilot since November 7. Runtime configs and audit artifacts are excluded from Git.

Cleanup: removed trailing whitespace in the new shared helper and a leftover blank block in the modified command; updated the README lint command and clarified access-check output. Shared filter function ASTs match their original Discord definitions. No runtime behavior changed.

Verification: 37 regressions, Discord SQLite/YAML/HTTP/UI integration, and the isolated real-PTB/HTTP Telegram integration passed; Ruff safe-fix and non-mutating checks plus diff checks passed. Repeatable JSON artifacts are in `/tmp/antiscam-commit-cleanup-20261120/`.

Outcome: recorded four focused local commits, with associated verification/docs. The GitHub switch is isolated from streaming-import changes, and the shared filter extraction precedes the Telegram worker. Verified source hashes still match both integration artifacts; runtime data/secrets are excluded. Worktree was clean after the four commits; this completion note is included in the final commit. No push or container restart.
