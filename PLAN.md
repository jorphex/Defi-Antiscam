# Fix the Discord regressions found in review

Restore moderation scope, screening fallbacks, and the bounds on analysis evidence. Keep the native gateway handler, existing command and alert contracts, and database formats. Verify with temporary SQLite/YAML and simulated Discord and Gemini calls.

- [x] Compare the working tree to the reviewed snapshot and rerun the original reproducer. It reproduced all eight findings across ten cases. Evidence is in `/tmp/antiscam-review-fixes.BvgbbV/before.json`.
- [x] Verify that bot and human local-only unbans preserve the master entry and partner bans. An authorized uncached audit unban uses the target ID during a profile outage. Replayed delivery propagates once. The integration test rejected the original code and passed after the fix. Both original audit replays passed.
- [x] Verify that live alerts resolve only channels or threads in the originating guild. A flagged join rechecks current membership and exempt roles before any timeout or alert. The integration scenario and original replays passed for foreign channels, current exempt roles, and departures.
- [x] Verify that a valid badge from the member survives an omitted profile field, an explicitly disabled badge is respected, and a profile transport failure preserves name screening and full-scan progress. Original profile replays and the integration scenario passed on discord.py 2.6.0 and 2.7.1.
- [x] Verify that Gemini receives only the bio excerpt shown to moderators. Badge-only alerts and missing import bios omit bio text. The original historical bio replay and the integration cases passed for all bio alert sources.
- [x] Verify that onboarding skips a newly whitelisted user while awaiting the final SQLite eligibility read or the applying checkpoint. The regression check changed from two applied bans to two skips. The prior checkpoint and concurrent unban tests passed.
- [x] Verify that mass kick and whitelist unban continue after a request transport failure, report confirmed outcomes, and attempt each action once. The integration regression and both original batch replays passed. The refactored alert buttons and local ban confirmation use the same request-error handling.
- [x] Rerun the review replays, the unit suite, both integration scenarios, Ruff, and the final diff review. All ten original cases and six interactive transport probes passed. All 34 unit tests passed, and the Discord integration passed on discord.py 2.6.0 and 2.7.1. Telegram integration, Ruff, and the diff whitespace check passed.

The commands in the README ran from an isolated copy of the working tree. Results and source hashes are in `/tmp/antiscam-review-fixes.BvgbbV/`. The final diff review verified the scoped changes against the reviewed snapshot.
