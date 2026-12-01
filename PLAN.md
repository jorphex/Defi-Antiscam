# Simplify Discord and Telegram bot internals

Preserve rule precedence, match ordering, displayed evidence, moderation scope, confirmation behavior, and stored data. Verify through offline bot entry points using temporary storage and simulated Discord and Telegram requests.

- [x] Inventory production entry points and call sites. Run the existing unit suite and both integration scenarios against the unmodified commit.
- [x] Skip transliteration for regex-only rules and reuse validated Telegram rules until reload. Match order, evidence, and valid and invalid reload outcomes matched the baseline. Offline median time per message fell from 18.2 to 13.2 µs for regex-only rules and from 85.4 to 69.7 µs for Telegram screening. Mixed rule timings were within run-to-run variation.
- [x] Route Discord cancellation through the existing confirmation base. All eight views preserved button order, ownership, cancel messages, and embed behavior. Scan and origin sync replays covered confirm, cancel, and timeout. Historical ban and unban replays produced identical SQLite records with the shared authorization check.
- [x] Parse only link entity types when extracting Telegram recording URLs. Message and caption URLs, order, deduplication, and UTF-16 offsets matched the baseline.
- [x] Pass all 34 unit tests, both isolated integration scenarios, Ruff, and the diff review. The Discord integration and confirmation replay also passed on discord.py 2.6.0.

Verification commands are in the README. Results, source hashes, and the focused replay are in `/tmp/antiscam-refactor.xx4VP2/`.

## Apply Discord flood settings per server

- [x] Reproduce the ignored local disable through the Discord message handler using temporary YAML. The regression passed after the fix for local enablement and disablement, partial overrides, and global fallback.
- [x] Resolve effective settings during config load and use them for detection and pruning. The regression rejected pruning before reload. A failed reload retained the cached settings and pruned using their per-server windows.
- [x] Pass 34 unit tests, the Discord integration on discord.py 2.6.0 and 2.7.1, Ruff, and the final diff review. The 10 current server configs use the global rule of 3 messages in 5 seconds across at least 2 channels.

Verification artifacts are in `/tmp/antiscam-flood.1z6gHY/`.

## Resolve the confirmation and flood-window regressions

- [x] Reproduce both review findings against the working diff and compare with the baseline.
- [x] Replay both queued click orders through the scan and origin-sync commands with discord.py dispatch. The first accepted click controlled execution and the second received an ephemeral closed response. A separate replay verified that cancelling during the onboarding status read prevents the action and frees the guild reservation.
- [x] Validate windows during config loading. An oversized local value inherited the configured seven-second window, retained the other local settings, and allowed keyword refresh and message screening. Invalid global and legacy values used the five-second default. A valid fractional legacy value survived the load.
- [x] Pass 34 unit tests, the Discord integration on discord.py 2.6.0 and 2.7.1, the Telegram integration, focused replays, Ruff, and the final diff review.

Verification artifacts are in `/tmp/antiscam-review-fixes.NuN4wz/`.

## Keep legacy flood settings global

- [x] Reproduce failures with a null or oversized per-server map in temporary legacy JSON. The loader now derives the map from validated server YAML and preserves legacy global settings.
- [x] Replay both legacy cases. Message screening and keyword refresh matched the original baseline. The regression, all 34 unit tests, Discord integration on discord.py 2.6.0 and 2.7.1, and Ruff passed.

Verification artifacts are in `/tmp/antiscam-legacy-flood.CfKISz/`.
