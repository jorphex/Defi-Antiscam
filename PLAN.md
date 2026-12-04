# Implementation and verification log

Completed entries describe the code, configuration, and results at the time of each check.

## Simplify Discord and Telegram bot internals

Preserve rule precedence, match ordering, displayed evidence, moderation scope, confirmation behavior, and stored data. Verify through offline bot entry points using temporary storage and simulated Discord and Telegram requests.

- [x] Record the production entry points and their callers. Run the unit suite and both integration checks against the unmodified commit.
- [x] Skip transliteration for regex-only rules and reuse validated Telegram rules until reload. Match order, evidence, and valid and invalid reload outcomes matched the baseline. Offline median time per message fell from 18.2 to 13.2 µs for regex-only rules and from 85.4 to 69.7 µs for Telegram screening. Mixed rule timings were within run-to-run variation.
- [x] Route Discord cancellation through the existing confirmation base. All eight views preserved button order, ownership, cancel messages, and embed behavior. Scan and origin sync replays covered confirm, cancel, and timeout. Historical ban and unban replays produced identical SQLite records with the shared authorization check.
- [x] Parse only link entity types when extracting Telegram recording URLs. Message and caption URLs, order, deduplication, and UTF-16 offsets matched the baseline.
- [x] Pass all 34 unit tests, both isolated integration scenarios, Ruff, and the diff review. The Discord integration and confirmation replay also passed on discord.py 2.6.0.

See the [development checks](docs/development.md) for commands. Results, source hashes, and the replay are in `/tmp/antiscam-refactor.xx4VP2/`.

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

## Consolidate the review fixes

Keep the reproduced config, screening, and federation behavior. Remove repeated validation, redundant reads, and overlapping checks. Use the existing offline suites and prior replays as the baseline.

- [x] Record the starting diff and test results. The diff added 2,371 lines, including 720 lines of tests and 212 lines of completed review notes.
- [x] Apply flood bounds during validation, edit only the chosen ruleset, and skip rule rereads for verified ban evidence. Owner reload read the global config once instead of three times.
- [x] Fold three unit tests into existing Discord scenarios and remove overlapping cases. Keep isolated coverage for bio expiry, protected-target lookup failures, and other distinct behavior.
- [x] Verify both Discord versions, Telegram integration, 31 unit tests, 56 moderation replays, Ruff, and the final diff. Results are in `/tmp/antiscam-loop-cleanup.hoD1yE/artifacts/results.json`.
- [x] Share YAML reload validation across both views and run the legacy flood E2E case once. Seven before-and-after replays matched, both Discord integrations and 31 unit tests passed, and keeping the legacy map made the retained test fail. Results are in `/tmp/antiscam-yaml-reload-cleanup.CXDSqJ/artifacts/results.json`.

## Remove repeated work from screening and config reads

- [x] Record the offline baseline. Compare Discord profile requests, origin sync query results and memory use, whitelist lookups, and Telegram emoji counts on equivalent workloads.
- [x] Route refreshes through `reload_config`. Discord E2E and the 31 unit tests passed. Origin sync returned identical rows in the same order with 85% less peak Python memory in the 30,000-row replay.
- [x] Skip profile, URL, and emoji work when no rule or output needs it. The offline replays preserved matching evidence and reduced no-rule bio lookups from 200 to zero. Both integrations and the LLM deadline tests passed.
- [x] Consolidate URL, authorization, and reload coverage. The offline Discord and Telegram suites, 30 unit tests, Ruff, and the final diff review passed. Removing the bio guard made the retained E2E check fail. Results are in `/tmp/antiscam-focused-cleanup.BT2E6L/artifacts/results.json`.
- [x] Bind origin sync to the active ban revision and serialize writes with unbans. Eight replays passed on both Discord versions, including withdrawn and replaced bans. The updated E2E scenario failed on the starting code. Both integrations, 30 unit tests, and Ruff passed. Results are in `/tmp/antiscam-origin-sync-fix.IijYaK/artifacts/results.json`.

## Export aggregate Discord stats

Give the home server a private read-only JSON endpoint for current participating communities, shared ban records, lifetime bans initiated, and a UTC timestamp. Preserve Discord moderation behavior and the existing working changes.

- [x] Verify the production sources and transport. The live federation has 10 of 11 joined guilds and excludes Bot Playground. Tailscale Serve on the bot host supports Unix sockets through the existing Docker bind mount.
- [x] Add an opt-in bot extension with one Unix-socket route. Use joined guilds and the current federation config for membership, the ban table for shared records, and the lifetime ban counters for historical activity. Allow explicit test-guild exclusions.
- [x] Verify the payload allowlist, updated totals, startup availability, storage errors, and socket cleanup over local HTTP on discord.py 2.6.0 and 2.7.1. The check rejected a test guild when its exclusion was removed. All 30 unit tests, Ruff, and the diff review passed. Evidence is in `/tmp/antiscam-public-stats.5uV7VQ/artifacts/`.
- [x] Deploy both approved changes. Discord reconnected to 11 guilds and synced 40 commands. Its zero-addition startup sync generated one diagnostic report and zero moderator messages. The private HTTPS endpoint matched the local socket and reported 10 communities, 138,777 ban records, and 27,396 bans initiated. Tailscale Funnel was off. Deployment evidence is in `/tmp/antiscam-stats-deploy.sGQRc2/`.

## Refine project documentation

Use the technical-writing guide to improve the repository docs and local operator docs. Keep procedures and policy commitments accurate. Preserve existing source changes and the live deployment.

- [x] Compare the README roster with the bot's joined guilds and loaded federation config. The live roster contains ten participating servers and one test server.
- [x] Edit the overview, procedures, references, policy, and historical notes. Keep the roster refresh command in the Discord guide.
- [x] Run the documented roster command and compare its output with the README. Check Markdown links and headings, shell syntax, Telegram Compose config, and the live stats fields. Verify that the existing Python diff is byte-for-byte unchanged. Evidence is in `/tmp/antiscam-docs.memB6F/`.

## Address the stats and documentation review

Keep the stats socket available through overlapping starts and recover it after an interrupted shutdown. Apply test-guild exclusions to both totals. Match the setup and recording guides to the existing Discord and Telegram behavior.

- [x] Reproduce the socket takeover, the padded guild ID mismatch, and join-request bio retention. Trace the Discord alert fetch to its channel permission.
- [x] Hold the socket lock until cleanup and normalize IDs at configuration load. The HTTP scenario rejected the old socket takeover and passed with the fix. It also checked stale socket recovery and both totals. A separate local probe preserved an active listener and a replacement file.
- [x] Correct both guides. The Discord integration passed on discord.py 2.6.0 and 2.7.1, and all 30 unit tests, Ruff, Markdown checks, and the final diff review passed. Evidence is in `/tmp/antiscam-stats-review-fix.gVvmEI/artifacts/`.
