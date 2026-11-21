# Fix Yearn Telegram scanning review findings

- [x] Confirm the four findings and inspect Yearn's live configuration.
- [x] Extend the existing integration coverage, then fix inline button URLs, screening records, Yearn rules and the shared rules mount.
- [x] Verify using the final image, live-config replay and an isolated atomic YAML replacement.
- [x] Deploy Telegram and verify loaded rules, access and recording continuity.

Checks cover direct, login and web-app button destinations, trusted URLs, media without text, captions and custom emoji, the original and alternate KOL pitches, normal support questions, prior suspicious support outreach, and atomic config replacement. Keep the existing Yearn recorder and its data. Native update_plan is unavailable.

The tested image is running with the updated Yearn rules and a read-only config directory bind. Integration, YAML replacement with matching size and mtime, and rule replay passed. The existing JSONL was preserved. Results are in `/tmp/antiscam-scan-review-fixes/`.
