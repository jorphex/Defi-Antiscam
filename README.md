# Discord Defi Antiscam Bot

A federated antiscam bot to proactively protect DeFi and crypto communities. Inspired by the work of [danijelthales](https://github.com/danijelthales).

## Core Features

🛡️ **Federated Network**: A ban in one server is instantly propagated to all others. New servers can be onboarded to receive the entire historical collective ban list, providing immediate protection.

🤖 **Automatic Screening**:
- **On Join**: Scans usernames, bios, and cross-references against the global federated ban list.
- **On Message**: Scans message content for malicious links and keywords. Also performs periodic, cached checks of user bios to catch dormant threats.
- **On Edit**: Scans message content after being edited, handling scammers who send harmless messages first then editing to show the scam payload.

🔎 **Proactive & Reactive**:
- **Real-time Actions**: Instantly deletes scam messages and times out offenders.
- **Proactive Bans**: Moderators can issue a global ban by User ID *before* a known scammer joins any server.
- **Retroactive Scanning**: A slash command to find threats already inside your server.
- **Full Auto**: Reduce workload even more by opting in full auto mode in which the bot fully automates all actions.
- **Mass Kick & Ban**: Handle raids and big groups of scammers and spammers

⚙️ **Advanced Toolkit**:
- **Interactive Alerts**: Alerts with buttons (Ban, Kick, Unban, Ignore) for quick response.
- **Local Control**: Moderators can locally override a federated ban for their specific community.
- **Keyword & Regex Management**: Add and remove keywords and complex regex patterns with slash commands.
- **Federation Stats**: Track bans initiated and received across the network, with federation total.
- **Maintainer Contact**: A slash command for a direct feedback channel to the bot owner.

## Join the Federation

Protect your community by leveraging the collective experience of trusted DeFi projects. By joining, you reduce workload, automate threat removal, and stop scammers before they can act.

Find me on the [Yearn Discord](https://discord.gg/yearn) or on [X](https://x.com/JxyHelper) to get your server onboarded.

## Required Bot Permissions

The bot needs these permissions in any member server to function correctly:

- `View Channels` (to read/send in configured channels)
- `Send Messages`
- `Embed Links` (for alerts and reports)
- `Read Message History` (for context and moderation flows)
- `Manage Messages` (to delete scam messages)
- `Moderate Members` (to timeout flagged users)
- `Ban Members` (covers both banning and unbanning)
- `Kick Members` (used by moderator tools)
- `View Audit Log` (to detect manual bans/unbans for federation)

Optional permissions:

- `Manage Roles` if automatic safe-role assignment is enabled. Place the safe role below the bot's highest role.
- `Send Messages in Threads` if the bot needs to post alerts or replies inside threads.

Place the bot's role above members it needs to kick, ban, or timeout. Ensure channel overrides allow it to view monitored channels and send messages and embeds in both the action-alert and federation-notification channels. `Administrator` is not required.

### Current Federated Servers
- Yearn
- BMX
- Alchemix
- Threshold Network
- Icarus Finance
- Ethereal
- GridPlus
- DataDash
- Brilla Finance


## Historical onboarding and development checks

`/onboard-server` saves progress and can resume incomplete runs. Completed entries,
recorded local unbans, and retained unban audit entries are skipped. Interrupted
ban attempts with an uncertain outcome are reported for review rather than blindly
reapplied. Previously completed servers remain protected from a full replay.

Run offline regressions after installing `requirements.txt`:

```bash
python -B -m unittest discover -s tests -v
ruff check antiscam.py config.py data_manager.py llm_handler.py screening_handler.py telegram_worker.py telegram_config.py telegram_recording.py telegram_content.py cogs ui utils tests
```

Tests mock Discord/Gemini and use temporary databases; no bot login is needed.

Run the isolated integration scenario for config edits, UI pagination, federation statistics, and streaming imports:

```bash
python -B tests/e2e/verify_tightening.py --artifact /tmp/antiscam-tightening.json
```

It uses temporary YAML/SQLite files and a local HTTP server, with Discord actions simulated. The JSON report records outcomes and source hashes; no production data or external services are accessed.

## Telegram detection pilot

The separate Telegram worker observes configured groups. It has no Telegram commands,
buttons, AI verdicts, moderation actions or federation. It does not read or modify the
Discord ban database. Detections are written to local logs; Telegram alerts are sent
only if an explicit alert destination is configured.

Set `record_events: true` in a group config to record every handled message, edit,
join/join request and screening skip for that enabled group. Recording defaults to
false. UTF-8 JSONL is appended to `data/telegram/records/events.jsonl`; each line is
one event with schema version 1. The current file and four backups rotate at about
10 MB each (roughly 50 MB total). Older records are replaced as the limit is reached.
The records directory/files are private to the worker's OS user and excluded from Git.

Records include:

- Display name, first/last names, username, user/channel and group IDs.
- Available bio and its availability status; unavailable, hidden, disabled or
  unrequested bios remain null. Recording does not make extra profile API calls.
- Complete message text/caption, entities, message permalink, and visible/hidden
  message, caption, bio and button URLs. Delivered native rich-message payloads
  are kept alongside extracted text and links.
- Update/message IDs, original/edit dates, handler-start and recording timestamps,
  and processing milliseconds (screening and alert delivery, excluding disk write).
- Rule verdict, full matching reasons and screened fields, admin status, skip/error
  reason and alert-delivery outcome. Verdicts are `flagged`, `no_match`, `skipped`
  or `error`. Screened fields list the content evaluated. For example, photos
  without a caption or link have no message text to screen. An event with no
  eligible content is recorded as `skipped`.

Edits append new versions with the same chat/message IDs; earlier versions are kept
until rotation. Bio-only flags still retain the whole accompanying message. Admin,
trusted-user, bot and disabled-screening skips are recorded without extra lookups.
Duplicate join deliveries are marked as skipped. Private chats and disabled or
unconfigured groups are not recorded. Media files are not downloaded. Recording
starts prospectively; there is no history backfill or ground-truth labeling.
Storage/serialization failures are logged without payloads and do not stop screening.

Install its separate dependencies with `pip install -r requirements-telegram.txt`, or
build the isolated image with `docker build -f Dockerfile.telegram -t antiscam-telegram .`.
The image contains only the Telegram worker/shared text helper and its dependencies;
it does not include credentials, runtime data or the Discord application.

Keep `TELEGRAM_BOT_TOKEN` in `.env`. Copy [the group template](examples/telegram-group.yaml)
to `data/telegram/groups/<group_id>.yaml`, fill the negative group ID, and enable it.
Yearn's pilot uses `data/telegram/groups/-1001117995461.yaml`; Flex's template is retained
at `data/telegram/groups/-1003811912337.yaml` with screening disabled. Valid config changes apply on the
next update. Invalid edits retain the last valid rules and are logged; invalid configs
without a previous version and ambiguous duplicate group IDs are skipped. Disabling or
removing a group config stops screening that group.

Rules use the same keyword schema as Discord. `use_global_keywords` adds the
`global_keywords` from `data/global.yaml`; local keywords and trusted domains belong
in the group file. Trusted URLs apply within their own ruleset, just as on Discord.
Yearn starts with a copy of its Discord keyword/regex/trusted-domain rules plus shared
global rules, with independent bio rules that replace generic URL checks with
Telegram group and folder invites. Optional `keywords.bio_keywords` overrides
`bio_and_message_keywords` for bios in that ruleset. Omit it to inherit the
combined rules, or use `{}` for an empty override. Set `bio_keywords.url_regex_patterns`
to split bio prose from URL checks. Yearn checks Telegram invites in bio URLs and
uses its text rules on the surrounding prose.

`screening.bio_alert_cooldown_seconds` defaults to zero. Yearn uses one hour.
After successful delivery, the same bio-only match for that user, group and
destination is logged and recorded with `alert_delivery: suppressed_duplicate_bio`.
New bio evidence, name or message matches, and failed sends can still alert.

The pilot runs alongside Rose without changing its filters or actions. Telegram may
deliver a scam message to both bots before Rose deletes it, so an antiscam observation
does not by itself establish that Rose missed that post. The worker processes updates
Telegram delivers; it does not fetch deleted-message history.

For production, ask moderators to create a **private moderator group**, with an optional
dedicated alerts topic, to coordinate configuration and review the alert feed. A private
channel also works for a broadcast-only alert feed; add the bot as channel admin with
permission to post. In a moderator group/topic it needs permission to send messages.
Set `alerts.chat_id` (and optional `message_thread_id`) separately for each monitored
community. During the pilot, a user who starts a private bot chat can receive those
reports in their DM instead. Configuration is still maintained through YAML; Telegram
configuration commands and controls are deferred.
Incoming private messages log only their chat ID for operator-assisted routing; the
worker does not log their text, auto-enroll recipients, or reply to `/start`.

Detection reports include a clickable message link when Telegram provides one for
the chat, plus media/context labels such as `photo`, `voice`, `document`, `album`,
`forwardchannel`, `externalreply`, `inline`, `command` and `emojicustom`. A type label
does not itself trigger a report or moderation. Labels describe the received post;
they do not imply that audio, images, files or sticker artwork have been inspected.
Join-only reports and basic groups have no message permalink. Links still require
the viewer to have access, and Rose may already have deleted the original post.

Native rich messages supplied in `api_kwargs` use the same message rules. The worker
extracts visible text, captions, link and button destinations, and custom emoji.
The worker also checks URL, login and web-app buttons in regular inline keyboards.
Alerts include a bounded excerpt around matches beyond the start of a long post.
It joins inline formatting fragments, uses a bounded walk, and labels rich messages
and collage/slideshow containers. Media file contents are outside this scan.

During matching, Unicode joiners inside recognized emoji sequences are ignored.
The worker preserves other invisible characters and records the original text.

`screening.custom_emoji_threshold` enables an independent custom-emoji saturation
flag. It defaults to `0` (disabled); Yearn's pilot uses `10`. Posts at or above the
threshold generate an observation report even when no keyword matches. Counts use
Telegram `custom_emoji` occurrences in text/captions or native rich blocks, including
repeated IDs. Ordinary Unicode emoji do not count. Reports include the count,
original text, type labels and message link.

The worker checks messages, captions, hidden link targets, edits, names, joins and
available bios according to `screening` switches. Owner/admin exemptions are discovered
automatically and cached for up to 60 seconds; membership updates invalidate that cache.
Bots and explicitly trusted users are skipped. Anonymous group-admin posts are exempt
when `skip_admins` is enabled; posts sent as other channels are screened as channel content.
Unavailable admin/profile lookups are logged and never prevent content screening.
Bio visibility is not guaranteed, and missing bios are not treated as evidence of safety.
Bio checks use a bounded cache; there is no dedicated profile-change event or historical
member/message scan. Scanning name/bio changes happens on the next enabled event.
Profile lookups are skipped when no bio rules are configured. Events with no applicable
rules do not make admin/profile requests.

For complete message visibility and reliable membership updates, add the bot as admin.
The planned permission set is **Delete Messages**, **Ban Users / Restrict Members** and
**Invite Users** (for join requests). Give it access to send in any configured alert
group/topic. The observation worker never uses delete, restrict, ban or approval APIs.
Until promoted, privacy mode limits it mostly to service messages and addressed commands;
the worker observes those messages without registering or replying to commands.

Check configuration and API access without polling or sending messages:

```bash
python -B telegram_worker.py --check
```

The check exits unsuccessfully for invalid configuration, no enabled groups, or API
access failures. It also reports whether ordinary group messages are visible; verify
that field before relying on message screening.

Start the separate observation process when ready (only one poller per token):

```bash
python -B telegram_worker.py
```

For a persistent isolated deployment, Compose reads only `TELEGRAM_BOT_TOKEN` from
`.env` into the Telegram service. It mounts `data/` read-only so the worker can
see replacements of the shared global config. It mounts `data/telegram/records`
separately for writes.
Diagnostic Docker logs rotate at 10 MB across three files; JSONL uses its own rotation:

```bash
docker compose -f compose.telegram.yaml run --rm antiscam-telegram python -B telegram_worker.py --check
docker compose -f compose.telegram.yaml up -d --build
docker compose -f compose.telegram.yaml logs --tail 50
```

Use this Compose file explicitly; it manages only the Telegram service.

This does not start/restart the Discord worker. HTTP client request logs are suppressed
because Telegram API URLs contain the bot token. No Telegram worker is started by the
existing Docker image's default command; use the entry point above explicitly.

Repeat the isolated Telegram integration check:

```bash
python -B tests/e2e/verify_telegram.py --artifact /tmp/antiscam-telegram.json
```

It feeds actual python-telegram-bot updates through the application with a local HTTP
Bot API fixture, temporary configs and a fake token. The JSON artifact records source
hashes, exercised scenarios and requested API methods. It never contacts Telegram.
