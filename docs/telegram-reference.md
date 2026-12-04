# Telegram screening reference

## Rules and config reload

The worker reads per-group rules from `keywords`. If `use_global_keywords` is enabled, it also applies `global_keywords` from `data/global.yaml`. Trusted URLs apply to the ruleset that defines them.

`keywords.bio_keywords` overrides `bio_and_message_keywords` for bios. Omit the override to inherit the combined rules. Set it to `{}` to use an empty bio ruleset. Set `bio_keywords.url_regex_patterns` to check URL targets separately from bio prose.

A valid config edit applies on the next update. An invalid edit keeps the last valid rules and produces a log entry. The worker skips a group if the config has no valid previous version or multiple files declare the same group ID. Disabling or removing a group config stops screening for that group.

## What the worker screens

The worker uses the `screening` switches to check messages, edits, joins, and join requests that Telegram delivers. Names and available bios are checked during enabled events. The worker sees name and bio changes when the next eligible update arrives.

The worker checks text, captions, hidden link targets, and URL, login, and web app buttons. For native rich messages, it also extracts visible text, links, button destinations, and custom emoji. Alerts use excerpts near matches in long posts. Media labels describe the received update. Screening uses the text and links associated with the media.

The worker skips bots and trusted users. If `screening.skip_admins` is enabled, it also skips group admins and anonymous admin posts. Posts sent as other channels use the channel name and message content. The worker caches admin lookups for up to 60 seconds and clears them on membership updates. It continues content screening when an admin or profile lookup fails. It requests bios only when an event has applicable bio rules.

The worker ignores Unicode joiners inside recognized emoji during matching and retains the original text in records. `screening.custom_emoji_threshold` flags a post when its custom emoji count reaches the threshold, even if no keywords match. The count includes repeated Telegram custom emoji occurrences in text, captions, and native rich content. The default `0` disables the count-based rule.

## Alert delivery

An alert includes a link when Telegram provides one for the message. Opening the link requires access to the chat. Join-only alerts and basic groups have no message permalink. If another moderator or bot deletes the post, the link may no longer open it. An alert from this worker can appear even if another bot removes the same post.

After a successful send, `screening.bio_alert_cooldown_seconds` suppresses a repeat of the same bio-only match for the same user, group, and destination. The default `0` disables suppression. If recording is enabled, suppressed alerts have `alert_delivery: suppressed_duplicate_bio`. The cooldown still allows alerts for new bio evidence, matches in another field, and retries after a failed send.

## Event records

`record_events` defaults to `false`. When enabled, the worker appends one UTF-8 JSON Lines record per handled message, edit, join, join request, or screening skip in that group. The records use `schema_version: 1` and go to `data/telegram/records/events.jsonl`. The worker rotates the file at about 10 MiB and retains up to four backups.

| Category | Recorded data |
| --- | --- |
| Identity | Display name, first and last names, username, actor ID and type, and group ID. |
| Profile | Bio supplied with a join request or returned by a profile lookup, plus its status. A record without a bio uses a null value. |
| Content | Full text and caption, message entities, message link, supplied native rich content, and extracted message, caption, bio, rich content, and button URLs. |
| Timing | Update and message IDs, message and edit dates, handler start time, and record time. `processing_ms` covers screening and alert delivery. |
| Decision | Verdict, matches, screened fields, admin status, skip or error reason, and alert delivery outcome. |

The verdict is `flagged`, `no_match`, `skipped`, or `error`. The `screened_fields` list names the evaluated fields. An event without eligible content is `skipped`. The worker keeps records for duplicate join events and other skips in enabled groups.

With recording enabled, a join request can retain the bio Telegram supplied, even when `screening.bios` is `false`.

An edit appends a record with the same chat and message IDs. Earlier versions remain until rotation. A bio-only match retains the accompanying message. Recording uses the data available from the update and the screening path. It starts with the next handled update and stores metadata for media.

The worker restricts file access to its operating system user. The records stay outside Git. If recording fails, the worker logs the error type and continues screening.
