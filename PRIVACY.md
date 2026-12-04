# Discord privacy policy

Last policy update July 12, 2026.

This policy describes how the DeFi Antiscam Discord bot uses data. The bot helps participating servers detect and respond to scams, phishing, impersonation, spam, and raids.

## Data the bot processes

- Discord user IDs, usernames, display names, avatars, account age, roles, and membership events.
- Server, channel, message, moderator, ban, unban, timeout, and audit log metadata.
- Names, nicknames, bios, message text, edits, attachments, links, and filter matches when needed for screening.
- Moderation reasons, allowlist entries, configuration, and federation records.

## Data the bot stores

The bot stores moderation records outside Discord. A record can include user IDs, usernames, ban reasons, origin server IDs and names, moderator IDs, timestamps, and profile text.

The bot processes messages in real time and keeps general message history in Discord. Moderators may see an excerpt of a flagged message in a private Discord alert.

## How the bot uses and shares data

The bot uses this data to screen accounts, enforce moderation decisions, sync bans and unbans, maintain allowlists, investigate false positives, and handle correction or deletion requests. The operator restricts data use to running the bot and these moderation tasks. The data is off-limits for sale, advertising, and model training.

Participating servers receive moderation details through federation alerts and ban or unban actions. The details can include user IDs, usernames, reasons, timestamps, origin server information, and action status.

The optional stats endpoint shares aggregate totals for participating servers, accounts on the shared ban list, and federation bans initiated.

If a server enables AI analysis, the bot may send flagged content to Google Gemini to classify an alert as safe, suspicious, or malicious. The bot uses Gemini for inference. The project also uses Discord, GitHub, and infrastructure for hosting, logs, and storage.

## Retention and access

The bot keeps federation records while it needs them to protect servers, audit actions, or maintain the shared ban list. A global unban, a confirmed error, or an approved deletion request removes the relevant record.

The operator keeps records in private runtime storage outside Git. Access is limited to the bot operator and the infrastructure required to run the bot.

## Request a correction or deletion

Include the relevant Discord user ID and enough context to identify the record. Use `/contact-maintainer` if you have access to the command. Otherwise, contact [the maintainer on X](https://x.com/JxyHelper) or ask the moderators of a participating server.

The latest public policy is in this repository.
