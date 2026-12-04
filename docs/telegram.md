# Set up the Telegram worker

The Telegram pilot observes configured groups. It records rule matches in local logs and sends alerts to configured destinations. Moderators handle any action in Telegram. The worker keeps its own records, separate from the Discord ban database.

## Configure a group

1. Set `TELEGRAM_BOT_TOKEN` in `.env`.
2. Copy the [group template](../examples/telegram-group.yaml) to `data/telegram/groups/<group_id>.yaml`.
3. Set `chat_id` to the negative Telegram group ID and set `enabled: true`.
4. Add the bot as an administrator for complete message visibility and reliable membership updates. Grant **Invite Users** to receive join requests. [Telegram update permissions](https://core.telegram.org/bots/api#update)
5. If you want local records of handled events, set `record_events: true`. Review the [event recording reference](telegram-reference.md#event-records) for stored fields and retention.

The worker checks for valid config edits on the next update. See the [Telegram rules reference](telegram-reference.md#rules-and-config-reload).

## Route alerts to moderators

1. Choose a private moderator group, a topic in that group, or a private broadcast channel. During testing, you can also use a private chat after the recipient starts a conversation with the bot.
2. Grant the bot permission to send messages in the group. In a broadcast channel, add it as an administrator with permission to post.
3. Set `alerts.chat_id` to the destination ID. To use a topic, also set `alerts.message_thread_id`.

Leave `alerts.chat_id` empty to keep detections in local logs. If a recipient sends the bot a private message, the worker logs the chat ID for setup.

## Check access and start the worker

Choose one method. Run one polling process per token.

### Docker Compose

1. Check the group configs and Telegram API access. Verify that the output reports `"ordinary_messages_visible": true`.

   ```bash
   docker compose -f compose.telegram.yaml run --rm antiscam-telegram python -B telegram_worker.py --check
   ```

2. Start the Telegram service and check its logs.

   ```bash
   docker compose -f compose.telegram.yaml up -d --build
   docker compose -f compose.telegram.yaml logs --tail 50
   ```

The Compose service receives `TELEGRAM_BOT_TOKEN`. It mounts `data/` as read-only and mounts `data/telegram/records/` separately for writes. Docker rotates diagnostic logs across three files at 10 MB per file. The recorder rotates its own files.

### Python

1. Install the worker dependencies.

   ```bash
   python -m pip install -r requirements-telegram.txt
   ```

2. Check config and API access. Verify that the output reports `"ordinary_messages_visible": true`.

   ```bash
   python -B telegram_worker.py --check
   ```

3. Start the worker.

   ```bash
   python -B telegram_worker.py
   ```

The access check queries Telegram and exits. Invalid config, no enabled groups, or API failures produce a nonzero exit status.
