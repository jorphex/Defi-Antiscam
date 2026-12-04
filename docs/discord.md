# Set up a Discord server

Contact the maintainer to join the federation. You can reach them in the [Yearn Discord](https://discord.gg/yearn) or on [X](https://x.com/JxyHelper).

## Set permissions

Place the bot's role above the roles of members it needs to kick, ban, or time out. Grant the bot these server permissions.

| Discord permission | What uses it |
| --- | --- |
| **View Audit Log** | Detect manual bans and unbans, and check past unbans during onboarding. |
| **Ban Members** | Apply bans and unbans. |
| **Kick Members** | Kick members from moderator alerts or commands. |
| **Moderate Members** | Apply and remove timeouts. |

Check channel overrides for the bot's role. Grant these permissions in the channels where it performs each task.

| Where | Discord permissions |
| --- | --- |
| Monitored channels | **View Channel** and **Manage Messages**. |
| Action alert and federation notice channels | **View Channel**, **Send Messages**, and **Embed Links**. |
| Channels where you run `/onboard-server` or `/scanallmembers` | **View Channel**, **Send Messages**, and **Embed Links** for progress reports. |

If you enable full automation, grant **Read Message History** in the action alert channel. The bot fetches the alert before it applies the action.

If the bot posts in threads, grant **Send Messages in Threads** there. If you enable automatic safe-role assignment, grant **Manage Roles** and place the safe role below the bot's highest role.

## Add the server to the configuration

These steps apply to bot operators.

1. Create `data/servers/<guild_id>.yaml` and set `guild_id`.
2. Set `channels.action_alert` and `channels.federation_notice` to the corresponding channel IDs.
3. Add moderator role IDs to `roles.moderator`. Add other roles that should be exempt from screening to `roles.whitelisted`.
4. If `data/global.yaml` has an explicit `federated_guild_ids` list, add the new guild ID to that list.
5. Run `/zreloadconfig` to load the changes immediately. Run `/zhealthcheck` to check the action alert channel and background tasks.

## Apply historical bans

1. Run `/onboard-server` in the new server as a configured moderator.
2. Review the counts and select **Begin / Resume Onboarding**.
3. Check the progress message. If the run pauses, resolve the reported issues and run `/onboard-server` again.

The bot saves progress and skips completed entries, existing bans, and local unbans found in saved records or retained audit log entries. If an interrupted ban has an uncertain outcome, review the reported account before resuming. Once onboarding completes, the bot blocks another full run. Contact the maintainer if you need a full resync.

## Refresh the README server list

Run the read-only roster check on the host that runs the `antiscam` container. The check lists Discord servers where the bot is installed and that appear in the federation config. Use the printed names in [the README roster](../README.md#participating-discord-servers).

```bash
docker exec -i antiscam python -B - <<'PY'
import asyncio
import logging

import discord

from config import BOT_TOKEN
from data_manager import load_federation_config

async def main():
	configured_ids = set(load_federation_config()["federated_guild_ids"])
	async with discord.Client(intents=discord.Intents.default()) as client:
		await client.login(BOT_TOKEN)
		names = [
			guild.name
			async for guild in client.fetch_guilds(limit=None, with_counts=False)
			if guild.id in configured_ids and guild.name.casefold() != "bot playground"
		]
	for name in sorted(names, key=str.casefold):
		print(f"- {name}")

logging.disable(logging.CRITICAL)
asyncio.run(main())
PY
```
