# Connect the website to bot statistics

The home server can fetch the bot's `GET /stats` endpoint over Tailscale. Configure the website to serve the response at `/stats.json`.

## Enable the endpoint

1. Set `PUBLIC_STATS_SOCKET=data/public-stats.sock` in the bot's `.env`. Keep the socket in the private data directory mounted into the container.
2. To exclude test servers from the community and lifetime action counts, set `PUBLIC_STATS_EXCLUDE_GUILD_IDS` to their space-separated Discord guild IDs.
3. Restart the Discord bot.
4. On the bot host, run Tailscale Serve. Replace the sample path with the socket's absolute path on the host.

   ```bash
   sudo tailscale serve --bg "unix:/path/to/antiscam/data/public-stats.sock"
   ```

5. From the home server, append `/stats` to the private HTTPS address that Tailscale Serve prints. Use that URL as the server-side source for `/stats.json`.

The bot creates a `.lock` file beside the socket to coordinate starts. Leave the file in place across restarts.

## Read the response

Each request reads the current guild state, ban count, and federation counters. The endpoint returns HTTP 503 until the bot has loaded its guilds and federation config.

| Field | Meaning |
| --- | --- |
| `participating_communities` | Configured federation servers the bot is currently in, with configured test guilds excluded. |
| `active_bans` | Accounts on the shared ban list, including imported records. |
| `federated_bans_initiated` | Lifetime ban actions recorded by the federation, with configured test guilds excluded. |
| `updated_at` | UTC time when the response was generated, in ISO 8601 format. |
