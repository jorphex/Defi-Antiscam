# DeFi Antiscam

DeFi Antiscam screens Discord accounts and messages for scams, phishing, and impersonation. Participating servers share a ban list and can apply its history when they join the federation.

## Join the federation

Contact the maintainer to onboard your Discord server. Find them in the [Yearn Discord](https://discord.gg/yearn) or on [X](https://x.com/JxyHelper). If you already moderate a participating server, use `/contact-maintainer`.

## Participating Discord servers

- Alchemix
- Boardwalk
- Brila Finance
- Goo Exchange
- GridPlus
- Icarus.Finance
- Meridian
- Quantus
- Threshold Network ✜
- Yearn Talk

## What the bot does

- Screens joins against the shared ban list and checks names and available bios. It also checks messages and edits for matching links and keywords.
- Can delete matching messages and time out accounts when the bot has permission. Moderators can review alerts and choose an action. Servers can opt in to automated decisions.
- Shares bans and unbans across participating servers. A moderator can ban an account by ID before it joins or lift a federated ban locally.
- Gives moderators commands to scan existing members, manage filters, review ban statistics, and kick or ban multiple accounts.

The separate [Telegram pilot](docs/telegram.md) reports matches from configured groups. Discord handles moderation and federation.

## Documentation

- [Set up a Discord server](docs/discord.md)
- [Connect the website to bot statistics](docs/stats.md)
- [Set up the Telegram worker](docs/telegram.md)
- [Look up Telegram screening and event records](docs/telegram-reference.md)
- [Run development checks](docs/development.md)
- [Read the Discord privacy policy](PRIVACY.md)

This project draws on the work of [danijelthales](https://github.com/danijelthales).
