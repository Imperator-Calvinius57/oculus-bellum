# Monitoring the situation

Live map and feeds for the Caribbean, the Iran war, Ukraine, Africa, Colombia, Papua and the Pakistan–Afghanistan border.

**Open it: https://calvinmazloumbusiness-crypto.github.io/situation/**

- `situation/index.html` is the page; `situation/data/static.js` is the hand-curated layer (bases, ranges, ships, strikes, corridors, briefs).
- `tools/situation-feeds.py` collects news, Telegram, Bluesky, Mastodon, Lemmy, GDELT, NASA FIRMS, adsb.lol, Yahoo Finance and DeepStateMap. No API keys.
- `.github/workflows/update.yml` runs it every 10 minutes (GitHub may delay scheduled runs) and redeploys the site.

Positions, ranges and troop numbers are open-source estimates; posts and machine-coded events are unverified.
