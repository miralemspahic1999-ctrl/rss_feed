# AI Radar

A self-hosted aggregator that turns ~40 sources on frontier AI and AI safety (lab blogs, safety orgs, newsletters, arXiv, Hugging Face Daily Papers, Bluesky researchers, Hacker News) into a few clean, deduplicated, ranked feeds for any RSS reader.

| Feed | What's in it |
|---|---|
| `safety.xml` | Alignment, interpretability, evals, control, governance and risk |
| `frontier.xml` | New models, capabilities, research results, compute trends |
| `all.xml` | Everything that passed either topic |
| `digest.xml` | One entry per finished day with the top 20 items, for low-noise reading |
| `sources.opml` | The raw sources, if you'd rather import them into a reader directly |

## Why not just subscribe to 40 feeds?

- **Dedupe across sources.** The same paper on arXiv, HF Daily Papers and in five Bluesky posts becomes one item. Matching uses arXiv ids (abs/pdf/html/HF/alphaXiv, any version), canonical URLs with tracking parameters stripped, and fuzzy titles.
- **Social posts boost what they link to instead of cluttering.** A Bluesky post or HN thread linking to an item already in the feed is folded into it as "Discussed by…", and the likes, points and upvotes raise its rank. That also lifts a strong arXiv paper over the firehose threshold. If the linked article appears in a later run, earlier posts are folded in then.
- **Topic scoring.** Weighted keyword regexes per topic (title hits count double). Trusted sources get a "home topic" bonus; firehoses (arXiv, HN, Bluesky) must match keywords on their own.
- **Firehose control.** arXiv re-announcements of revised papers are skipped, and stricter per-source thresholds apply. HF papers need 15+ upvotes and Bluesky posts a minimum number of likes. Global and per-source exclude rules drop job posts, webinars and the like.
- **Cheap, polite fetching.** Requests run in parallel and use conditional GETs (ETag / Last-Modified), so unchanged feeds cost one 304. Items keep stable ids and first-seen times across runs, so your reader never shows duplicates.
- **Health monitoring.** `index.html` lists every source with its status and consecutive failures, so dead feeds are obvious.

## Setup (GitHub Pages, about 5 minutes, free)

1. Create a new GitHub repo (e.g. `ai-radar`) and push these files.
2. **Settings → Pages → Source: GitHub Actions.**
3. Edit `site.base_url` in `feeds.yaml` to `https://<you>.github.io/ai-radar`.
4. **Actions → Build AI Radar feeds → Run workflow.** After that it runs every 2 hours.
5. Subscribe to `https://<you>.github.io/ai-radar/safety.xml` (and/or `frontier.xml`, `digest.xml`) in your reader.

Notes: GitHub pauses scheduled workflows in repos with no activity for 60 days; re-enable from the Actions tab. The feed URLs are public, but they only contain public content.

## Run locally

```bash
pip install -r requirements.txt
python build.py            # writes public/, keeps state in .state/
python -m pytest tests     # offline tests with simulated sources
```

Any cron job or server works too. Run it every 1–3 hours and serve `public/`.

## Tuning

Everything lives in `feeds.yaml`:

- **Too noisy?** Raise a topic's `min_score`, a firehose's `min_score`, `min_likes` or `min_upvotes`, or lower `home_topic_bonus`.
- **Missing things?** Add keywords (regex → weight), lower thresholds, or add sources.
- **Add a person on Bluesky:** add their handle under `bsky-people`. A starter pack or list URL works as one source covering many people:
  ```yaml
  - name: my-list
    type: bluesky
    list: https://bsky.app/profile/<handle>/lists/<id>   # or starter_pack: <url>
    kind: social
    topics: [safety]
    require_match: true
    min_likes: 10
  ```
- **Add a new topic** (e.g. `robotics`, `ai-policy`): add a block under `topics:` with its keywords. It automatically gets its own `<topic>.xml`.
- **Any site without RSS:** point a `rss` source at a generator such as RSSHub or the community feeds in `Olshansk/rss-feeds` (already used for Anthropic, Meta, UK AISI, FAR.AI, Goodfire, Transluce).

## X / Twitter

X has no RSS, and the free bridges (Nitter, XCancel) are mostly gone. Options, best first:

1. Follow the same people on **Bluesky** (free, built in). Many safety and ML researchers post there.
2. Self-host **RSSHub** with an X `auth_token` (ties the feed to a real X account, which can get rate-limited or locked). Set the `RSSHUB_BASE` repository secret and set `enabled: true` on the `x-people` source.
3. A paid generator (e.g. rss.app) for a few key accounts, added as plain `rss` sources.
