# Personal news ingestion tool

A local-only collector for research and archiving workflows (tested with OCCRP feeds).

A small, local-only collector that polls RSS/Atom feeds, de-duplicates stories, and stages
new ones as Markdown in a temp inbox. Standard library only — no pip packages, no cloud
services, no browser automation, no LLM calls. Works on Python 3.10+ (verified on your
pyenv 3.10.6, uv 3.12.13 and system 3.14.10). You can add a triage step later.

```
feeds (RSS) ──> ingest.py ──> data/inbox/*.md  ──> [your triage / Obsidian / analyst step]
                    │             │
                    │             └── --archive --> data/archive/YYYYMM/
                    └── SQLite state + raw XML snapshots (audit trail)
```

## What was verified on this machine (2026-11-19)

- OCCRP advertises **7 official RSS feeds** in its homepage `<link rel="alternate">` tags:
  main, Investigations, News, Scoops, Projects, Features, Announcements.
- Feeds include **full article text** in `content:encoded`, plus `guid`, `pubDate`,
  `description`, `dc:creator`, categories and outbound links. No per-article scraping needed.
- Main feed cache TTL is **15 minutes** (`Cache-Control: max-age=900`), so a 15-minute poll
  is effectively "as published." There is no webhook / push API.
- Two successful test polls ingested **22 recent stories**; the section feeds added 0
  duplicates thanks to GUID de-duplication. Second run: 0 new. Working.
- OCCRP `robots.txt` allows generic agents with **`Crawl-delay: 1`** but explicitly
  disallows AI-company crawler UAs (`GPTBot`, `ClaudeBot`, etc.). This collector uses a
  neutral personal-reader UA, honors the 1-second delay, makes conditional GETs, and
  reads only the RSS endpoint. Decide for yourself whether downstream LLM processing of
  the staged files fits your use case; nothing in this tool sends data anywhere.

## Layout

```
news-ingest/
├── ingest.py              # collector CLI
├── sources.toml           # your source list (edit this)
├── systemd/               # timer units
├── data/
│   ├── inbox/             # TEMP staging: new stories land here (mode 0700)
│   ├── archive/YYYYMM/    # drained inbox
│   ├── raw/<source_id>/   # raw feed XML snapshots
│   ├── state/seen.sqlite3 # dedupe + fetch state
│   ├── logs/ingest.log
│   └── manifest.jsonl     # append-only JSONL event log
```

## Commands

```bash
cd news-ingest
python3 ingest.py --init                        # already done
python3 ingest.py --once                        # poll all enabled feeds now
python3 ingest.py --once --source occrp-news    # one feed only
python3 ingest.py --once --dry-run              # preview, no output files
python3 ingest.py --status                      # feed health + counts
python3 ingest.py --discover https://example.org   # find a site's RSS feeds
python3 ingest.py --archive                     # drain inbox -> dated archive
python3 ingest.py --prune                       # delete inbox/raw files older than retention
```

## Browsing stories

```bash
python3 browse.py                               # three-panel terminal reader
python3 browse.py --data "/path/to/_ingest"     # browse a different data directory
```

The left panel lists **inbox/archive folders**; press `s` to group by source or tag
instead. The middle panel lists stories and the right panel shows the article.
Use arrows or `h`/`j`/`k`/`l`, `Tab` to switch panels, and `Space`/`PgUp` to scroll.
`/` searches titles, full text, tags and URLs. `a` archives the selected inbox story,
`o` opens its URL, `v` opens the Markdown in `$EDITOR`, `r` rescans, and `?` shows help.

`browse.py` also uses only the standard library and never changes the collector's
SQLite state. Archiving from the browser moves the file, like `ingest.py --archive`.

## Adding sources

Edit `sources.toml`. Use `--discover <site>` to find feed URLs, then append:

```toml
[[sources]]
id = "some-outlet"
name = "Some Outlet"
url = "https://example.org/feed.xml"
enabled = true
tags = ["osint", "finance"]
```

IDs must be unique. Set `enabled = false` to pause a source without deleting it.
De-duplication is global by GUID, so overlapping feeds from the same publisher won't
produce duplicate files. `lookback_days` (default 14) controls how far back the first
import reaches; older items in a feed are ignored on every run. Bad config (duplicate
IDs, missing/invalid URLs, non-numeric settings) fails fast with a clear error.

Both RSS 2.0 and Atom 1.0 feeds are supported: Atom entries use `<id>` as the GUID,
the alternate `<link>` as the URL, and `<published>`/`<updated>` for dates.

### Settings

All keys in `[settings]` are optional; defaults are shown here.

| Key | Default | Meaning |
| --- | --- | --- |
| `user_agent` | `personal-news-reader/1.0 …` | Sent on all requests and used for robots.txt matching |
| `timeout_seconds` | `20` | Per-request socket timeout |
| `default_delay_seconds` | `1.0` | Polite floor between hits to the same host |
| `lookback_days` | `14` | Ignore items older than this |
| `retention_days` | `30` | Age cutoff for `--prune` |
| `max_body_chars` | `30000` | Cap on extracted article text |
| `max_feed_bytes` | `20000000` | Reject oversized feed bodies (and decompressed gzip bombs) |
| `max_retries` | `2` | Extra attempts on timeouts, 5xx and 429 (exponential backoff, honors `Retry-After`) |

## Scheduling

Two options — enable **one** timer, not both.

### Near-real-time (every 15 minutes) — recommended

```bash
mkdir -p ~/.config/systemd/user
cp systemd/news-ingest.{service,timer} ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now news-ingest.timer
systemctl --user list-timers news-ingest.timer
```

`Persistent=true` means missed runs after a reboot/suspend are caught up.
`RandomizedDelaySec=120` avoids hammering the publisher on exact boundaries.

### Once daily at 07:00

```bash
cp systemd/news-ingest.service ~/.config/systemd/user/
cp systemd/news-ingest-daily.timer ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now news-ingest-daily.timer
```

The units in `systemd/` assume the checkout lives at `~/news-ingest` (`%h/news-ingest`).
Adjust `WorkingDirectory`/`ExecStart` if you clone it elsewhere.

If you want polling to continue while logged out:

```bash
loginctl enable-linger $USER
```

Optional weekly cleanup timer can be added with a `news-ingest-prune.service/timer`
pair (templates included in `systemd/`).

Plain cron alternative:

```
*/15 * * * * /usr/bin/python3 $HOME/news-ingest/ingest.py --once >> $HOME/news-ingest/data/logs/cron.log 2>&1
```

## Notes / troubleshooting

- `python3` in your fish shell resolves to pyenv 3.10.6 (`~/.pyenv/shims/python3`), which has
  no `tomllib`. The collector includes a small TOML-subset fallback parser for that case, so
  plain `python3 ingest.py ...` works. The systemd units use `/usr/bin/python3` (3.14.10).

- Cloudflare may ignore `If-Modified-Since` and answer 200 with the full feed; GUID
  de-duplication makes this harmless. Raw snapshots accumulate as one file per poll;
  prune them with `--prune`.
- If a source disappears, check `python3 ingest.py --status` for `error=` and the feed's
  last HTTP status. A non-zero exit happens only when every selected source fails.
- To point the staging folder at a notes vault instead, run with
  `--data "/path/to/vault/_ingest"` (quotes required) and use matching paths
  in the systemd unit.
- Feeds are treated as untrusted input: HTML is converted to plain text, scripts/styles
  are stripped, bodies are capped at `max_body_chars`, downloads are capped at
  `max_feed_bytes`, and gzip/deflate decompression is limited to the same bound.
- robots.txt is parsed per user-agent group with path-level `Allow`/`Disallow` and
  `Crawl-delay`. Rules aimed at other bots (e.g. `GPTBot`) no longer affect this reader,
  and a group naming this reader wins over a wildcard group.
- Overlapping runs (timer + manual poll) are serialized with an advisory lock, and
  duplicate GUIDs use `INSERT OR IGNORE`, so concurrent runs neither crash nor write
  the same story twice. Fetch failures are retried with bounded backoff and recorded
  in `data/logs/ingest.log`.
- Conditional GET headers (`Last-Modified`, `ETag`) are matched case-insensitively, so
  servers that lowercase header names still get 304 responses.
- `--dry-run` is side-effect free for stories: it writes no inbox/raw files and does not
  advance ETag/Last-Modified state, so a later real poll still sees every previewed item.
