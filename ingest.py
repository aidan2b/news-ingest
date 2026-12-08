#!/usr/bin/env python3
"""Local, dependency-free RSS collector for a personal OSINT ingestion pipeline.

Polls a configurable list of RSS feeds, de-duplicates by GUID, and writes new
stories as Markdown files into a staging inbox. All state is local SQLite.

Usage:
    python3 ingest.py --init
    python3 ingest.py --once
    python3 ingest.py --status
    python3 ingest.py --discover https://example.org
    python3 ingest.py --prune
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sqlite3
import sys
import time
import zlib
try:
    import tomllib  # Python 3.11+
except ModuleNotFoundError:  # Python 3.10 and older
    tomllib = None  # type: ignore[assignment]
try:
    import fcntl  # POSIX advisory locking (serialises concurrent polls)
except ImportError:  # pragma: no cover - non-POSIX platforms
    fcntl = None  # type: ignore[assignment]
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

VERSION = "1.1.0"
APP_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG = APP_DIR / "sources.toml"
DEFAULT_DATA = APP_DIR / "data"
UA = "personal-news-reader/1.0 (personal RSS reader; local use)"

MAX_FEED_BYTES = 20_000_000       # hard cap on a single downloaded feed
MAX_ROBOTS_BYTES = 200_000        # hard cap on robots.txt
RETRY_BACKOFF_CAP = 30            # seconds; upper bound for retry backoff
RETRY_AFTER_CAP = 60              # seconds; upper bound for Retry-After


class ConfigError(Exception):
    """Raised when sources.toml is missing required or well-formed values."""


# --------------------------------------------------------------------------
# Config + storage
# --------------------------------------------------------------------------

def _strip_toml_comment(line: str) -> str:
    out: list[str] = []
    quote = ""
    escaped = False
    for char in line:
        if quote:
            out.append(char)
            if escaped:
                escaped = False
            elif char == "\\" and quote == '"':
                escaped = True
            elif char == quote:
                quote = ""
        elif char in ('"', "'"):
            quote = char
            out.append(char)
        elif char == "#":
            break
        else:
            out.append(char)
    return "".join(out)


def _toml_scalar(value: str) -> Any:
    if value.startswith('"'):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value.strip('"')
    if value.startswith("'"):
        return value[1:-1]
    if value.lower() in ("true", "false"):
        return value.lower() == "true"
    if value.startswith("["):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return [v.strip().strip("'\"") for v in value[1:-1].split(",") if v.strip()]
    for caster in (int, float):
        try:
            return caster(value)
        except ValueError:
            continue
    return value


def _parse_simple_toml(text: str) -> dict[str, Any]:
    """Parse the small TOML subset used by sources.toml (no dependency).

    Supports tables, array-of-tables, scalars and multi-line arrays.
    """
    result: dict[str, Any] = {}
    current: dict[str, Any] = result
    pending = ""
    for raw in text.splitlines():
        line = _strip_toml_comment(raw).strip()
        if not line and not pending:
            continue
        pending = f"{pending} {line}".strip() if pending else line
        # Keep reading until brackets inside a value are balanced.
        if pending.count("[") > pending.count("]"):
            continue
        line, pending = pending, ""
        if line.startswith("[["):
            key = line[2:line.index("]]")].strip()
            current = {}
            result.setdefault(key, []).append(current)
        elif line.startswith("["):
            key = line[1:line.index("]")].strip()
            current = result.setdefault(key, {})
        elif "=" in line:
            key, value = line.split("=", 1)
            current[key.strip().strip("'\"")] = _toml_scalar(value.strip())
    return result


def _coerce_int(value: Any, label: str, minimum: int = 1) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        raise ConfigError(f"{label} must be an integer, got {value!r}") from None
    if number < minimum:
        raise ConfigError(f"{label} must be >= {minimum}, got {number}")
    return number


def validate_config(cfg: dict[str, Any]) -> None:
    """Fail early on bad config instead of mid-poll surprises."""
    settings = cfg["settings"]
    if not isinstance(settings, dict):
        raise ConfigError("[settings] must be a table")
    if not str(settings.get("user_agent", "")).strip():
        raise ConfigError("settings.user_agent must not be empty")
    for key in ("timeout_seconds", "max_body_chars", "max_feed_bytes", "max_retries"):
        settings[key] = _coerce_int(settings.get(key), f"settings.{key}")
    for key in ("lookback_days", "retention_days"):
        settings[key] = _coerce_int(settings.get(key), f"settings.{key}", minimum=0)
    try:
        delay = float(settings.get("default_delay_seconds", 1.0))
    except (TypeError, ValueError):
        raise ConfigError("settings.default_delay_seconds must be a number") from None
    if delay < 0:
        raise ConfigError("settings.default_delay_seconds must be >= 0")
    settings["default_delay_seconds"] = delay

    sources = cfg["sources"]
    if not isinstance(sources, list) or not sources:
        raise ConfigError("no [[sources]] entries found")
    seen: set[str] = set()
    for index, src in enumerate(sources):
        if not isinstance(src, dict):
            raise ConfigError(f"sources[{index}] must be a table")
        sid = str(src.get("id", "")).strip()
        if not sid:
            raise ConfigError(f"sources[{index}] is missing 'id'")
        if sid in seen:
            raise ConfigError(f"duplicate source id: {sid!r}")
        seen.add(sid)
        src["id"] = sid
        src.setdefault("name", sid)
        url = str(src.get("url", "")).strip()
        parts = urllib.parse.urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.netloc:
            raise ConfigError(f"source {sid!r}: invalid URL {url!r}")
        src["url"] = url
        if not isinstance(src.get("enabled", True), bool):
            raise ConfigError(f"source {sid!r}: enabled must be true or false")
        tags = src.get("tags", [])
        if not isinstance(tags, list) or any(not isinstance(tag, str) for tag in tags):
            raise ConfigError(f"source {sid!r}: tags must be a list of strings")


def load_config(path: Path) -> dict[str, Any]:
    if tomllib is not None:
        with path.open("rb") as fh:
            cfg = tomllib.load(fh)
    else:
        cfg = _parse_simple_toml(path.read_text(encoding="utf-8"))
    settings = {
        "user_agent": UA,
        "timeout_seconds": 20,
        "default_delay_seconds": 1.0,
        "lookback_days": 14,
        "retention_days": 30,
        "max_body_chars": 30000,
        "max_feed_bytes": MAX_FEED_BYTES,
        "max_retries": 2,
    }
    settings.update(cfg.get("settings", {}) or {})
    cfg["settings"] = settings
    cfg["sources"] = cfg.get("sources") or []
    validate_config(cfg)
    return cfg


def ensure_dirs(data: Path) -> dict[str, Path]:
    paths = {
        "data": data,
        "state": data / "state",
        "inbox": data / "inbox",
        "archive": data / "archive",
        "raw": data / "raw",
        "logs": data / "logs",
    }
    for key in ("data", "state", "inbox", "archive", "raw", "logs"):
        paths[key].mkdir(parents=True, exist_ok=True, mode=0o700)
        paths[key].chmod(0o700)
    return paths


def open_db(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS items (
        guid        TEXT PRIMARY KEY,
        title       TEXT NOT NULL,
        url         TEXT,
        source_id   TEXT NOT NULL,
        sources_seen TEXT NOT NULL,
        published   TEXT,
        fetched     TEXT NOT NULL,
        filepath    TEXT,
        tags        TEXT NOT NULL DEFAULT '[]'
    );
    CREATE INDEX IF NOT EXISTS idx_items_source ON items(source_id);
    CREATE INDEX IF NOT EXISTS idx_items_published ON items(published);

    CREATE TABLE IF NOT EXISTS feeds (
        source_id      TEXT PRIMARY KEY,
        last_modified  TEXT,
        last_etag      TEXT,
        last_status    INTEGER,
        last_fetched   TEXT,
        item_count     INTEGER,
        error          TEXT
    );

    CREATE TABLE IF NOT EXISTS runs (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        started      TEXT NOT NULL,
        finished     TEXT,
        new_items    INTEGER DEFAULT 0,
        sources_ok   INTEGER DEFAULT 0,
        sources_bad  INTEGER DEFAULT 0,
        notes        TEXT
    );
    """)
    conn.commit()


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# --------------------------------------------------------------------------
# Polite fetching (robots.txt, conditional GET, crawl delay)
# --------------------------------------------------------------------------

def robots_base(url: str) -> str:
    parts = urllib.parse.urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}"


class RobotsRules:
    """Parsed robots.txt: a list of (agents, rules, crawl_delay) groups."""

    def __init__(self) -> None:
        self.groups: list[tuple[set[str], list[tuple[str, str]], float]] = []


def fetch_robots(url: str, ua: str, timeout: int) -> RobotsRules | None:
    """Fetch and parse robots.txt. None means 'no usable robots.txt'."""
    parts = urllib.parse.urlsplit(url)
    robots_url = f"{parts.scheme}://{parts.netloc}/robots.txt"
    try:
        req = urllib.request.Request(robots_url, headers={"User-Agent": ua})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = resp.read(MAX_ROBOTS_BYTES + 1)
    except Exception:
        return None
    if len(data) > MAX_ROBOTS_BYTES:
        return None
    lines = data.decode("utf-8", "replace").splitlines()

    rules = RobotsRules()
    agents: list[str] = []
    entries: list[tuple[str, str]] = []
    delay = 0.0
    in_rules = False

    def flush() -> None:
        nonlocal agents, entries, delay, in_rules
        if agents:
            rules.groups.append((set(agents), entries, delay))
        agents, entries, delay, in_rules = [], [], 0.0, False

    for raw in lines:
        line = raw.split("#", 1)[0].strip()
        if not line:
            flush()
            continue
        if ":" not in line:
            continue
        key, value = (part.strip() for part in line.split(":", 1))
        key = key.lower()
        if key == "user-agent":
            # A User-agent line following any rule starts a new group.
            if in_rules:
                flush()
            agents.append(value.lower())
        else:
            in_rules = True
            if key in ("disallow", "allow"):
                entries.append((key, value))
            elif key == "crawl-delay":
                try:
                    delay = max(delay, float(value))
                except ValueError:
                    pass
    flush()
    return rules


def _robots_pattern_match(pattern: str, path: str) -> bool:
    if not pattern:  # an empty Disallow means "allow everything"
        return False
    anchored = pattern.endswith("$")
    if anchored:
        pattern = pattern[:-1]
    regex = "".join(".*" if char == "*" else re.escape(char) for char in pattern)
    return re.match("^" + regex + ("$" if anchored else ""), path) is not None


def robots_policy(url: str, ua: str, rules: RobotsRules | None) -> tuple[bool, float]:
    """Return (allowed, crawl_delay) for *url* under the parsed robots rules.

    Honours per-user-agent groups, Allow/Disallow path rules (longest match
    wins, Allow on ties) and Crawl-delay from the matching group.
    """
    if rules is None or not rules.groups:
        return True, 0.0
    parts = urllib.parse.urlsplit(url)
    path = parts.path or "/"
    if parts.query:
        path += "?" + parts.query

    token = ua.split("/", 1)[0].lower()
    matched = [
        group for group in rules.groups
        if any(agent == "*" or agent in token or token in agent for agent in group[0])
    ]
    # A group naming this UA takes precedence over a generic wildcard group.
    specific = [group for group in matched if any(agent != "*" for agent in group[0])]
    selected = specific or matched

    best: tuple[int, bool] | None = None  # (pattern length, allowed)
    for _agents, entries, _delay in selected:
        for kind, pattern in entries:
            if _robots_pattern_match(pattern, path):
                candidate = (len(pattern), kind == "allow")
                if best is None or candidate[0] > best[0] or (
                    candidate[0] == best[0] and candidate[1] and not best[1]
                ):
                    best = candidate

    allowed = True if best is None else best[1]
    delays = [group[2] for group in selected if group[2] > 0]
    return allowed, max(delays) if delays else 0.0


def _parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(value)
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())
    except Exception:
        return None


def _inflate(data: bytes, wbits: int, max_bytes: int) -> bytes:
    """Decompress with a hard output cap (guards against zip bombs)."""
    decompressor = zlib.decompressobj(wbits)
    out = decompressor.decompress(data, max_bytes + 1)
    if len(out) > max_bytes or decompressor.unconsumed_tail:
        raise ValueError(f"decompressed body exceeds {max_bytes} bytes")
    return out


def _decode_body(data: bytes, headers: dict[str, str], max_bytes: int) -> bytes:
    encoding = headers.get("content-encoding", "").lower().split(",", 1)[0].strip()
    if encoding in ("gzip", "x-gzip"):
        return _inflate(data, 16 + zlib.MAX_WBITS, max_bytes)
    if encoding == "deflate":
        try:
            return _inflate(data, zlib.MAX_WBITS, max_bytes)
        except zlib.error:
            return _inflate(data, -zlib.MAX_WBITS, max_bytes)
    return data  # identity or an unknown encoding


def fetch_feed(
    url: str,
    ua: str,
    timeout: int,
    last_modified: str | None,
    last_etag: str | None,
    retries: int = 2,
    retry_delay: float = 1.0,
    max_bytes: int = MAX_FEED_BYTES,
) -> tuple[int | None, bytes, dict[str, str], str | None]:
    """Fetch a feed with conditional GET, gzip support and bounded retries."""
    headers = {
        "User-Agent": ua,
        "Accept": "application/rss+xml, application/atom+xml, application/xml;q=0.9, */*;q=0.8",
        "Accept-Encoding": "gzip, deflate",
    }
    if last_modified:
        headers["If-Modified-Since"] = last_modified
    if last_etag:
        headers["If-None-Match"] = last_etag

    status: int | None = None
    last_error = "request failed"
    retry_after: float | None = None
    for attempt in range(max(0, retries) + 1):
        if attempt:
            delay = min(RETRY_BACKOFF_CAP, max(retry_delay, 1.0) * (2 ** (attempt - 1)))
            if retry_after is not None:
                delay = max(delay, min(retry_after, RETRY_AFTER_CAP))
            time.sleep(delay)
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                status = resp.status
                resp_headers = {key.lower(): value for key, value in resp.headers.items()}
                body = resp.read(max_bytes + 1)
                if len(body) > max_bytes:
                    return status, b"", resp_headers, f"feed exceeds {max_bytes} bytes"
                try:
                    body = _decode_body(body, resp_headers, max_bytes)
                except (ValueError, zlib.error) as exc:
                    return status, b"", resp_headers, f"decode error: {exc}"
                return status, body, resp_headers, None
        except urllib.error.HTTPError as exc:
            status = exc.code
            resp_headers = {key.lower(): value for key, value in (exc.headers or {}).items()}
            if status == 304:
                return 304, b"", resp_headers, None
            last_error = f"HTTP {status} {exc.reason}"
            retry_after = _parse_retry_after(resp_headers.get("retry-after"))
            if status == 429 or 500 <= status < 600:
                continue
            return status, b"", resp_headers, last_error
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            retry_after = None
    return status, b"", {}, last_error


# --------------------------------------------------------------------------
# Feed parsing + HTML to text
# --------------------------------------------------------------------------

def localname(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def child_text(node: ET.Element, name: str) -> str:
    for child in node:
        if localname(child.tag) == name:
            return "".join(child.itertext()).strip()
    return ""


BLOCK_TAGS = {
    "p", "div", "br", "li", "ul", "ol", "h1", "h2", "h3", "h4", "h5", "h6",
    "blockquote", "pre", "tr", "table", "section", "article", "figure", "figcaption",
}
SKIP_TAGS = {"script", "style", "noscript", "svg"}


class TextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.links: list[str] = []
        self.skip_depth = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in SKIP_TAGS:
            self.skip_depth += 1
            return
        if self.skip_depth:
            return
        if tag in BLOCK_TAGS:
            self.parts.append("\n")
        if tag == "a":
            for key, value in attrs:
                if key == "href" and value and value.startswith(("http://", "https://")):
                    if value not in self.links and len(self.links) < 40:
                        self.links.append(value)

    def handle_endtag(self, tag: str) -> None:
        if tag in SKIP_TAGS:
            self.skip_depth = max(0, self.skip_depth - 1)
            return
        if not self.skip_depth and tag in BLOCK_TAGS:
            self.parts.append("\n")

    def handle_data(self, data: str) -> None:
        if not self.skip_depth:
            self.parts.append(data)

    def text(self) -> str:
        raw = "".join(self.parts).replace("\r", "")
        lines = [re.sub(r"[ \t]+", " ", ln).strip() for ln in raw.split("\n")]
        out: list[str] = []
        blank = False
        for line in lines:
            if not line:
                if not blank and out:
                    out.append("")
                blank = True
            else:
                out.append(line)
                blank = False
        return "\n".join(out).strip()


def html_to_text(fragment: str) -> tuple[str, list[str]]:
    parser = TextExtractor()
    try:
        parser.feed(fragment)
        parser.close()
    except Exception:
        pass
    return parser.text(), parser.links


def parse_date(value: str) -> str | None:
    if not value:
        return None
    dt: datetime | None = None
    try:
        dt = parsedate_to_datetime(value)
    except Exception:
        try:  # Atom uses ISO 8601 rather than RFC 2822
            dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def _atom_link(entry: ET.Element) -> str:
    """Prefer the alternate link, fall back to any link with an href."""
    links = [child for child in entry if localname(child.tag) == "link"]
    for child in links:
        if child.get("rel", "alternate") in ("alternate", "") and child.get("href"):
            return child.get("href") or ""
    for child in links:
        if child.get("href"):
            return child.get("href") or ""
    return ""


def _parse_atom(root: ET.Element, max_body_chars: int) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for node in root:
        if localname(node.tag) != "entry":
            continue
        title = child_text(node, "title")
        link = _atom_link(node)
        guid = child_text(node, "id") or link
        date_raw = child_text(node, "published") or child_text(node, "updated")
        summary = child_text(node, "summary")
        content = ""
        creator = ""
        categories: list[str] = []
        for child in node:
            name = localname(child.tag)
            if name == "content":
                content = "".join(child.itertext()).strip()
            elif name == "author":
                creator = child_text(child, "name")
            elif name == "category":
                cat = child.get("term") or "".join(child.itertext()).strip()
                if cat:
                    categories.append(cat)
        body_text, links = html_to_text(content or summary)
        if len(body_text) > max_body_chars:
            body_text = body_text[:max_body_chars].rstrip() + "\n\n[truncated]"
        summary_text, _ = html_to_text(summary)
        items.append({
            "guid": guid.strip(),
            "title": title,
            "url": link,
            "published_raw": date_raw,
            "published": parse_date(date_raw),
            "summary": summary_text,
            "body": body_text,
            "creator": creator,
            "categories": categories,
            "links": links,
        })
    return items


def parse_feed(body: bytes, max_body_chars: int) -> list[dict[str, Any]]:
    root = ET.fromstring(body)
    if localname(root.tag) == "feed":  # Atom 1.0
        return _parse_atom(root, max_body_chars)
    channel = None
    for node in root.iter():
        if localname(node.tag) == "channel":
            channel = node
            break
    if channel is None:
        channel = root

    items: list[dict[str, Any]] = []
    for node in channel:
        if localname(node.tag) != "item":
            continue
        title = child_text(node, "title")
        link = child_text(node, "link")
        guid = child_text(node, "guid") or link
        description = child_text(node, "description")
        content = ""
        creator = ""
        categories: list[str] = []
        for child in node:
            name = localname(child.tag)
            if name == "encoded":
                content = "".join(child.itertext()).strip()
            elif name == "creator":
                creator = "".join(child.itertext()).strip()
            elif name == "category":
                cat = "".join(child.itertext()).strip()
                if cat:
                    categories.append(cat)
        body_text, links = html_to_text(content or description)
        if len(body_text) > max_body_chars:
            body_text = body_text[:max_body_chars].rstrip() + "\n\n[truncated]"
        summary, _ = html_to_text(description)
        items.append({
            "guid": guid.strip(),
            "title": title,
            "url": link,
            "published_raw": child_text(node, "pubDate"),
            "published": parse_date(child_text(node, "pubDate")),
            "summary": summary,
            "body": body_text,
            "creator": creator,
            "categories": categories,
            "links": links,
        })
    return items


# --------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------

def slugify(text: str, limit: int = 60) -> str:
    text = re.sub(r"[^\w\s-]", "", text.lower(), flags=re.UNICODE)
    text = re.sub(r"[-\s]+", "-", text).strip("-")
    return text[:limit].strip("-") or "item"


def yq(value: Any) -> str:
    """JSON-quoted scalar: valid YAML double-quoted string."""
    return json.dumps(value, ensure_ascii=False)


def render_markdown(item: dict[str, Any], source: dict[str, Any], fetched: str) -> str:
    tags = list(source.get("tags", []))
    for cat in item["categories"][:8]:
        tag = "cat:" + slugify(cat, 40)
        if tag not in tags:
            tags.append(tag)
    digest = hashlib.sha1(item["guid"].encode("utf-8", "replace")).hexdigest()[:10]
    fm = [
        "---",
        f"title: {yq(item['title'])}",
        f"source: {yq(source['name'])}",
        f"source_id: {yq(source['id'])}",
        f"url: {yq(item['url'])}",
        f"published: {yq(item['published'] or '')}",
        f"fetched: {yq(fetched)}",
        f"guid: {yq(item['guid'])}",
        f"author: {yq(item['creator'])}",
        f"tags: {yq(tags)}",
        f"content_hash: {yq(digest)}",
        "---",
        "",
        f"# {item['title']}",
        "",
        f"- Source: {source['name']} ({source['id']})",
        f"- Published: {item['published'] or 'unknown'}",
        f"- URL: {item['url']}",
        "",
    ]
    if item["summary"]:
        fm += ["## Summary", "", item["summary"], ""]
    fm += ["## Full text", "", item["body"] or "(no body in feed)", ""]
    if item["links"]:
        fm += ["## Outbound links in article", ""]
        fm += [f"- {link}" for link in item["links"]]
        fm.append("")
    return "\n".join(fm)


def output_path(
    item: dict[str, Any], source: dict[str, Any], paths: dict[str, Path], fetched: str
) -> Path:
    """Choose a unique inbox path without writing anything (safe to call early)."""
    stamp = (item["published"] or fetched)[:16].replace("-", "").replace(":", "").replace("T", "_")
    base = f"{stamp}_{slugify(source['id'], 24)}_{slugify(item['title'])}"
    out = paths["inbox"] / f"{base}.md"
    counter = 2
    while out.exists():
        out = paths["inbox"] / f"{base}_{counter}.md"
        counter += 1
    return out


def write_output(
    item: dict[str, Any],
    source: dict[str, Any],
    paths: dict[str, Path],
    fetched: str,
    out: Path | None = None,
) -> Path:
    out = out or output_path(item, source, paths, fetched)
    out.write_text(render_markdown(item, source, fetched), encoding="utf-8")
    out.chmod(0o600)
    return out


# --------------------------------------------------------------------------
# Commands
# --------------------------------------------------------------------------

def cmd_init(args: argparse.Namespace) -> int:
    ensure_dirs(args.data)
    conn = open_db(args.data / "state" / "seen.sqlite3")
    init_db(conn)
    conn.close()
    if not args.config.exists():
        args.config.write_text(DEFAULT_CONFIG_TEXT, encoding="utf-8")
        print(f"config created: {args.config}")
    else:
        print(f"config already exists: {args.config}")
    print(f"data dir: {args.data}")
    print(f"inbox:    {args.data / 'inbox'}")
    return 0


@contextmanager
def run_lock(path: Path):
    """Serialise overlapping polls (systemd timer + manual run, etc.)."""
    with path.open("a+") as fh:
        acquired = False
        if fcntl is not None:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
                acquired = True
            except OSError as exc:
                print(f"warning: run lock unavailable: {exc}", file=sys.stderr)
        try:
            yield
        finally:
            if acquired:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def poll(cfg: dict[str, Any], args: argparse.Namespace) -> int:
    paths = ensure_dirs(args.data)
    with run_lock(paths["state"] / "ingest.lock"):
        return _poll_locked(cfg, args, paths)


def _poll_locked(cfg: dict[str, Any], args: argparse.Namespace, paths: dict[str, Path]) -> int:
    conn = open_db(paths["state"] / "seen.sqlite3")
    init_db(conn)
    settings = cfg["settings"]
    ua = settings["user_agent"]
    timeout = int(settings["timeout_seconds"])
    fallback_delay = float(settings["default_delay_seconds"])
    lookback = datetime.now(timezone.utc) - timedelta(days=int(settings["lookback_days"]))

    run_id = conn.execute(
        "INSERT INTO runs(started) VALUES (?)", (utcnow(),)
    ).lastrowid
    conn.commit()

    sources = [s for s in cfg["sources"] if s.get("enabled", True)]
    if args.source:
        sources = [s for s in sources if s["id"] in args.source.split(",")]
    if not sources:
        print("No enabled sources selected.", file=sys.stderr)
        return 1

    new_total = 0
    ok = 0
    bad = 0
    errors: list[str] = []
    robots_cache: dict[str, RobotsRules | None] = {}
    last_host_fetch: dict[str, float] = {}

    for src in sources:
        url = src["url"]
        base = robots_base(url)
        if base not in robots_cache:
            robots_cache[base] = fetch_robots(url, ua, timeout)
        allowed, crawl_delay = robots_policy(url, ua, robots_cache[base])
        if not allowed:
            msg = f"[{src['id']}] robots.txt disallows {ua} for {url}; skipping"
            print(msg, file=sys.stderr)
            errors.append(msg)
            conn.execute(
                "UPDATE feeds SET last_status=NULL, last_fetched=?, error=? WHERE source_id=?",
                (utcnow(), msg, src["id"]),
            )
            bad += 1
            continue

        delay = max(crawl_delay, fallback_delay) if crawl_delay else fallback_delay
        elapsed = time.monotonic() - last_host_fetch.get(base, 0.0)
        if elapsed < delay:
            time.sleep(delay - elapsed)

        prior = conn.execute(
            "SELECT last_modified, last_etag FROM feeds WHERE source_id=?", (src["id"],)
        ).fetchone()
        status, body, headers, err = fetch_feed(
            url, ua, timeout,
            prior["last_modified"] if prior else None,
            prior["last_etag"] if prior else None,
            retries=int(settings["max_retries"]),
            retry_delay=max(delay, 1.0),
            max_bytes=int(settings["max_feed_bytes"]),
        )
        last_host_fetch[base] = time.monotonic()

        if err:
            msg = f"[{src['id']}] fetch failed: {err}"
            print(msg, file=sys.stderr)
            errors.append(msg)
            conn.execute(
                "UPDATE feeds SET last_status=?, last_fetched=?, error=? WHERE source_id=?",
                (status, utcnow(), err, src["id"]),
            )
            bad += 1
            continue

        if status == 304:
            print(f"[{src['id']}] 304 Not Modified")
            conn.execute(
                "UPDATE feeds SET last_status=304, last_fetched=?, error=NULL WHERE source_id=?",
                (utcnow(), src["id"]),
            )
            ok += 1
            continue

        try:
            items = parse_feed(body, int(settings["max_body_chars"]))
        except Exception as exc:
            err = f"parse error: {type(exc).__name__}: {exc}"
            msg = f"[{src['id']}] {err}"
            print(msg, file=sys.stderr)
            errors.append(msg)
            conn.execute(
                "UPDATE feeds SET last_status=?, last_fetched=?, error=? WHERE source_id=?",
                (status, utcnow(), err, src["id"]),
            )
            bad += 1
            continue

        if not args.dry_run:
            raw_dir = paths["raw"] / src["id"]
            raw_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            (raw_dir / f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}.xml").write_bytes(body)

        fetched = utcnow()
        added = 0
        for item in items:
            if not item["guid"]:
                continue
            published_dt = None
            if item["published"]:
                try:
                    published_dt = datetime.fromisoformat(item["published"])
                except ValueError:
                    pass
            if published_dt and published_dt < lookback:
                continue
            existing = conn.execute(
                "SELECT sources_seen FROM items WHERE guid=?", (item["guid"],)
            ).fetchone()
            if existing:
                if not args.dry_run:
                    seen = set(filter(None, (existing["sources_seen"] or "").split("|")))
                    if src["id"] not in seen:
                        seen.add(src["id"])
                        conn.execute(
                            "UPDATE items SET sources_seen=? WHERE guid=?",
                            ("|".join(sorted(seen)), item["guid"]),
                        )
                continue
            if args.dry_run:
                print(f"  [dry-run] {item['published']} {item['title'][:80]}")
                added += 1
                continue
            out = output_path(item, src, paths, fetched)
            inserted = conn.execute(
                """INSERT OR IGNORE INTO items
                   (guid, title, url, source_id, sources_seen, published, fetched, filepath, tags)
                   VALUES (?,?,?,?,?,?,?,?,?)""",
                (
                    item["guid"], item["title"], item["url"], src["id"], src["id"],
                    item["published"], fetched, str(out),
                    json.dumps(src.get("tags", []), ensure_ascii=False),
                ),
            )
            if inserted.rowcount == 0:  # another process claimed this GUID first
                continue
            write_output(item, src, paths, fetched, out)
            with (paths["data"] / "manifest.jsonl").open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({
                    "event": "new_item",
                    "source_id": src["id"],
                    "title": item["title"],
                    "url": item["url"],
                    "published": item["published"],
                    "fetched": fetched,
                    "file": str(out),
                    "tags": src.get("tags", []),
                }, ensure_ascii=False) + "\n")
            added += 1
            print(f"  + {item['title'][:90]}")

        if not args.dry_run:
            # Advancing ETag/Last-Modified in a dry run would make the next real
            # poll return 304 and silently skip these stories.
            conn.execute(
                """INSERT INTO feeds
                   (source_id, last_modified, last_etag, last_status, last_fetched, item_count, error)
                   VALUES (?,?,?,?,?,?,NULL)
                   ON CONFLICT(source_id) DO UPDATE SET
                     last_modified=excluded.last_modified,
                     last_etag=excluded.last_etag,
                     last_status=excluded.last_status,
                     last_fetched=excluded.last_fetched,
                     item_count=excluded.item_count,
                     error=NULL""",
                (
                    src["id"], headers.get("last-modified"), headers.get("etag"),
                    status, fetched, len(items),
                ),
            )
        print(f"[{src['id']}] HTTP {status}, {len(items)} items in feed, {added} new")
        new_total += added
        ok += 1

    conn.execute(
        """UPDATE runs SET finished=?, new_items=?, sources_ok=?, sources_bad=? WHERE id=?""",
        (utcnow(), new_total, ok, bad, run_id),
    )
    conn.commit()
    conn.close()

    stamp = utcnow()
    log_lines = [f"{stamp} run={run_id} new={new_total} ok={ok} bad={bad}\n"]
    log_lines += [f"{stamp} run={run_id} ERROR {msg}\n" for msg in errors]
    with (paths["logs"] / "ingest.log").open("a", encoding="utf-8") as fh:
        fh.writelines(log_lines)
    print(f"Done: {new_total} new item(s), {ok} source(s) OK, {bad} failed. Inbox: {paths['inbox']}")
    return 1 if bad and not ok else 0


def cmd_status(args: argparse.Namespace) -> int:
    paths = ensure_dirs(args.data)
    conn = open_db(paths["state"] / "seen.sqlite3")
    init_db(conn)
    print(f"data:  {paths['data']}")
    print(f"inbox: {paths['inbox']} ({len(list(paths['inbox'].glob('*.md')))} .md files)")
    print("\nFeeds:")
    for row in conn.execute("SELECT * FROM feeds ORDER BY source_id"):
        print(f"  {row['source_id']:<24} status={row['last_status']} "
              f"items={row['item_count']} fetched={row['last_fetched']} "
              f"error={row['error'] or '-'}")
    print("\nItems by source:")
    for row in conn.execute(
        "SELECT source_id, COUNT(*) n FROM items GROUP BY source_id ORDER BY n DESC"
    ):
        print(f"  {row['source_id']:<24} {row['n']}")
    row = conn.execute("SELECT * FROM runs ORDER BY id DESC LIMIT 1").fetchone()
    if row:
        print(f"\nLast run: {row['started']} -> {row['finished']} "
              f"(new={row['new_items']}, ok={row['sources_ok']}, bad={row['sources_bad']})")
    conn.close()
    return 0


def cmd_archive(args: argparse.Namespace) -> int:
    """Drain staging inbox into a dated archive folder."""
    paths = ensure_dirs(args.data)
    dest = paths["archive"] / datetime.now(timezone.utc).strftime("%Y%m")
    dest.mkdir(parents=True, exist_ok=True, mode=0o700)
    moved = 0
    for file in sorted(paths["inbox"].glob("*.md")):
        target = dest / file.name
        if target.exists():
            target = dest / f"{file.stem}_{hashlib.sha1(str(file).encode()).hexdigest()[:6]}{file.suffix}"
        file.rename(target)
        with (paths["data"] / "manifest.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({
                "event": "archived", "from": str(file), "to": str(target),
                "at": utcnow(),
            }, ensure_ascii=False) + "\n")
        moved += 1
    print(f"Archived {moved} file(s) to {dest}")
    return 0


def cmd_discover(args: argparse.Namespace) -> int:
    class FeedLinkParser(HTMLParser):
        def __init__(self) -> None:
            super().__init__()
            self.feeds: list[tuple[str, str]] = []

        def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
            if tag.lower() != "link":
                return
            a = {k.lower(): v for k, v in attrs if v}
            rel = a.get("rel", "").lower().split()
            typ = a.get("type", "").lower()
            if "alternate" in rel and ("rss" in typ or "atom" in typ or "xml" in typ):
                if a.get("href"):
                    self.feeds.append((a.get("title", ""), a["href"]))

    url = args.discover
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            html = resp.read(5_000_000).decode("utf-8", "replace")
            final_url = resp.geturl()
    except Exception as exc:
        print(f"Failed to fetch {url}: {exc}", file=sys.stderr)
        return 1
    parser = FeedLinkParser()
    parser.feed(html)
    print(f"Feeds declared by {final_url}:")
    for title, href in dict.fromkeys(parser.feeds):
        print(f"  {title or '(untitled)':<32} {urllib.parse.urljoin(final_url, href)}")
    if not parser.feeds:
        print("  (none found — site may not advertise feeds)")
    return 0


def cmd_prune(args: argparse.Namespace, cfg: dict[str, Any]) -> int:
    paths = ensure_dirs(args.data)
    days = int(args.days if args.days is not None else cfg["settings"]["retention_days"])
    cutoff = datetime.now(timezone.utc).timestamp() - days * 86400
    removed = 0
    for sub in ("inbox", "raw"):
        for file in paths[sub].rglob("*"):
            if file.is_file() and file.stat().st_mtime < cutoff:
                file.unlink()
                removed += 1
    print(f"Removed {removed} file(s) older than {days} day(s) from inbox/ and raw/.")
    return 0


DEFAULT_CONFIG_TEXT = '''# Personal news ingestion sources. Only stdlib RSS/Atom parsing is used.
[settings]
user_agent = "personal-news-reader/1.0 (personal RSS reader; local use)"
timeout_seconds = 20
default_delay_seconds = 1.0   # polite floor; robots.txt Crawl-delay wins if larger
lookback_days = 14            # ignore older items on first import
retention_days = 30           # --prune removes older staged files
max_body_chars = 30000
max_feed_bytes = 20000000     # reject oversized/disproportionate feed bodies
max_retries = 2              # extra attempts on transient network/5xx errors

# OCCRP publishes official RSS feeds (full article text in content:encoded).
# Duplicate stories across feeds are deduplicated by GUID.
[[sources]]
id = "occrp-main"
name = "OCCRP"
url = "https://www.occrp.org/en/feed"
enabled = true
tags = ["occrp", "osint"]

[[sources]]
id = "occrp-investigations"
name = "OCCRP Investigations"
url = "https://www.occrp.org/en/investigations/feed"
enabled = true
tags = ["occrp", "investigation", "osint"]

[[sources]]
id = "occrp-news"
name = "OCCRP News"
url = "https://www.occrp.org/en/news/feed"
enabled = true
tags = ["occrp", "news", "osint"]

[[sources]]
id = "occrp-scoops"
name = "OCCRP Scoops"
url = "https://www.occrp.org/en/scoops/feed"
enabled = true
tags = ["occrp", "scoop", "osint"]

[[sources]]
id = "occrp-features"
name = "OCCRP Features"
url = "https://www.occrp.org/en/features/feed"
enabled = true
tags = ["occrp", "feature", "osint"]

[[sources]]
id = "occrp-projects"
name = "OCCRP Projects"
url = "https://www.occrp.org/en/projects/feed"
enabled = false
tags = ["occrp", "project", "osint"]

[[sources]]
id = "occrp-announcements"
name = "OCCRP Announcements"
url = "https://www.occrp.org/en/announcements/feed"
enabled = false
tags = ["occrp", "announcement"]
'''


def _load_config_or_error(path: Path) -> dict[str, Any] | None:
    try:
        return load_config(path)
    except (ConfigError, OSError, ValueError) as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--data", type=Path, default=DEFAULT_DATA)
    parser.add_argument("--init", action="store_true", help="create directories, DB and sample config")
    parser.add_argument("--once", action="store_true", help="poll all enabled feeds once")
    parser.add_argument("--status", action="store_true", help="show local state")
    parser.add_argument("--discover", metavar="URL", help="list RSS/Atom feeds advertised by a page")
    parser.add_argument("--prune", action="store_true", help="delete staged files older than retention")
    parser.add_argument("--archive", action="store_true", help="drain staged inbox into dated archive")
    parser.add_argument("--days", type=int, help="override retention days for --prune")
    parser.add_argument("--source", help="comma-separated source ids to poll (default: all enabled)")
    parser.add_argument("--dry-run", action="store_true", help="do not write files or DB changes for items")
    parser.add_argument("--version", action="version", version=f"%(prog)s {VERSION}")
    args = parser.parse_args()

    if args.init:
        return cmd_init(args)
    if args.status:
        return cmd_status(args)
    if args.discover:
        return cmd_discover(args)
    if args.prune:
        cfg = _load_config_or_error(args.config)
        return 2 if cfg is None else cmd_prune(args, cfg)
    if args.archive:
        return cmd_archive(args)
    if not args.config.exists():
        parser.error(f"config not found: {args.config} (run with --init first)")
    cfg = _load_config_or_error(args.config)
    return 2 if cfg is None else poll(cfg, args)


if __name__ == "__main__":
    raise SystemExit(main())
