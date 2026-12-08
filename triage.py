#!/usr/bin/env python3
"""triage.py — LLM triage step for the news-ingest inbox. Local-only.

Design contract (see TRIAGE.md): the LLM does ONE atomic job per call —
classify a single story into a strict JSON verdict. All bookkeeping
(dedupe, state, moving files) is deterministic Python. Python 3.10+,
stdlib only.

Commands:
  scan                 list inbox items lacking a verdict
  run [--limit N] [--force]   classify items missing verdicts (default: all)
  report [--min N]     markdown table of verdicts, sorted by score
  apply [--min N]      move keepers (score>=N) to data/keep/,
                       rejects (score==0, not relevant) to data/archive/YYYYMM/
  export [--out F]     write verdicts as JSONL

State lives in data/state/triage.sqlite3 (guid -> verdict). The inbox
files themselves are never edited; only moved by `apply`.

LLM endpoint: http://127.0.0.1:11435/v1 (llama-server, qwen4-35b-a3b).
Nothing leaves the machine.
"""

from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
INBOX = ROOT / "data" / "inbox"
KEEP = ROOT / "data" / "keep"
ARCHIVE = ROOT / "data" / "archive"
STATE_DB = ROOT / "data" / "state" / "triage.sqlite3"

SERVER_URL = "http://127.0.0.1:11435/v1/chat/completions"
MODEL = "qwen4-35b-a3b"
TEMPERATURE = 0.0
MAX_CONTENT_CHARS = 6000   # enough context for classification, keeps prompts small
MAX_TOKENS = 700
RETRIES = 2                # attempts per item before it goes to the review queue

# Controlled vocabularies. Keep in sync with TRIAGE.md.
TOPICS = [
    "pep-network",           # PEPs, elite families, political personnel
    "crony-capitalism",      # state capture, patronage, rigged procurement
    "offshore-finance",      # shell companies, leaks, hidden wealth
    "sanctions-evasion",     # sanctions busting, export control fraud
    "oligarch-wealth",       # elite asset accumulation, palaces, yachts
    "deep-politics",         # secret power structures, intelligence links
    "cyber-ops",             # hacks, infoops, infrastructure attacks
    "conflict-corruption",   # war economy, reconstruction fraud
    "institutional-integrity",  # courts, regulators, prosecutors
    "other",
]
STATUSES = ["new-allegation", "ongoing-probe", "charges-or-conviction",
            "official-denial", "follow-up", "analysis-opinion", "other"]

VERDICT_KEYS = {
    "relevant": bool,
    "score": int,
    "topics": list,
    "statuses": list,
    "entities": list,
    "one_line": str,
    "confidence": float,
    "action": str,
}
ACTIONS = ["keep", "archive", "review"]

SYSTEM_PROMPT = """You are a research triage classifier for an OSINT researcher \
focused on elite corruption, organized crime, and deep politics. Classify ONE \
news story. Reply with ONLY a JSON object, no markdown, no commentary.

Schema (exact keys):
{
  "relevant": true or false,
  "score": integer 0-5,
  "topics": [one or more of: TOPICSLIST],
  "statuses": [one or more of: STATUSLIST],
  "entities": [{"name": string, "type": "person|org|place", "role": string}],
  "one_line": string,
  "confidence": float 0.0-1.0,
  "action": one of: ACTIONS
}

Rules:
1. score 0-5 = research relevance to: elite corruption, PEP networks, crony \
capitalism, offshore finance, sanctions evasion, oligarch wealth, deep politics, \
cyber/infoops. 0 = trivial/irrelevant, 3 = worth reading, 5 = major finding.
2. "relevant" true only if score >= 2.
3. action: "keep" if score >= 3, "archive" if score <= 1, else "review".
4. topics: pick ONLY from the allowed list; use "other" sparingly.
5. entities: at most 6, only ones central to the story.
6. confidence: how sure you are of the score. If the story is confusing or \
borderline, use confidence < 0.5.
7. Output the JSON object and nothing else."""


# ---------------------------------------------------------------- state

def db() -> sqlite3.Connection:
    STATE_DB.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(STATE_DB)
    con.execute("""CREATE TABLE IF NOT EXISTS verdicts (
        guid TEXT PRIMARY KEY,
        file TEXT NOT NULL,
        score INTEGER NOT NULL,
        action TEXT NOT NULL,
        confidence REAL NOT NULL,
        verdict_json TEXT NOT NULL,
        error TEXT,
        model TEXT,
        created TEXT NOT NULL
    )""")
    return con


# ---------------------------------------------------------------- parsing

FRONT_RE = re.compile(r"^---\n(.*?)\n---\n", re.DOTALL)


def parse_item(path: Path) -> dict:
    text = path.read_text(encoding="utf-8", errors="replace")
    meta = {}
    body = text
    m = FRONT_RE.match(text)
    if m:
        body = text[m.end():]
        for line in m.group(1).splitlines():
            if ":" in line:
                k, _, v = line.partition(":")
                meta[k.strip()] = v.strip().strip('"')
    # crude body text: drop headings/markdown noise, collapse whitespace
    body = re.sub(r"^#+ .*$", "", body, flags=re.MULTILINE)
    body = re.sub(r"\s+", " ", body).strip()
    meta["_body"] = body
    return meta


# ---------------------------------------------------------------- llm

def call_llm(system: str, user: str) -> str:
    payload = {
        "model": MODEL,
        "temperature": TEMPERATURE,
        "max_tokens": MAX_TOKENS,
        "stream": False,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
    }
    req = urllib.request.Request(
        SERVER_URL,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=300) as resp:
        data = json.loads(resp.read().decode())
    return data["choices"][0]["message"]["content"]


def extract_json(raw: str) -> dict:
    raw = raw.strip()
    if raw.startswith("```"):
        raw = re.sub(r"^```[a-z]*\n?", "", raw)
        raw = re.sub(r"\n?```$", "", raw.strip())
    start, end = raw.find("{"), raw.rfind("}")
    if start == -1 or end == -1:
        raise ValueError("no JSON object in response")
    return json.loads(raw[start:end + 1])


def validate(v: dict) -> tuple[dict, list[str]]:
    """Return (cleaned verdict, list of warnings). Raises ValueError on
    structural failure (missing key / wrong type)."""
    warns: list[str] = []
    for key, typ in VERDICT_KEYS.items():
        if key not in v:
            raise ValueError(f"missing key: {key}")
    if not isinstance(v["relevant"], bool):
        raise ValueError("relevant not bool")
    if not isinstance(v["score"], int) or not 0 <= v["score"] <= 5:
        raise ValueError(f"score out of range: {v['score']!r}")
    if not isinstance(v["confidence"], (int, float)) or not 0 <= v["confidence"] <= 1:
        raise ValueError(f"confidence out of range: {v['confidence']!r}")
    if not isinstance(v["topics"], list) or not v["topics"]:
        raise ValueError("topics must be a non-empty list")
    bad = [t for t in v["topics"] if t not in TOPICS]
    if bad:
        warns.append(f"unknown topics dropped: {bad}")
        v["topics"] = [t for t in v["topics"] if t in TOPICS] or ["other"]
    if not isinstance(v["statuses"], list):
        v["statuses"] = []
    bad = [s for s in v["statuses"] if s not in STATUSES]
    if bad:
        warns.append(f"unknown statuses dropped: {bad}")
        v["statuses"] = [s for s in v["statuses"] if s in STATUSES]
    ents = []
    for e in v["entities"] if isinstance(v["entities"], list) else []:
        if isinstance(e, dict) and {"name", "type", "role"} <= set(e):
            ents.append({"name": str(e["name"])[:120],
                         "type": str(e["type"])[:20],
                         "role": str(e["role"])[:120]})
        else:
            warns.append("dropped malformed entity")
    v["entities"] = ents[:6]
    if v["action"] not in ACTIONS:
        warns.append(f"bad action {v['action']!r}, recomputed")
        v["action"] = "keep" if v["score"] >= 3 else ("archive" if v["score"] <= 1 else "review")
    # cross-checks: keep internal consistency
    if v["action"] == "keep" and v["score"] < 3:
        warns.append("action keep but score < 3 -> review")
        v["action"] = "review"
    if v["action"] == "archive" and v["score"] > 1:
        warns.append("action archive but score > 1 -> review")
        v["action"] = "review"
    return v, warns


# ---------------------------------------------------------------- commands

def classify(path: Path, meta: dict, con: sqlite3.Connection) -> dict:
    system = SYSTEM_PROMPT.replace("TOPICSLIST", ", ".join(TOPICS)) \
                        .replace("STATUSLIST", ", ".join(STATUSES)) \
                        .replace("ACTIONS", ", ".join(ACTIONS))
    user = (
        f"TITLE: {meta.get('title', '')}\n"
        f"SOURCE: {meta.get('source', '')}\n"
        f"PUBLISHED: {meta.get('published', '')}\n"
        f"STORY:\n{meta['_body'][:MAX_CONTENT_CHARS]}\n"
    )
    last_err = None
    for attempt in range(RETRIES):
        try:
            raw = call_llm(system, user)
            verdict, warns = validate(extract_json(raw))
            return {"verdict": verdict, "warnings": warns, "error": None}
        except Exception as exc:  # noqa: BLE001 — record, retry, then queue
            last_err = f"attempt {attempt + 1}: {type(exc).__name__}: {exc}"
            time.sleep(1)
    return {"verdict": None, "warnings": [], "error": last_err}


def cmd_scan(_args):
    con = db()
    seen = {r[0] for r in con.execute("SELECT guid FROM verdicts")}
    n = 0
    for path in sorted(INBOX.glob("*.md")):
        meta = parse_item(path)
        guid = meta.get("guid", str(path))
        if guid not in seen:
            print(path.name)
            n += 1
    print(f"\n{n} item(s) without verdict (inbox has "
          f"{len(list(INBOX.glob('*.md')))} files)", file=sys.stderr)


def cmd_run(args):
    con = db()
    done = {r[0] for r in con.execute("SELECT guid FROM verdicts WHERE error IS NULL")}
    forced = {r[0] for r in con.execute("SELECT guid FROM verdicts WHERE error IS NOT NULL")}
    paths = sorted(INBOX.glob("*.md"))
    if args.limit:
        paths = paths[-args.limit:]
    count = 0
    for path in paths:
        meta = parse_item(path)
        guid = meta.get("guid", str(path))
        if guid in done and not args.force:
            continue
        result = classify(path, meta, con)
        v = result["verdict"]
        con.execute(
            "INSERT OR REPLACE INTO verdicts VALUES (?,?,?,?,?,?,?,?,?)",
            (guid, path.name,
             v["score"] if v else -1,
             v["action"] if v else "review",
             v["confidence"] if v else 0.0,
             json.dumps(v) if v else "",
             result["error"],
             MODEL if v else "",
             datetime.now(timezone.utc).isoformat()),
        )
        con.commit()
        tag = "ERR " if result["error"] else f"{v['score']}/5 "
        extra = f" [{'; '.join(result['warnings'])}]" if result["warnings"] else ""
        line = (v["one_line"] if v else result["error"]) or ""
        print(f"{tag}{path.name}: {line[:100]}{extra}")
        count += 1
    print(f"\nclassified {count} item(s)", file=sys.stderr)


def cmd_report(args):
    con = db()
    rows = con.execute(
        "SELECT score, action, confidence, verdict_json, error, file "
        "FROM verdicts ORDER BY score DESC, confidence DESC").fetchall()
    if not rows:
        print("no verdicts yet — run: python3 triage.py run")
        return
    print("| score | conf | action | file | one-liner |")
    print("|---|---|---|---|---|")
    for score, action, conf, vjson, err, fname in rows:
        if err:
            print(f"| ERR | - | review | {fname} | {err[:80]} |")
            continue
        v = json.loads(vjson)
        print(f"| {score} | {conf:.2f} | {action} | {fname} | {v['one_line'][:90]} |")


def _archive_dir(published: str) -> Path:
    try:
        month = published[:7].replace("-", "")
    except Exception:  # noqa: BLE001
        month = datetime.now(timezone.utc).strftime("%Y%m")
    d = ARCHIVE / month
    d.mkdir(parents=True, exist_ok=True)
    return d


def cmd_apply(args):
    con = db()
    rows = con.execute("SELECT guid, file, score, action, confidence FROM verdicts").fetchall()
    moved_keep = moved_arch = 0
    for guid, fname, score, action, conf in rows:
        src = INBOX / fname
        if not src.exists():
            continue
        if score >= args.min and action in ("keep", "review") and conf >= 0.5:
            KEEP.mkdir(parents=True, exist_ok=True)
            src.rename(KEEP / fname)
            moved_keep += 1
            print(f"keep   -> data/keep/{fname}")
        elif score == 0 and action == "archive":
            meta = parse_item(src)
            dst = _archive_dir(meta.get("published", ""))
            src.rename(dst / fname)
            moved_arch += 1
            print(f"archiv -> data/archive/{dst.name}/{fname}")
        else:
            print(f"review  {fname} (score={score}, conf={conf:.2f}) — left in inbox")
    print(f"\nmoved {moved_keep} to keep, {moved_arch} to archive; "
          "the rest stay in inbox for human review", file=sys.stderr)


def cmd_export(args):
    con = db()
    out = open(args.out, "w", encoding="utf-8") if args.out else sys.stdout
    for (vjson, fname) in con.execute(
            "SELECT verdict_json, file FROM verdicts WHERE error IS NULL"):
        out.write(json.dumps(json.loads(vjson) | {"file": fname}) + "\n")
    if args.out:
        print(f"wrote {args.out}", file=sys.stderr)


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("scan").set_defaults(fn=cmd_scan)
    r = sub.add_parser("run")
    r.add_argument("--limit", type=int, default=0, help="only the last N inbox items")
    r.add_argument("--force", action="store_true", help="re-classify even if verdict exists")
    r.set_defaults(fn=cmd_run)
    rp = sub.add_parser("report")
    rp.add_argument("--min", type=int, default=0)
    rp.set_defaults(fn=cmd_report)
    a = sub.add_parser("apply")
    a.add_argument("--min", type=int, default=3, help="keep threshold (score >= min)")
    a.set_defaults(fn=cmd_apply)
    e = sub.add_parser("export")
    e.add_argument("--out")
    e.set_defaults(fn=cmd_export)
    args = p.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()