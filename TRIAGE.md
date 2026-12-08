# Triage step — spec & operating rules

Local-only LLM triage for `data/inbox/`. Everything runs against the local
llama-server (`http://127.0.0.1:11435`, model `qwen4-35b-a3b`). No cloud, no
data leaves the box.

## Why a script and not a chat prompt

The local model (35B-A3B, ~3B active params) is reliable at **one small
judgment per call** and unreliable at long multi-part instructions. So the
division of labor is fixed:

- **Python (`triage.py`)** does everything deterministic: scanning, state,
  retries, JSON validation, moving files.
- **The LLM** does exactly one thing per call: classify one story into the
  strict JSON verdict below. Nothing else.
- **The human** decides what leaves the inbox (`apply` moves only clear-cut
  cases; everything ambiguous stays for review).

## Pipeline

```
ingest.py ──> data/inbox/*.md ──> triage.py run ──> data/state/triage.sqlite3
                                        │
              triage.py report  <───────┤   (review verdicts)
              triage.py apply  ──> data/keep/  (score >= --min, conf >= 0.5)
                              └──> data/archive/YYYYMM/  (score 0, action archive)
                              └──> ambiguous items stay in inbox
```

## Commands

```sh
python3 triage.py scan            # inbox items without a verdict
python3 triage.py run             # classify them (idempotent; safe to re-run)
python3 triage.py run --limit 5   # just the 5 newest
python3 triage.py run --force     # redo everything (e.g. after spec changes)
python3 triage.py report          # markdown table sorted by score
python3 triage.py apply           # move keepers/rejects (default --min 3)
python3 triage.py export --out data/state/triage.jsonl
```

`run` records parse/validation failures with the error text and leaves the
item for the review queue — it never guesses. Re-run after fixing anything.

## Verdict schema (controlled vocabulary lives in triage.py)

| Field | Type | Rule |
|---|---|---|
| `relevant` | bool | true iff score >= 2 |
| `score` | int 0–5 | research relevance (0 trivial … 5 major finding) |
| `topics` | list | from controlled vocab only; unknown values are dropped with a warning |
| `statuses` | list | allegation stage / story type, controlled vocab |
| `entities` | list ≤6 | `{name, type: person\|org\|place, role}` |
| `one_line` | str | single-line gist |
| `confidence` | float 0–1 | < 0.5 ⇒ human review, never auto-moved |
| `action` | keep/archive/review | must agree with score; script re-computes if not |

## Changing the spec

Topics, statuses, and relevance criteria are constants at the top of
`triage.py` + the system prompt there. After editing, run
`triage.py run --force` to re-classify. Keep this file in sync.

## If you (an AI agent) are asked to run ingestion work here

Do **not** improvise a bulk prompt to the LLM. The contract is:

1. `python3 triage.py run` (or with `--limit` for batches)
2. `python3 triage.py report` and surface the table + any ERR rows
3. Stop. Do not move or delete files; `apply` is a human decision.