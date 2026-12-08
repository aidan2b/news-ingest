#!/usr/bin/env python3
"""Keyboard-driven terminal browser for stories staged by ingest.py.

Left panel: sections (inbox, archive months, source, category).
Middle panel: stories in the selected section.
Right panel: metadata and readable article text.

Usage:
    python3 browse.py
    python3 browse.py --data path/to/data-dir
    python3 browse.py --data "/path/to/vault/_ingest"   # a notes-vault staging folder

Keys:
    Tab / h / l / left / right    switch panel
    Up / Down / j / k             move selection
    PgUp / PgDn / Space / b       scroll story text
    Home / End                    top / bottom of current panel
    /                             filter stories by title, text or tag
    a                             archive current story (inbox only)
    o                             open story URL in your browser
    Enter / v                     open current story in $EDITOR
    r                             rescan data directory
    ?                             toggle help
    q / Esc                       clear filter, or quit
"""

from __future__ import annotations

import argparse
import curses
import json
import os
import re
import shutil
import subprocess
import sys
import textwrap
import webbrowser
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent
DEFAULT_DATA = APP_DIR / "data"

PANEL_SECTIONS = 0
PANEL_STORIES = 1
PANEL_READER = 2

KEY_LEFT = {curses.KEY_LEFT, ord("h")}
KEY_RIGHT = {curses.KEY_RIGHT, ord("l")}
KEY_DOWN = {curses.KEY_DOWN, ord("j")}
KEY_UP = {curses.KEY_UP, ord("k")}
KEY_SCROLL_DOWN = {curses.KEY_NPAGE, ord(" "), ord("f"), 6}
KEY_SCROLL_UP = {curses.KEY_PPAGE, ord("b"), 2}
KEY_SELECT = {curses.KEY_ENTER, 10, 13}


@dataclass
class Story:
    path: Path
    section: str
    title: str
    source: str
    published: str
    url: str
    tags: list[str]
    body: str

    @property
    def date(self) -> str:
        return self.published[:10] if self.published else self.path.name[:8]


@dataclass
class Section:
    key: str
    label: str
    stories: list[Story]


def parse_story(path: Path, section: str) -> Story:
    """Read front matter without requiring a YAML dependency."""
    text = path.read_text(encoding="utf-8", errors="replace")
    fields: dict[str, str] = {}
    tags: list[str] = []
    if text.startswith("---"):
        match = re.match(r"\A---\s*\n(.*?)\n---\s*\n?", text, re.DOTALL)
        if match:
            for line in match.group(1).splitlines():
                if ":" not in line:
                    continue
                key, value = line.split(":", 1)
                key, value = key.strip(), value.strip()
                fields[key] = value
                if key == "tags":
                    try:
                        tags = [str(tag) for tag in json.loads(value)]
                    except (ValueError, TypeError):
                        tags = []
            text = text[match.end():]

    text = re.sub(r"\A# [^\n]*\n?", "", text, count=1).lstrip("\n")
    # Metadata already appears in the reader header; keep article content only.
    text = re.sub(r"\A(?:- (?:Source|Published|URL):[^\n]*\n)+\n?", "", text)
    title = fields.get("title") or path.stem
    if len(title) >= 2 and title[0] == title[-1] and title[0] in "\"'":
        title = title[1:-1]
    source = fields.get("source") or fields.get("source_id") or "unknown"
    if len(source) >= 2 and source[0] == source[-1] and source[0] in "\"'":
        source = source[1:-1]
    url = fields.get("url", "")
    if len(url) >= 2 and url[0] == url[-1] and url[0] in "\"'":
        url = url[1:-1]
    published = fields.get("published", "").strip("\"'")
    if not published:
        try:
            stamp = path.name[:16]
            published = datetime.strptime(stamp, "%Y%m%d_%H%M").isoformat()
        except ValueError:
            published = ""
    return Story(path, section, title, source, published, url, tags, text)


def load_stories(data: Path) -> list[Story]:
    stories: list[Story] = []
    for path in sorted((data / "inbox").glob("*.md"), reverse=True):
        try:
            stories.append(parse_story(path, "inbox"))
        except OSError:
            continue
    archive = data / "archive"
    if archive.exists():
        for folder in sorted(archive.iterdir(), reverse=True):
            if not folder.is_dir():
                continue
            for path in sorted(folder.glob("*.md"), reverse=True):
                try:
                    stories.append(parse_story(path, f"archive/{folder.name}"))
                except OSError:
                    continue
    return stories


def make_sections(stories: list[Story]) -> dict[str, list[Section]]:
    by_location: dict[str, list[Story]] = {}
    by_source: dict[str, list[Story]] = {}
    by_tag: dict[str, list[Story]] = {}
    for story in stories:
        by_location.setdefault(story.section, []).append(story)
        by_source.setdefault(story.source, []).append(story)
        for tag in story.tags:
            by_tag.setdefault(tag, []).append(story)

    def sorted_sections(group: dict[str, list[Story]], prefix: str) -> list[Section]:
        return [Section(f"{prefix}:{name}", f"{name} ({len(items)})", items)
                for name, items in sorted(group.items())]

    return {
        "location": sorted_sections(by_location, "location"),
        "source": sorted_sections(by_source, "source"),
        "tag": sorted_sections(by_tag, "tag"),
    }


def clip(text: str, width: int) -> str:
    if width <= 1:
        return ""
    text = text.replace("\t", "    ")
    if len(text) <= width:
        return text
    return text[:width - 1] + "…"


def wrap_story(story: Story, width: int) -> list[str]:
    header = [
        f"Source: {story.source}",
        f"Published: {story.published or 'unknown'}",
        f"Tags: {', '.join(story.tags) or '-'}",
        "",
        story.url or "(no URL)",
        "",
        "─" * min(width, 72),
        "",
    ]
    lines: list[str] = []
    for raw in header + story.body.splitlines():
        if not raw.strip():
            lines.append("")
        else:
            lines.extend(textwrap.wrap(raw, width=max(20, width), replace_whitespace=False) or [""])
    return lines


class Browser:
    def __init__(self, stdscr: curses.window, data: Path) -> None:
        self.stdscr = stdscr
        self.data = data
        self.panel = PANEL_STORIES
        self.stories: list[Story] = []
        self.section_groups: dict[str, list[Section]] = {}
        self.section_mode = "location"
        self.section_index = 0
        self.filtered: list[Story] = []
        self.story_index = 0
        self.scroll = 0
        self.filter = ""
        self.message = ""
        self.show_help = False
        self.reader_lines: list[str] = []
        self.reader_width = 0
        self.reader_story: Story | None = None
        self.status = "Starting…"
        self.help_shown_once = False
        self.reload()

    def reload(self) -> None:
        self.stories = load_stories(self.data)
        self.section_groups = make_sections(self.stories)
        self.section_index = min(self.section_index, max(0, len(self.sections) - 1))
        self.story_index = 0
        self.scroll = 0
        self.reader_story = None
        self.apply_filter()
        self.status = f"{len(self.stories)} stories · {self.data}"

    @property
    def sections(self) -> list[Section]:
        return self.section_groups.get(self.section_mode, [])

    def current_section(self) -> Section | None:
        if not self.sections:
            return None
        self.section_index = max(0, min(self.section_index, len(self.sections) - 1))
        return self.sections[self.section_index]

    def current_section_stories(self) -> list[Story]:
        section = self.current_section()
        return section.stories if section else []

    def apply_filter(self) -> None:
        query = self.filter.casefold().strip()
        terms = query.split()
        self.filtered = []
        for story in self.current_section_stories():
            haystack = (f"{story.title}\n{story.body}\n{' '.join(story.tags)}\n"
                        f"{story.source}\n{story.url}").casefold()
            if all(term in haystack for term in terms):
                self.filtered.append(story)
        self.story_index = max(0, min(self.story_index, len(self.filtered) - 1))
        self.scroll = 0
        self.reader_story = None

    def current_story(self) -> Story | None:
        if not self.filtered:
            return None
        self.story_index = max(0, min(self.story_index, len(self.filtered) - 1))
        return self.filtered[self.story_index]

    def cycle_sections(self) -> None:
        modes = ["location", "source", "tag"]
        self.section_mode = modes[(modes.index(self.section_mode) + 1) % len(modes)]
        self.section_index = 0
        self.story_index = 0
        self.apply_filter()

    def move(self, delta: int) -> None:
        if self.panel == PANEL_SECTIONS:
            self.section_index = max(0, min(self.section_index + delta, len(self.sections) - 1))
            self.story_index = 0
            self.apply_filter()
        elif self.panel == PANEL_STORIES:
            self.story_index = max(0, min(self.story_index + delta, len(self.filtered) - 1))
            self.scroll = 0
            self.reader_story = None
        else:
            self.scroll_story(delta)

    def reader_height(self) -> int:
        return max(1, self.stdscr.getmaxyx()[0] - 4)

    def scroll_story(self, delta: int) -> None:
        self.ensure_reader()
        self.scroll = max(0, min(self.scroll + delta,
                                 max(0, len(self.reader_lines) - self.reader_height())))

    def home_end(self, end: bool) -> None:
        if self.panel == PANEL_SECTIONS:
            self.section_index = len(self.sections) - 1 if end else 0
            self.story_index = 0
            self.apply_filter()
        elif self.panel == PANEL_STORIES:
            self.story_index = len(self.filtered) - 1 if end else 0
            self.scroll = 0
            self.reader_story = None
        else:
            self.scroll_story(len(self.reader_lines) if end else -len(self.reader_lines))

    def ensure_reader(self) -> None:
        story = self.current_story()
        height, width = self.stdscr.getmaxyx()
        del height
        reader_width = self.panel_widths(width)[2] - 4
        if story != self.reader_story or reader_width != self.reader_width:
            self.reader_story = story
            self.reader_width = reader_width
            self.reader_lines = wrap_story(story, reader_width) if story else ["No story selected."]
            self.scroll = min(self.scroll, max(0, len(self.reader_lines) - 1))

    def panel_widths(self, width: int) -> tuple[int, int, int]:
        if width >= 120:
            left = max(22, min(32, width // 5))
            middle = max(35, min(52, width // 3))
        else:
            left = max(18, width // 4)
            middle = max(28, width // 3)
        return left, middle, max(20, width - left - middle)

    def addstr(self, y: int, x: int, text: str, width: int, attr: int = 0) -> None:
        if width <= 0:
            return
        try:
            self.stdscr.addnstr(y, x, clip(text, width), width, attr)
        except curses.error:
            # Writing the bottom-right cell is allowed to fail in ncurses.
            pass

    def draw_box(self, y: int, x: int, height: int, width: int, title: str, active: bool) -> None:
        attr = curses.A_BOLD | (curses.color_pair(1) if active else 0)
        self.addstr(y, x, "┌" + "─" * max(0, width - 2) + "┐", width, attr)
        for row in range(1, height - 1):
            self.addstr(y + row, x, "│", 1, attr)
            self.addstr(y + row, x + width - 1, "│", 1, attr)
        self.addstr(y + height - 1, x, "└" + "─" * max(0, width - 2) + "┘", width, attr)
        self.addstr(y, x + 2, f" {title} ", max(0, width - 4), attr)

    def draw(self) -> None:
        self.stdscr.erase()
        height, width = self.stdscr.getmaxyx()
        if width < 70:
            # Two-pane compact mode: folders above stories on the left.
            left = max(24, min(42, width // 3))
            middle, right = 0, width - left
        else:
            left, middle, right = self.panel_widths(width)
        body_height = height - 3
        mode = {"location": "Folders", "source": "Sources", "tag": "Tags"}[self.section_mode]
        compact = width < 70
        section_height = max(5, body_height // 3) if compact else body_height
        story_y = 1 + section_height if compact else 1
        story_height = body_height - section_height if compact else body_height
        story_x = 0 if compact else left
        story_width = left if compact else middle
        self.draw_box(1, 0, section_height, left, f"{mode} [s]", self.panel == PANEL_SECTIONS)
        story_title = f"Stories ({len(self.filtered)})"
        if self.filter:
            story_title += f" /{self.filter}"
        self.draw_box(story_y, story_x, story_height, story_width, story_title,
                      self.panel == PANEL_STORIES)
        story = self.current_story()
        self.draw_box(1, left + middle, body_height, right,
                      clip(story.title if story else "Story", right - 4), self.panel == PANEL_READER)

        visible = section_height - 2
        section_start = max(0, self.section_index - visible + 1)
        for row, index in enumerate(range(section_start, min(len(self.sections), section_start + visible))):
            section = self.sections[index]
            attr = curses.A_REVERSE if index == self.section_index else 0
            self.addstr(2 + row, 1, section.label, left - 2, attr)

        visible = story_height - 2
        story_start = max(0, self.story_index - visible + 1)
        for row, index in enumerate(range(story_start, min(len(self.filtered), story_start + visible))):
            item = self.filtered[index]
            attr = curses.A_REVERSE if index == self.story_index else 0
            self.addstr(story_y + 1 + row, story_x + 1, item.date, 10, attr)
            self.addstr(story_y + 1 + row, story_x + 12, item.title, story_width - 13, attr)

        self.ensure_reader()
        visible = body_height - 2
        self.scroll = min(self.scroll, max(0, len(self.reader_lines) - visible))
        for row, line in enumerate(self.reader_lines[self.scroll:self.scroll + visible]):
            self.addstr(2 + row, left + middle + 2, line, right - 4)

        if len(self.reader_lines) > visible:
            percent = int(100 * min(1, (self.scroll + visible) / len(self.reader_lines)))
            self.addstr(height - 2, width - 9, f" {percent:3}% ", 8)

        self.addstr(0, 0, " NEWS INGEST ", 13, curses.A_BOLD | curses.color_pair(1))
        self.addstr(0, 14, self.status, max(0, width - 15), curses.A_DIM)
        help_line = self.message or (
            "Tab/h/l panels · j/k move · Space/PgUp scroll · / search · s sections · "
            "a archive · o open · v edit · r refresh · ? help · q quit"
        )
        self.addstr(height - 1, 0, help_line, width, curses.A_REVERSE)
        self.stdscr.refresh()

        if self.show_help:
            self.draw_help()

    def draw_help(self) -> None:
        lines = [
            "NEWS INGEST BROWSER — HELP", "",
            "Folders: inbox and archive months. Press s for sources/tags.",
            "j/k or arrows: move; h/l or Tab: switch panel.",
            "Space/PgDn and PgUp: scroll the article; Home/End: top/bottom.",
            "/: search title, full text and tags (Esc clears search).",
            "a: archive selected inbox story into the current month.",
            "o: open article URL; v or Enter: open Markdown in $EDITOR.",
            "r: rescan after ingest.py adds new stories.",
            "q: quit (or clear search). ?: close this help.", "",
            "Press any key to return.",
        ]
        height, width = self.stdscr.getmaxyx()
        box_width = min(width - 4, 80)
        box_height = min(height - 2, len(lines) + 2)
        y, x = max(0, (height - box_height) // 2), max(0, (width - box_width) // 2)
        self.stdscr.attrset(curses.A_REVERSE)
        for row in range(box_height):
            self.addstr(y + row, x, " " * box_width, box_width, curses.A_REVERSE)
        for row, line in enumerate(lines[:box_height - 2]):
            self.addstr(y + row + 1, x + 2, line, box_width - 4, curses.A_REVERSE)
        self.stdscr.attrset(0)
        self.stdscr.refresh()

    def prompt(self, label: str) -> str:
        height, width = self.stdscr.getmaxyx()
        curses.echo()
        curses.curs_set(1)
        self.addstr(height - 1, 0, " " * (width - 1), width - 1, curses.A_REVERSE)
        self.addstr(height - 1, 0, label, width - 1, curses.A_REVERSE)
        self.stdscr.refresh()
        try:
            value = self.stdscr.getstr(height - 1, len(label), 200).decode("utf-8", "replace")
        except (curses.error, KeyboardInterrupt):
            value = ""
        finally:
            curses.noecho()
            curses.curs_set(0)
        return value

    def archive_current(self) -> None:
        story = self.current_story()
        if not story:
            return
        if story.section != "inbox":
            self.message = "Only inbox stories can be archived."
            return
        destination = self.data / "archive" / datetime.now().strftime("%Y%m")
        try:
            destination.mkdir(parents=True, exist_ok=True)
            target = destination / story.path.name
            if target.exists():
                self.message = "Archive already contains this filename."
                return
            story.path.rename(target)
        except OSError as exc:
            self.message = f"Archive failed: {exc}"
            return
        self.message = f"Archived: {target.name}"
        self.stories = [item for item in self.stories if item.path != story.path]
        self.section_groups = make_sections(self.stories)
        self.apply_filter()

    def open_url(self) -> None:
        story = self.current_story()
        if story and story.url:
            webbrowser.open(story.url)
            self.message = "Opened story URL in browser."
        else:
            self.message = "No URL for this story."

    def edit_current(self) -> None:
        story = self.current_story()
        if not story:
            return
        configured = os.environ.get("EDITOR") or os.environ.get("VISUAL")
        if configured:
            command = shutil.which(configured) or configured
        else:
            command = next((editor for name in ("vim", "vi", "nano")
                            if (editor := shutil.which(name))), "")
        if not command:
            self.message = "No editor found. Set EDITOR, e.g. export EDITOR=vim"
            return
        try:
            subprocess.run([command, str(story.path)], check=False)
        except OSError as exc:
            self.message = f"Editor failed: {exc}"
        self.stdscr.clear()

    def run(self) -> None:
        curses.curs_set(0)
        self.stdscr.keypad(True)
        if curses.has_colors():
            curses.start_color()
            curses.use_default_colors()
            curses.init_pair(1, curses.COLOR_CYAN, -1)
        while True:
            self.draw()
            key = self.stdscr.getch()
            self.message = ""
            if self.show_help:
                self.show_help = False
                self.help_shown_once = True
                continue
            if key in (ord("q"), 27):
                if self.filter:
                    self.filter = ""
                    self.apply_filter()
                elif key == ord("q"):
                    return
            elif key == ord("?"):
                self.show_help = True
            elif key in (9,) or key in KEY_RIGHT:
                self.panel = (self.panel + 1) % 3
            elif key in KEY_LEFT:
                self.panel = (self.panel - 1) % 3
            elif key in KEY_DOWN:
                self.move(1)
            elif key in KEY_UP:
                self.move(-1)
            elif key in KEY_SCROLL_DOWN:
                self.panel = PANEL_READER
                self.scroll_story(self.reader_height() - 1)
            elif key in KEY_SCROLL_UP:
                self.panel = PANEL_READER
                self.scroll_story(-(self.reader_height() - 1))
            elif key == curses.KEY_HOME:
                self.home_end(False)
            elif key == curses.KEY_END:
                self.home_end(True)
            elif key == ord("s"):
                self.cycle_sections()
            elif key == ord("/"):
                value = self.prompt("Search (empty clears): /")
                self.filter = value
                self.story_index = 0
                self.apply_filter()
            elif key == ord("a"):
                self.archive_current()
            elif key == ord("o"):
                self.open_url()
            elif key == ord("r"):
                self.reload()
            elif key in KEY_SELECT or key == ord("v"):
                self.edit_current()
            elif key == curses.KEY_RESIZE:
                self.reader_story = None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=DEFAULT_DATA)
    args = parser.parse_args()
    if not args.data.is_dir():
        parser.error(f"data directory not found: {args.data}")
    if not sys.stdin.isatty() or not sys.stdout.isatty():
        parser.error("browse.py needs an interactive terminal")
    try:
        curses.wrapper(lambda stdscr: Browser(stdscr, args.data).run())
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
