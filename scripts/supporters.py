#!/usr/bin/env python3
"""Writes the names of the people who support the PhantomPtr projects into README.md.

    scripts/supporters.py            take the list from PS5Upload's main branch (the only source)
    scripts/supporters.py FILE       take it from a local copy of supporters.json
    scripts/supporters.py --check    change nothing; exit 1 when README.md is not up to date

Names only, as they were given, in the order of the list: no amounts, no ranks. Who wants to be changed or left out
is changed at the source.
"""

import json
import pathlib
import re
import sys
import urllib.request

SOURCE = "https://raw.githubusercontent.com/phantomptr/ps5upload/main/client/src/data/supporters.json"
README = pathlib.Path(__file__).resolve().parents[1] / "README.md"
START, END = "<!-- supporters: scripts/supporters.py -->", "<!-- /supporters -->"


def plain(name: str) -> str:
    """The name as text: nothing in it is taken for Markdown, HTML or a mention."""
    name = " ".join(name.split())
    name = re.sub(r"([\\`*_{}\[\]<>()#+!|~&])", r"\\\1", name)
    return re.sub(r"@(?=\w)", "@\u200b", name).replace("://", ":\u200b//").replace(" ", "\u00a0")


def block(data: dict) -> str:
    names = data["names"]
    if not names or not all(isinstance(n, str) and n.strip() for n in names):
        raise SystemExit("the list is empty or holds something that is not a name")
    text = " · ".join(plain(n) for n in names)
    n = int(data.get("anonymous", 0))
    if n:
        text += f"\n\n…and {n} gift{'' if n == 1 else 's'} without a name."
    return f"{START}\n{text}\n{END}"


def main() -> int:
    args = [a for a in sys.argv[1:] if a != "--check"]
    if args:
        raw = pathlib.Path(args[0]).read_text(encoding="utf-8")
    else:
        with urllib.request.urlopen(SOURCE, timeout=20) as r:
            raw = r.read(1 << 20).decode("utf-8")
    old = README.read_text(encoding="utf-8")
    if old.count(START) != 1 or old.count(END) != 1:
        raise SystemExit("README.md has no place for the names")
    a, b = old.index(START), old.index(END) + len(END)
    new = old[:a] + block(json.loads(raw)) + old[b:]
    if new == old:
        print("up to date")
        return 0
    if "--check" in sys.argv:
        print("README.md: the supporters are not up to date, run scripts/supporters.py")
        return 1
    README.write_text(new, encoding="utf-8")
    print("README.md updated")
    return 0


if __name__ == "__main__":
    sys.exit(main())
