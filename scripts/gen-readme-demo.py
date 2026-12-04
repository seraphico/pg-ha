#!/usr/bin/env python3
"""Generate docs/assets/demo.svg, the animated terminal demo shown in the README.

The SVG is plain text with CSS animations, so GitHub renders it inside an
<img> tag without any video or JavaScript.

Every command and every output line comes from scripts/demo-recording.json,
which was recorded from a real 3-node dev cluster (`make up`, PostgreSQL 18,
pg-ha 0.2.2): quorum replication enabled, scripts/demo-writer.py writing
through the RW proxy, and `kill -9` on the primary's postmaster. Only the
timing of the animation is synthetic (waits are shortened). To refresh the
demo, record the same commands again, update the JSON, and run:

    python3 scripts/gen-readme-demo.py > docs/assets/demo.svg
    python3 scripts/gen-readme-demo.py zh > docs/assets/demo.zh.svg

Commands and output are identical in both languages. Only the comment lines
("note" items, third element) are translated.
"""
import sys

import json
import os
from xml.sax.saxutils import escape

LANG = sys.argv[1] if len(sys.argv) > 1 else "en"
LABEL = (
    "pg-ha 终端演示：集群、读写分离、switchover、quorum 同步复制、kill -9 主库、自动故障转移且已确认写入不丢"
    if LANG == "zh"
    else "pg-ha terminal demo: cluster, read/write split, switchover, quorum replication, kill -9 on the primary, automatic failover with no acknowledged write lost"
)
REC = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "demo-recording.json")))
CHAR_W, LINE_H, PAD_X, TOP = 8.4, 21, 24, 62
WIDTH, HEIGHT = 800, 420

TYPE_SPEED = 0.022  # seconds per typed character
LINE_DELAY = 0.3    # pause before an output line or note appears
CMD_PAUSE = 0.5     # pause before typing a command


def delay(item):
    """Pause before a note or output line. Progress and result lines of the
    writer come slowly so a reader can follow them."""
    text = item[1] if len(item) > 1 else ""
    if text.startswith("t+"):
        return 0.9
    if text.startswith("done:"):
        return 1.5
    return LINE_DELAY


HOLD = 4.0          # seconds a finished screen stays visible


def duration(items):
    """Seconds one screen needs: typing, pauses, then HOLD."""
    t = 0.4
    for item in items:
        if item[0] == "cmd":
            for k, line in enumerate(item[1].split("\n")):
                t += (CMD_PAUSE if k == 0 else 0.15) + len(line) * TYPE_SPEED
        else:
            t += delay(item)
    return t + HOLD


# Each screen is cleared when the next one starts. Items: ["note", text]
# comment, ["cmd", text] typed command (may span lines), ["out", text] output.
SCENES, TOTAL, _at = [], 0.0, 0.0
for _sc in REC["screens"]:
    # A note has the English text at [1] and the Chinese text at [2].
    _items = [
        (i[0], i[2] if (LANG == "zh" and i[0] == "note" and len(i) > 2) else i[1])
        for i in _sc["items"]
    ]
    _d = duration(_items)
    SCENES.append((_at, _at + _d, _items))
    _at += _d
TOTAL = _at


def pct(t):
    return f"{t / TOTAL * 100:.3f}%"


def main():
    css, body = [], []
    n = 0
    for start, end, items in SCENES:
        t, row = start + 0.4, 0
        for item in items:
            kind = item[0]
            if kind == "gap":
                row += 1
                t += LINE_DELAY
                continue
            text = item[1]
            if kind == "cmd":
                # A command may span lines (trailing backslash). Each line is
                # typed in turn; only the first one gets the "$ " prompt.
                for k, line in enumerate(text.split("\n")):
                    y = TOP + row * LINE_H
                    name = f"a{n}"
                    n += 1
                    t += CMD_PAUSE if k == 0 else 0.15
                    t_end = t + len(line) * TYPE_SPEED
                    # Hidden, typed in len(line) steps, held, then hidden again.
                    css.append(
                        f"@keyframes {name}{{0%{{clip-path:inset(0 100% 0 0)}}"
                        f"{pct(t)}{{clip-path:inset(0 100% 0 0);animation-timing-function:steps({len(line) + 1},end)}}"
                        f"{pct(t_end)}{{clip-path:inset(0 0 0 0)}}"
                        f"{pct(end - 0.2)}{{clip-path:inset(0 0 0 0)}}"
                        f"{pct(end - 0.1)}{{clip-path:inset(0 100% 0 0)}}"
                        f"100%{{clip-path:inset(0 100% 0 0)}}}}"
                    )
                    prompt = "$ " if k == 0 else "  "
                    body.append(
                        f'<g class="{name}"><text x="{PAD_X}" y="{y}" class="p" xml:space="preserve">{prompt}</text>'
                        f'<text x="{PAD_X + 2 * CHAR_W:.1f}" y="{y}" class="c" xml:space="preserve">{escape(line)}</text></g>'
                    )
                    t = t_end
                    row += 1
                continue
            y = TOP + row * LINE_H
            name = f"a{n}"
            n += 1
            t += delay(item)
            css.append(
                f"@keyframes {name}{{0%{{opacity:0}}{pct(t)}{{opacity:0}}"
                f"{pct(t + 0.05)}{{opacity:1}}{pct(end - 0.2)}{{opacity:1}}"
                f"{pct(end - 0.1)}{{opacity:0}}100%{{opacity:0}}}}"
            )
            cls = "n" if kind == "note" else "o"
            body.append(
                f'<text x="{PAD_X}" y="{y}" class="{cls} {name}" xml:space="preserve">{escape(text)}</text>'
            )
            row += 1
    anim = "".join(
        f".a{i}{{animation:a{i} {TOTAL}s linear infinite;opacity:1}}" for i in range(n)
    )
    print(
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{HEIGHT}" '
        f'viewBox="0 0 {WIDTH} {HEIGHT}" role="img" '
        f'aria-label="{LABEL}">'
    )
    print("<style>")
    print(
        "text{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,'Liberation Mono','PingFang SC','Microsoft YaHei','Noto Sans CJK SC',monospace;font-size:14px;white-space:pre}"
        ".p{fill:#7ee787}.c{fill:#e6edf3}.o{fill:#adbac7}.n{fill:#768390}"
    )
    print(anim)
    print("\n".join(css))
    print("</style>")
    print(f'<rect width="{WIDTH}" height="{HEIGHT}" rx="10" fill="#22272e"/>')
    print(f'<rect width="{WIDTH}" height="34" rx="10" fill="#2d333b"/><rect y="24" width="{WIDTH}" height="10" fill="#2d333b"/>')
    print('<circle cx="20" cy="17" r="6" fill="#ff5f56"/><circle cx="40" cy="17" r="6" fill="#ffbd2e"/><circle cx="60" cy="17" r="6" fill="#27c93f"/>')
    print(f'<text x="{WIDTH // 2}" y="22" text-anchor="middle" style="fill:#768390;font-size:12px">pg-ha</text>')
    print("\n".join(body))
    print("</svg>")


if __name__ == "__main__":
    main()
