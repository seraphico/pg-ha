#!/usr/bin/env python3
"""Generate docs/assets/demo.svg, the animated terminal demo shown in the README.

The SVG is plain text with CSS animations, so GitHub renders it inside an
<img> tag without any video or JavaScript. The command output below was
recorded from a real 3-node dev cluster (`make up`, PostgreSQL 18, pg-ha 0.2.2)
during a switchover from node2 to node1. To refresh the demo, record new
output, edit SCENES, and run:

    python3 scripts/gen-readme-demo.py > docs/assets/demo.svg
"""
from xml.sax.saxutils import escape

TOTAL = 32.0  # seconds per loop
CHAR_W, LINE_H, PAD_X, TOP = 8.4, 21, 24, 62
WIDTH, HEIGHT = 800, 360

# Each scene is a "screen": it is cleared when the next one starts.
# Items: ("note", text) comment; ("cmd", text) typed command;
#        ("out", text) output line; ("gap",) blank line.
SCENES = [
    (0.0, 10.0, [
        ("note", "# 1. A 3-node cluster. node2 holds the leader lock."),
        ("cmd", "pg-ha-ctl list"),
        ("out", "+ Cluster: test-cluster"),
        ("out", "  Name       Role       State      Node ID"),
        ("out", "  node2      primary    running    8b1f24265ce0f7e4"),
        ("gap",),
        ("cmd", "curl -s localhost:8008/cluster | jq -c '.members[]'"),
        ("out", '{"name":"node3","role":"replica","upstream":"node2"}'),
        ("out", '{"name":"node2","role":"primary","upstream":null}'),
        ("out", '{"name":"node1","role":"replica","upstream":"node2"}'),
    ]),
    (10.0, 22.0, [
        ("note", "# 2. Planned switchover to node1."),
        ("cmd", "pg-ha-ctl switchover --leader node2 --candidate node1"),
        ("out", "[202] Switchover initiated, leader lock released"),
        ("gap",),
        ("note", "# A few seconds later, node1 is the primary."),
        ("cmd", "pg-ha-ctl list"),
        ("out", "+ Cluster: test-cluster"),
        ("out", "  Name       Role       State      Node ID"),
        ("out", "  node1      primary    running    5b6781024a4a26c4"),
    ]),
    (22.0, 32.0, [
        ("note", "# 3. Every leader change is recorded in the cluster history."),
        ("cmd", "curl -s localhost:8008/history | jq '.[-1]'"),
        ("out", "{"),
        ("out", '  "event_type": "switchover",'),
        ("out", '  "lsn": "0/3C07DB20",'),
        ("out", '  "new_leader": "node1",'),
        ("out", '  "old_leader": "node2",'),
        ("out", '  "reason": "switchover requested from node2 to node1",'),
        ("out", '  "timeline": 12,'),
        ("out", '  "timestamp": "2026-12-04T15:44:21Z"'),
        ("out", "}"),
    ]),
]

TYPE_SPEED = 0.045  # seconds per typed character
LINE_DELAY = 0.35   # pause before an output line or note appears
CMD_PAUSE = 0.5     # pause before typing a command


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
            y = TOP + row * LINE_H
            name = f"a{n}"
            n += 1
            if kind == "cmd":
                t += CMD_PAUSE
                t_end = t + len(text) * TYPE_SPEED
                w = (len(text) + 2) * CHAR_W
                # Hidden, typed in len(text) steps, held, then hidden again.
                css.append(
                    f"@keyframes {name}{{0%{{clip-path:inset(0 100% 0 0)}}"
                    f"{pct(t)}{{clip-path:inset(0 100% 0 0);animation-timing-function:steps({len(text) + 1},end)}}"
                    f"{pct(t_end)}{{clip-path:inset(0 0 0 0)}}"
                    f"{pct(end - 0.2)}{{clip-path:inset(0 0 0 0)}}"
                    f"{pct(end - 0.1)}{{clip-path:inset(0 100% 0 0)}}"
                    f"100%{{clip-path:inset(0 100% 0 0)}}}}"
                )
                body.append(
                    f'<g class="{name}"><text x="{PAD_X}" y="{y}" class="p">$ </text>'
                    f'<text x="{PAD_X + 2 * CHAR_W:.1f}" y="{y}" class="c">{escape(text)}</text></g>'
                )
                t = t_end
                del w
            else:
                t += LINE_DELAY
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
        f'aria-label="pg-ha-ctl demo: list the cluster, switch over from node2 to node1, read the history">'
    )
    print("<style>")
    print(
        "text{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,'Liberation Mono',monospace;font-size:14px;white-space:pre}"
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
