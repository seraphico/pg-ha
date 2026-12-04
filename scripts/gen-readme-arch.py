#!/usr/bin/env python3
"""Generate docs/assets/architecture.svg, the animated overview in the README.

Plain SVG with SMIL animation, so GitHub renders it inline (no JavaScript).
It shows what pg-ha is: every node runs one pg-ha process (HA engine, embedded
Raft, REST API, TCP proxy) next to PostgreSQL, the nodes talk to each other
over Raft, and a client connects to any proxy and is routed to the primary.
Then the primary stops and the cluster elects a new one.

Ports and components are the ones the dev cluster (`make up`) uses:
proxy 6432 (read/write) and 6433 (read-only), REST 8008, Raft 2380.

    python3 scripts/gen-readme-arch.py > docs/assets/architecture.svg
    python3 scripts/gen-readme-arch.py zh > docs/assets/architecture.zh.svg
"""
import sys

LANG = sys.argv[1] if len(sys.argv) > 1 else "en"


def tr(en, zh):
    """Pick the text for the requested language."""
    return zh if LANG == "zh" else en


TITLE = tr("pg-ha: PostgreSQL high availability in one binary", "pg-ha：单一二进制的 PostgreSQL 高可用")
SUBTITLE = tr(
    "no etcd / ZooKeeper / Consul (embedded Raft) &#183; no HAProxy (built-in proxy)",
    "不需要 etcd / ZooKeeper / Consul（内置 Raft） &#183; 不需要 HAProxy（内置代理）",
)
APP = tr("your application", "你的应用")
CLIENT_HINT = tr("psql -p 6432 &#8230; (any node)", "psql -p 6432 &#8230;（任意节点）")
RAFT_BAND = tr(
    "Raft consensus (mutual TLS): leader lock &#183; cluster state &#183; elections",
    "Raft 共识（双向 TLS）：leader 锁 &#183; 集群状态 &#183; 选举",
)
LOCK_NOTE = tr(
    "leader lock held by the primary &#183; if it stops, the other nodes elect a new one",
    "主库持有 leader 锁 &#183; 它停止后，其余节点选出新的主库",
)
PRIMARY = tr("primary", "主库")
STOPPED = tr("stopped", "已停止")
ELECTED = tr("primary &#183; elected", "主库 &#183; 新当选")
STREAM1 = tr("replica &#183; streaming from node1", "从库 &#183; 从 node1 流复制")
STREAM2 = tr("replica &#183; streaming from node2", "从库 &#183; 从 node2 流复制")
LABEL = tr(
    "pg-ha overview: three nodes, each running PostgreSQL and one pg-ha process with Raft, REST and a TCP proxy. "
    "A client connects to any proxy and is routed to the primary. When the primary stops, the cluster elects a new one.",
    "pg-ha 概览：三个节点，每个运行 PostgreSQL 和一个带 Raft、REST、TCP 代理的 pg-ha 进程。"
    "客户端连任意代理都会被路由到主库；主库停止后集群选出新的主库。",
)


T = 18.0  # seconds per loop
W, H = 800, 476
NODES = [("node1", 20), ("node2", 285), ("node3", 550)]
BOX_W, BOX_Y, BOX_H = 230, 128, 236
FAIL_AT, ELECT_AT = 9.0, 11.5  # primary stops, new primary elected
FLOW1 = (3.0, 6.0)  # first request, seconds
FLOW2 = (13.5, 16.5)  # request after failover


def vals(points, kind="opacity"):
    """SMIL <animate> attributes for (time, value) points over one loop."""
    pts = sorted(points)
    if pts[0][0] > 0:
        pts.insert(0, (0.0, pts[0][1]))
    if pts[-1][0] < T:
        pts.append((T, pts[-1][1]))
    kt = ";".join(f"{t / T:.4f}" for t, _ in pts)
    v = ";".join(str(x) for _, x in pts)
    return f'attributeName="{kind}" values="{v}" keyTimes="{kt}" dur="{T}s" repeatCount="indefinite"'


def fade(show, hide=None, base=0):
    """Opacity track: hidden, shown from `show`, hidden again from `hide`."""
    pts = [(0.0, base), (show, base), (show + 0.4, 1)]
    if hide is not None:
        pts += [(hide, 1), (hide + 0.4, 0)]
    pts += [(T - 0.4, pts[-1][1]), (T, base)] if hide is None else [(T, 0)]
    return f"<animate {vals(pts)}/>"


def esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;")


out = []
add = out.append
add(
    f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" role="img" '
    f'aria-label="{LABEL}">'
)
add(
    "<style>text{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,'PingFang SC','Microsoft YaHei','Noto Sans CJK SC',sans-serif;font-size:13px;fill:#e6edf3}"
    ".m{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}.d{fill:#9aa7b4}.s{font-size:11.5px}"
    ".t{font-size:15px;font-weight:600}</style>"
)
add(f'<rect width="{W}" height="{H}" rx="10" fill="#22272e"/>')
add(f'<text x="400" y="30" text-anchor="middle" class="t">{TITLE}</text>')
add(f'<text x="400" y="50" text-anchor="middle" class="d s">{SUBTITLE}</text>')

# Client
add('<rect x="320" y="66" width="160" height="34" rx="8" fill="#2d333b" stroke="#444c56"/>')
add(f'<text x="400" y="88" text-anchor="middle">{APP}</text>')
add(f'<text x="400" y="116" text-anchor="middle" class="d s m">{CLIENT_HINT}</text>')

# Nodes
cx = {}
for name, x in NODES:
    cx[name] = x + BOX_W / 2
    add(f'<rect x="{x}" y="{BOX_Y}" width="{BOX_W}" height="{BOX_H}" rx="10" fill="#1c2128" stroke="#444c56"/>')
    add(f'<text x="{x + 14}" y="{BOX_Y + 22}" class="t">{name}</text>')
    add(f'<text x="{x + 14}" y="{BOX_Y + 40}" class="d s">{tr('one container / host','一个容器 / 主机')}</text>')
    # pg-ha process
    add(f'<rect x="{x + 12}" y="{BOX_Y + 50}" width="{BOX_W - 24}" height="108" rx="8" fill="#2d333b" stroke="#539bf5" stroke-dasharray="4 3"/>')
    add(f'<text x="{x + 22}" y="{BOX_Y + 68}" class="s" style="fill:#539bf5;font-weight:600">{tr('pg-ha process','pg-ha 进程')}</text>')
    chips = [("Proxy 6432 / 6433", 0), ("HA engine", 1), ("Raft 2380", 2), ("REST 8008", 3)]
    for label, i in chips:
        col, row = i % 2, i // 2
        cxp = x + 22 + col * 100
        cyp = BOX_Y + 76 + row * 36
        wchip = 92 if label != "Proxy 6432 / 6433" else 92
        add(f'<rect x="{cxp}" y="{cyp}" width="{wchip}" height="28" rx="6" fill="#22272e" stroke="#444c56"/>')
        if label.startswith("Proxy"):
            add(f'<text x="{cxp + wchip / 2}" y="{cyp + 12}" text-anchor="middle" class="s">Proxy</text>')
            add(f'<text x="{cxp + wchip / 2}" y="{cyp + 24}" text-anchor="middle" class="s d m">6432 / 6433</text>')
        elif label.startswith("Raft") or label.startswith("REST"):
            k, p = label.split(" ")
            add(f'<text x="{cxp + wchip / 2}" y="{cyp + 12}" text-anchor="middle" class="s">{k}</text>')
            add(f'<text x="{cxp + wchip / 2}" y="{cyp + 24}" text-anchor="middle" class="s d m">:{p}</text>')
        else:
            add(f'<text x="{cxp + wchip / 2}" y="{cyp + 18}" text-anchor="middle" class="s">{label}</text>')
    # PostgreSQL
    add(f'<rect x="{x + 12}" y="{BOX_Y + 168}" width="{BOX_W - 24}" height="56" rx="8" fill="#22272e" stroke="#444c56" id="pg-{name}"/>')
    add(f'<text x="{x + 24}" y="{BOX_Y + 190}">PostgreSQL 18</text>')

# Roles (text swaps over time)
def role(name, x, label, color, show, hide=None):
    add(
        f'<text x="{x + 24}" y="{BOX_Y + 212}" class="s" style="fill:{color};font-weight:600" opacity="0">{label}'
        f"{fade(show, hide)}</text>"
    )

for name, x in NODES:
    if name == "node1":
        role(name, x, PRIMARY, "#7ee787", 0.2, FAIL_AT)
        role(name, x, STOPPED, "#ff7b72", FAIL_AT + 0.2)
    elif name == "node2":
        role(name, x, STREAM1, "#adbac7", 0.2, ELECT_AT)
        role(name, x, ELECTED, "#7ee787", ELECT_AT + 0.2)
    else:
        role(name, x, STREAM1, "#adbac7", 0.2, ELECT_AT + 1.0)
        role(name, x, STREAM2, "#adbac7", ELECT_AT + 1.2)

# node1 dims when it stops
x1 = NODES[0][1]
add(
    f'<rect x="{x1 + 2}" y="{BOX_Y + 48}" width="{BOX_W - 4}" height="{BOX_H - 50}" rx="8" fill="#22272e" opacity="0">'
    f"{fade(FAIL_AT, None)}</rect>"
)
add(
    f'<text x="{x1 + BOX_W / 2}" y="{BOX_Y + 130}" text-anchor="middle" style="font-size:20px;fill:#ff7b72;font-weight:700" opacity="0">'
    f"{tr('primary stopped','主库已停止')}{fade(FAIL_AT + 0.1, None)}</text>"
)

# Raft band
by = BOX_Y + BOX_H + 22
for name, _ in NODES:
    add(f'<line x1="{cx[name]}" y1="{BOX_Y + BOX_H}" x2="{cx[name]}" y2="{by}" stroke="#539bf5" stroke-width="2"/>')
add(f'<rect x="{cx["node1"]}" y="{by}" width="{cx["node3"] - cx["node1"]}" height="28" rx="6" fill="#1f3350" stroke="#539bf5"/>')
add(
    f'<text x="400" y="{by + 18}" text-anchor="middle" class="s">{RAFT_BAND}</text>'
)
add(
    f'<line x1="{cx["node1"]}" y1="{by + 14}" x2="{cx["node3"]}" y2="{by + 14}" stroke="#539bf5" stroke-width="0"/>'
)
add(
    f'<text x="400" y="{by + 52}" text-anchor="middle" class="d s">{LOCK_NOTE}</text>'
)

# Request dots: client -> proxy on node3 -> primary PostgreSQL
def dot(begin, end, path, color):
    return (
        f'<circle r="5" fill="{color}" opacity="0">'
        f'<animate attributeName="opacity" values="0;0;1;1;0;0" keyTimes="0;{begin / T:.4f};{(begin + .1) / T:.4f};{(end - .1) / T:.4f};{end / T:.4f};1" dur="{T}s" repeatCount="indefinite"/>'
        f'<animateMotion dur="{T}s" repeatCount="indefinite" keyPoints="0;0;1;1" keyTimes="0;{begin / T:.4f};{end / T:.4f};1" calcMode="linear" path="{path}"/>'
        "</circle>"
    )

px = cx["node3"] - 56  # x of the proxy chip on node3
lane = BOX_Y - 12  # horizontal lane above the boxes
def route(target_x):
    """client -> proxy chip on node3 -> (back up) -> lane -> primary's PostgreSQL."""
    return (
        f"M400,100 L400,{lane} L{px:.0f},{lane} L{px:.0f},{BOX_Y + 90} L{px:.0f},{lane} "
        f"L{target_x:.0f},{lane} L{target_x:.0f},{BOX_Y + 196}"
    )
p1 = route(NODES[0][1] + BOX_W - 14)
p2 = route(NODES[1][1] + BOX_W - 14)
add(dot(FLOW1[0], FLOW1[1], p1, "#f0883e"))
add(dot(FLOW2[0], FLOW2[1], p2, "#f0883e"))
add(
    f'<text x="400" y="{by + 78}" text-anchor="middle" class="s" style="fill:#f0883e;font-weight:600" opacity="0">'
    f"{tr('write goes to the primary, wherever you connect','无论连哪个节点，写入都被路由到主库')}{fade(FLOW1[0], FLOW1[1] + 0.5)}</text>"
)
add(
    f'<text x="400" y="{by + 78}" text-anchor="middle" class="s" style="fill:#f0883e;font-weight:600" opacity="0">'
    f"{tr('same address, new primary','同一个地址，新的主库')}{fade(FLOW2[0], FLOW2[1] + 0.5)}</text>"
)
add("</svg>")
print("\n".join(out))
