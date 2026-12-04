#!/usr/bin/env python3
"""Write numbered rows through the pg-ha RW proxy and check none were lost.

Used to demonstrate failover under load (see the README demo). Each writer
connection inserts one row per autocommit statement. A row counts as
acknowledged only when the INSERT returned without error. When the run ends,
the script reads the rows back from the current primary and reports how many
acknowledged rows are missing.

Requires: pip install "psycopg[binary]"
Usage:    python3 scripts/demo-writer.py [--port 6432] [--seconds 40] [--password secret]
"""
import argparse
import asyncio
import itertools
import logging
import time

import psycopg

logging.getLogger("psycopg").setLevel(logging.ERROR)  # hide cancel notices after a failover

p = argparse.ArgumentParser()
p.add_argument("--host", default="127.0.0.1")
p.add_argument("--port", default="6432")
p.add_argument("--user", default="postgres")
p.add_argument("--password", default="secret")
p.add_argument("--seconds", type=int, default=40)
p.add_argument("--writers", type=int, default=8)
a = p.parse_args()

DSN = (
    f"host={a.host} port={a.port} user={a.user} password={a.password} "
    "dbname=postgres connect_timeout=3"
)
STATEMENT_TIMEOUT = 8  # seconds the client waits for one INSERT


async def main():
    run = time.strftime("%Y%m%dT%H%M%S")
    async with await psycopg.AsyncConnection.connect(DSN, autocommit=True) as c:
        await c.execute(
            "create table if not exists demo_writes"
            "(run text, id bigint, primary key (run, id))"
        )
    counter = itertools.count(1)
    acked, errors = set(), [0]
    started = time.time()
    stop = started + a.seconds

    async def writer():
        conn = None
        while time.time() < stop:
            try:
                if conn is None:
                    conn = await asyncio.wait_for(
                        psycopg.AsyncConnection.connect(DSN, autocommit=True), 6
                    )
                i = next(counter)
                try:
                    await asyncio.wait_for(
                        conn.execute("insert into demo_writes values (%s, %s)", (run, i)),
                        STATEMENT_TIMEOUT,
                    )
                    acked.add(i)
                except Exception:
                    errors[0] += 1
                    try:
                        conn.pgconn.finish()
                    except Exception:
                        pass
                    conn = None
            except Exception:
                conn = None
                await asyncio.sleep(0.2)

    async def progress():
        while time.time() < stop:
            await asyncio.sleep(5)
            print(
                f"t+{time.time() - started:4.0f}s  acknowledged={len(acked):6d}  errors={errors[0]}",
                flush=True,
            )

    await asyncio.gather(progress(), *[writer() for _ in range(a.writers)])

    stored = set()
    for _ in range(30):  # the proxy may still be switching to the new primary
        try:
            async with await asyncio.wait_for(
                psycopg.AsyncConnection.connect(DSN, autocommit=True), 6
            ) as c:
                cur = await c.execute("select id from demo_writes where run = %s", (run,))
                stored = {r[0] for r in await cur.fetchall()}
            break
        except Exception:
            await asyncio.sleep(2)
    print(
        f"done: acknowledged={len(acked)}  stored={len(stored)}  "
        f"acknowledged but missing={len(acked - stored)}"
    )


asyncio.run(main())
