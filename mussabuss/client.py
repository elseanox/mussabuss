"""CLI WebSocket client: stdin → server, server → stdout."""

from __future__ import annotations

import argparse
import asyncio
import sys

import websockets


async def _send_stdin(ws: websockets.ClientConnection) -> None:
    loop = asyncio.get_running_loop()
    while True:
        line = await loop.run_in_executor(None, sys.stdin.readline)
        if not line:
            await ws.close()
            return
        await ws.send(line.rstrip("\r\n"))


async def _recv_stdout(ws: websockets.ClientConnection) -> None:
    async for raw in ws:
        if isinstance(raw, bytes):
            text = raw.decode("utf-8", errors="replace")
        else:
            text = raw
        print(text, flush=True)


async def run_client(uri: str) -> None:
    async with websockets.connect(uri, ping_interval=20, ping_timeout=20) as ws:
        await asyncio.gather(_send_stdin(ws), _recv_stdout(ws))


def main() -> None:
    p = argparse.ArgumentParser(description="Mussabuss chat client (stdin/stdout).")
    p.add_argument(
        "uri",
        nargs="?",
        default="ws://127.0.0.1:8765",
        help="Server URI (default: ws://127.0.0.1:8765)",
    )
    args = p.parse_args()
    try:
        asyncio.run(run_client(args.uri))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
