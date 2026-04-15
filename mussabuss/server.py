"""WebSocket relay: exactly two clients; each message is sent to the other peer."""

from __future__ import annotations

import argparse
import asyncio
import logging

import websockets
from websockets.asyncio.server import ServerConnection

logger = logging.getLogger(__name__)

MAX_PEERS = 2


async def _handler(
    ws: ServerConnection,
    clients: list[ServerConnection],
    register_lock: asyncio.Lock,
) -> None:
    async with register_lock:
        if len(clients) >= MAX_PEERS:
            await ws.close(1013, "Session full (only two peers allowed)")
            return
        clients.append(ws)
    peer_count = len(clients)
    logger.info("Peer connected (%s/%s)", peer_count, MAX_PEERS)
    if peer_count == MAX_PEERS:
        for c in clients:
            await c.send("[mussabuss] Peer connected — you can chat.")

    try:
        async for raw in ws:
            if isinstance(raw, bytes):
                text = raw.decode("utf-8", errors="replace")
            else:
                text = raw
            for o in clients:
                if o is not ws:
                    await o.send(text)
    finally:
        if ws in clients:
            clients.remove(ws)
        logger.info("Peer disconnected (%s/%s)", len(clients), MAX_PEERS)
        for c in clients:
            try:
                await c.send("[mussabuss] Peer disconnected.")
            except Exception:
                pass


async def run_server(host: str, port: int) -> None:
    clients: list[ServerConnection] = []
    register_lock = asyncio.Lock()

    async def handler(ws: ServerConnection) -> None:
        await _handler(ws, clients, register_lock)

    async with websockets.serve(handler, host, port, ping_interval=20, ping_timeout=20):
        logger.info("Mussabuss listening on ws://%s:%s", host, port)
        await asyncio.get_running_loop().create_future()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    p = argparse.ArgumentParser(description="Two-peer WebSocket chat relay.")
    p.add_argument("--host", default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    p.add_argument("--port", type=int, default=8765, help="TCP port (default: 8765)")
    args = p.parse_args()
    try:
        asyncio.run(run_server(args.host, args.port))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
