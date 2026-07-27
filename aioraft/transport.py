"""Peer-to-peer messaging on asyncio TCP.

Frames are a 4-byte big-endian length followed by JSON. Sends are
fire-and-forget with lazy reconnection: Raft is built on an unreliable
network, so a dropped message is never an error, just a retry that the
protocol itself will cause.

This file is the 2026 descendant of the transport.py I wrote on day
one of the Rafting Trip in 2021; the framing idea survived, the
threads did not.
"""

from __future__ import annotations

import asyncio
import json
import struct
from typing import Any, Awaitable, Callable

_HEADER = struct.Struct(">I")
_MAX_FRAME = 16 * 1024 * 1024


async def read_frame(reader: asyncio.StreamReader) -> dict | None:
    try:
        header = await reader.readexactly(_HEADER.size)
        (size,) = _HEADER.unpack(header)
        if size > _MAX_FRAME:
            return None
        payload = await reader.readexactly(size)
    except (asyncio.IncompleteReadError, ConnectionError):
        return None
    return json.loads(payload)


def write_frame(writer: asyncio.StreamWriter, message: dict) -> None:
    payload = json.dumps(message).encode()
    writer.write(_HEADER.pack(len(payload)) + payload)


class PeerTransport:
    """Owns one server socket and one outbound connection per peer.

    The handler may return a reply dict, which goes back on the same
    connection the request arrived on. Peer traffic never uses this
    (nodes dial each other directly); clients depend on it, since the
    cluster has no address for a client.
    """

    def __init__(
        self,
        node_id: str,
        cluster: dict[str, tuple[str, int]],
        on_message: Callable[[dict], Awaitable[dict | None]],
    ) -> None:
        self.node_id = node_id
        self.cluster = cluster
        self.on_message = on_message
        self._writers: dict[str, asyncio.StreamWriter] = {}
        self._server: asyncio.Server | None = None
        self._handlers: set[asyncio.Task] = set()

    async def start(self) -> None:
        host, port = self.cluster[self.node_id]
        self._server = await asyncio.start_server(self._serve, host, port)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
        for t in list(self._handlers):
            t.cancel()
        if self._handlers:
            await asyncio.gather(*self._handlers, return_exceptions=True)
        if self._server is not None:
            await self._server.wait_closed()
        for w in self._writers.values():
            w.close()
        self._writers.clear()

    async def _serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._handlers.add(task)
        try:
            while True:
                wire = await read_frame(reader)
                if wire is None:
                    return
                reply = await self.on_message(wire)
                if reply is not None:
                    write_frame(writer, reply)
                    await writer.drain()
        except (asyncio.CancelledError, ConnectionError, OSError):
            pass
        finally:
            writer.close()
            if task is not None:
                self._handlers.discard(task)

    async def send(self, peer: str, wire: dict) -> None:
        writer = self._writers.get(peer)
        if writer is None or writer.is_closing():
            try:
                host, port = self.cluster[peer]
                _, writer = await asyncio.open_connection(host, port)
            except OSError:
                return  # peer down; Raft's retries will cover it
            self._writers[peer] = writer
        try:
            write_frame(writer, wire)
            await writer.drain()
        except (ConnectionError, OSError):
            writer.close()
            self._writers.pop(peer, None)
