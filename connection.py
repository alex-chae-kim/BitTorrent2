"""One TCP connection to one neighbour.

Responsibility
--------------
Transport plus per-neighbour bookkeeping: perform the handshake, read framed
messages, serialise writes, and hold the flags that describe this link
(choked/interested in both directions, their bitfield, bytes received this
interval, the one outstanding request).

This module must NOT:
  * decide anything -- who to choke, what to request, when to terminate, what
    to log all live in peerProcess.py / scheduler.py;
  * write to the graded log;
  * import scheduler.py or peerProcess.py.

Concurrency model: asyncio. One reader task per connection awaits
:meth:`Connection.read_message` in a loop; every write goes through
:meth:`Connection.send`, which holds a lock so two tasks can never interleave
bytes of two messages on the same socket.
"""

# Owner: Ethan

from __future__ import annotations

import asyncio
import sys
from typing import Awaitable, Callable, Optional
import math

import messages
from config import PeerInfo
from piece_manager import BITS_PER_BYTE, Bitfield

HANDSHAKE_TIMEOUT = 30.0

# Seconds between dial attempts when an earlier peer is not listening yet.
CONNECT_RETRY_DELAY = 1.0

# Upper bound on a frame's length field when piece_size is not given.
DEFAULT_MAX_MESSAGE_LEN = 16 * 1024 * 1024

# New type handling a connection that can use async
ConnectionHandler = Callable[["Connection"], Awaitable[None]]


class Connection:
    """A handshake link to one neighbour."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, num_pieces: int, remote_id: Optional[int] = None, *, piece_size: Optional[int] = None,) -> None:
        """Sets up state between two neighbours who will be connected."""
        self.reader: asyncio.StreamReader = reader
        self.writer: asyncio.StreamWriter = writer
        self.remote_id: Optional[int] = remote_id
        self.num_pieces = num_pieces
        self.their_bitfield: Bitfield = Bitfield(num_pieces)
        self.am_choking: bool = True
        self.peer_choking: bool = True
        self.am_interested: bool = False
        self.peer_interested: bool = False
        self.bytes_received_this_interval: int = 0
        self.pending_request: Optional[int] = None
        self._send_lock: asyncio.Lock = asyncio.Lock()

        if piece_size is None:
            self.max_message_len = DEFAULT_MAX_MESSAGE_LEN
        else:
            bitfield_len = int(math.ceil(num_pieces // BITS_PER_BYTE) )
            self.max_message_len = messages.TYPE_LEN + max(messages.INDEX_LEN + piece_size, bitfield_len)

    async def perform_handshake(self, my_id: int, expected_id: Optional[int] = None) -> int:
        """Exchange handshakes and return the remote peer ID."""

        await self.send(messages.build_handshake(my_id))
        data = await asyncio.wait_for(
            self.reader.readexactly(messages.HANDSHAKE_LEN), HANDSHAKE_TIMEOUT
        )
        remote_id = messages.parse_handshake(data)
        if expected_id is not None and remote_id != expected_id:
            raise messages.ProtocolError(
                f"dialled peer {expected_id}. Handshake returns {remote_id}"
            )
        self.remote_id = remote_id
        return remote_id

    async def send_bitfield(self, bitfield: Bitfield) -> None:
        """Send our bitfield, or send nothing if we hold no pieces."""
        if bitfield.count() == 0:
            return
        await self.send(messages.build_bitfield(bitfield.to_bytes()))

    async def read_message(self) -> tuple[int, bytes]:
        """Read one framed message and return (msg_type, payload)."""
        prefix = await self.reader.readexactly(messages.LENGTH_PREFIX_LEN)
        length = int.from_bytes(prefix, "big")
        if length == 0:
            raise messages.ProtocolError("empty (length zero) message")
        if length > self.max_message_len:
            raise messages.ProtocolError(
                f"message length {length} exceeds our limit {self.max_message_len}"
            )
        body = await self.reader.readexactly(length)
        return body[0], body[messages.TYPE_LEN:]

    async def send(self, msg_bytes: bytes) -> None:
        """Write pre-framed msg_bytes and drain. """
        async with self._send_lock:
            if self.is_closed():
                print(f"send to peer {self.remote_id} dropped, connection closed", file=sys.stderr)
                return
            try:
                self.writer.write(msg_bytes)
                await self.writer.drain()
            except (ConnectionError, OSError) as err:
                print(f"send to peer {self.remote_id} failed: {err!r}", file=sys.stderr,)

    def credit_bytes(self, n: int) -> None:
        """Add n received payload bytes to this interval's counter."""
        self.bytes_received_this_interval += n

    def reset_interval_counter(self) -> int:
        """Zero bytes_received_this_interval and return its old value."""
        old = self.bytes_received_this_interval
        self.bytes_received_this_interval = 0
        return old

    def is_closed(self) -> bool:
        """Whether the writer has been closed."""
        return self.writer.is_closing()

    async def close(self) -> None:
        """Close the stream and wait for it. Safe to call twice."""
        if not self.writer.is_closing():
            self.writer.close()
        try:
            await self.writer.wait_closed()
        except (ConnectionError, OSError):
            pass  


async def connect_to(peer_info: PeerInfo, my_id: int, num_pieces: int, retries: int = 0, *, piece_size: Optional[int] = None) -> Connection:
    """Dial peer_info, handshake, and return the live connection."""
    attempt = 0
    while True:
        try:
            reader, writer = await asyncio.open_connection(peer_info.host, peer_info.port)
            break
        except OSError:
            if attempt >= retries:
                raise
            attempt += 1
            await asyncio.sleep(CONNECT_RETRY_DELAY)

    conn = Connection(reader, writer, num_pieces, peer_info.peer_id, piece_size=piece_size)
    try:
        await conn.perform_handshake(my_id, expected_id=peer_info.peer_id)
    except BaseException:
        await conn.close()
        raise
    return conn


async def accept_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, my_id: int, num_pieces: int, valid_ids: set[int], *, piece_size: Optional[int] = None) -> Connection:
    """Handshake an inbound stream pair and return the connection."""
    conn = Connection(reader, writer, num_pieces, piece_size=piece_size)
    try:
        remote_id = await conn.perform_handshake(my_id)
        if remote_id not in valid_ids:
            raise messages.ProtocolError(f"peer ID {remote_id} is not in PeerInfo.cfg")
    except BaseException:
        await conn.close()
        raise
    return conn


async def start_listener(host: str,port: int, my_id: int, num_pieces: int, valid_ids: set[int], on_connection: ConnectionHandler, *, piece_size: Optional[int] = None) -> asyncio.Server:
    """Listen on host:port and hand each handshaken peer to a callback."""

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            conn = await accept_connection(reader, writer, my_id, num_pieces, valid_ids, piece_size=piece_size)
        except (messages.ProtocolError, asyncio.IncompleteReadError, TimeoutError, OSError) as err:
            print(f"rejected inbound connection: {err!r}", file=sys.stderr)
            return
        try:
            await on_connection(conn)
        except Exception as err:
            print(
                f"on_connection failed for peer {conn.remote_id}: {err!r}",
                file=sys.stderr,
            )
            await conn.close()

    return await asyncio.start_server(handle, host, port)