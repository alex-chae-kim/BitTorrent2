"""
Run one peer and coordinate its connections, handlers, and lifecycle.

Owns shared peer state and protocol decisions; supporting modules provide
configuration, messaging, storage, logging, transport, and scheduling.
"""

# Owner: Shared

from __future__ import annotations

import asyncio
import os
import random
import sys
from typing import Optional

import messages
from config import (
    ConfigError,
    load_common,
    load_peer_info,
    peers_before,
)
from connection import Connection, connect_to, start_listener
from logger import PeerLogger, debug
from piece_manager import Bitfield, PieceManager
from scheduler import (
    NeighborSnapshot,
    run_optimistic_timer,
    run_preferred_timer,
)

LISTEN_HOST = "0.0.0.0"
SHUTDOWN_GRACE = 2.0
# Extra dial attempts (1 s apart) per earlier peer, so a peer that is started
# a moment before its predecessor is listening still connects.
DIAL_RETRIES = 30

# Errors that mean the neighbour's socket is gone. IncompleteReadError (EOF
# mid-message) is an EOFError; TimeoutError is an OSError.
CONNECTION_LOST_ERRORS = (EOFError, ConnectionError, OSError)


class PeerProcess:
    """This local peer's state, handlers and lifecycle."""

    def __init__(self, peer_id: int, working_dir: str = ".") -> None:
        """
        Loads ``Common.cfg`` and ``PeerInfo.cfg`` as well as the local
        peer. Sets up PieceManager and PeerLogger. Defines all expected
        shared state fields.
        """

        self.peer_id = peer_id
        self.working_dir = working_dir
        self.common = load_common(os.path.join(working_dir, "Common.cfg"))
        self.peers = load_peer_info(os.path.join(working_dir, "PeerInfo.cfg"))

        # The actual peer running this program
        local_peer = next(
            (peer for peer in self.peers if peer.peer_id == peer_id),
            None,
        )
        if local_peer is None:
            raise ConfigError(f"Peer ID {peer_id} not found in peer list")
        self.local_peer = local_peer

        self.piece_manager = PieceManager(
            self.common,
            self.peer_id,
            self.working_dir,
            self.local_peer.has_file,
        )
        self.peer_logger = PeerLogger(self.peer_id, self.working_dir)
        self.connections: dict[int, Connection] = {}
        self.requested: set[int] = set()
        self.preferred: set[int] = set()
        self.optimistic: Optional[int] = None
        self._awaiting_first_message: set[int] = set()
        self.rng = random.Random()
        self._task_group: Optional[asyncio.TaskGroup] = None
        self._server: Optional[asyncio.Server] = None
        self._run_task: Optional[asyncio.Task[None]] = None
        self._shutdown_started = False

    # --- lifecycle ---------------------------------------------------------

    async def run(self) -> None:
        """
        Starts listening and dials earlier peer. Sets up the 
        preffered and optimistic peer (un)choking tasks.
        Runs until termination.
        """

        # This is the overall run() task. Doesn't change.
        self._run_task = asyncio.current_task()

        try:
            # This TaskGroup() is a parent for our (un)choking tasks
            async with asyncio.TaskGroup() as task_group:
                self._task_group = task_group
                await self._serve()
                await self._dial_earlier_peers()

                task_group.create_task(
                    run_preferred_timer(
                        interval=self.common.unchoking_interval,
                        get_neighbors=self.neighbor_snapshots,
                        get_optimistic_id=lambda: self.optimistic,
                        apply=self.apply_preferred,
                        reset_counters=self.reset_interval_counters,
                        k=self.common.num_preferred,
                        have_complete=self.piece_manager.is_complete,
                        rng=self.rng,
                    ),
                    name="preferred-neighbor-timer",
                )
                task_group.create_task(
                    run_optimistic_timer(
                        interval=self.common.optimistic_interval,
                        get_neighbors=self.neighbor_snapshots,
                        apply=self.apply_optimistic,
                        rng=self.rng,
                    ),
                    name="optimistic-neighbor-timer",
                )

                # Catches a config with only one peer that contains the file.
                self._check_termination()
                await asyncio.Future()
        except asyncio.CancelledError:
            if not self._shutdown_started:
                raise
        finally:
            self._task_group = None
            self._run_task = None

    async def _serve(self) -> None:
        """Start the listening socket, registering each inbound neighbour."""

        async def on_connection(conn: Connection) -> None:
            await self.register(conn, inbound=True)

        valid_ids = {
            peer.peer_id for peer in self.peers if peer.peer_id != self.peer_id
        }
        self._server = await start_listener(
            LISTEN_HOST,
            self.local_peer.port,
            self.peer_id,
            self.common.num_pieces,
            valid_ids,
            on_connection,
            piece_size=self.common.piece_size,
        )

    async def _dial_earlier_peers(self) -> None:
        """Dial every peer listed before us, in file order.

        Logs ``makes a connection to`` per success, registers the
        connection, and sends our bitfield.
        """
        for peer in peers_before(self.peers, self.peer_id):
            try:
                conn = await connect_to(
                    peer,
                    self.peer_id,
                    self.common.num_pieces,
                    retries=DIAL_RETRIES,
                    piece_size=self.common.piece_size,
                )
            except (messages.ProtocolError, *CONNECTION_LOST_ERRORS) as err:
                debug(f"could not connect to peer {peer.peer_id}: {err!r}")
                continue
            await self.register(conn, inbound=False)

    async def register(self, conn: Connection, inbound: bool) -> None:
        """Add *conn* to ``connections``, log it, send our bitfield, read it.

        *inbound* picks the log line: ``is connected from`` for a peer that
        dialled us, ``makes a connection to`` for one we dialled. A second
        connection claiming an ID we already hold is closed and dropped.
        Starts the reader task for *conn* in the task group.
        """
        peer_id = conn.remote_id
        assert peer_id is not None, "register() needs a handshaken connection"

        if self._shutdown_started or self._task_group is None:
            await conn.close()
            return
        if peer_id in self.connections:
            debug(f"dropping duplicate connection from peer {peer_id}")
            await conn.close()
            return

        # No await between adding the connection and writing the bitfield:
        # any piece we finish later is announced by a ``have`` that is queued
        # behind the bitfield, so the bitfield is always the first message.
        self.connections[peer_id] = conn
        self._awaiting_first_message.add(peer_id)
        if inbound:
            self.peer_logger.log_connected_from(peer_id)
        else:
            self.peer_logger.log_connect_to(peer_id)
        await conn.send_bitfield(self.piece_manager.bitfield)

        self._task_group.create_task(
            self._reader_task(conn), name=f"reader-{peer_id}"
        )

    async def _reader_task(self, conn: Connection) -> None:
        """Read messages from *conn* forever and dispatch each one.

        Exits on EOF, a closed socket, or cancellation. A
        :class:`messages.ProtocolError` from one neighbour closes that
        connection only; it must not take down the peer.

        The connection stays in ``connections`` after it closes, so its
        final bitfield still counts towards termination.
        """
        released: Optional[int] = None
        try:
            while True:
                msg_type, payload = await conn.read_message()
                await self.dispatch(conn, msg_type, payload)
        except messages.ProtocolError as err:
            debug(f"protocol error from peer {conn.remote_id}: {err}")
        except CONNECTION_LOST_ERRORS as err:
            if not self._shutdown_started:
                debug(f"lost connection to peer {conn.remote_id}: {err!r}")
        finally:
            conn.peer_interested = False
            released = self._release_request(conn)
            await conn.close()

        # Only reached on a normal exit, never on cancellation.
        if released is not None and not self._shutdown_started:
            await self._request_from_idle_neighbors()

    async def dispatch(self, conn: Connection, msg_type: int, payload: bytes) -> None:
        """Decode *payload* and route it to the matching ``handle_*`` method.

        Raises
        ------
        messages.ProtocolError
            Unknown type, or a payload the type cannot carry.
        """
        value = messages.parse_payload(msg_type, payload)
        try:
            if msg_type == messages.CHOKE:
                await self.handle_choke(conn)
            elif msg_type == messages.UNCHOKE:
                await self.handle_unchoke(conn)
            elif msg_type == messages.INTERESTED:
                await self.handle_interested(conn)
            elif msg_type == messages.NOT_INTERESTED:
                await self.handle_not_interested(conn)
            elif msg_type == messages.HAVE:
                assert isinstance(value, int)
                await self.handle_have(conn, self._check_index(value))
            elif msg_type == messages.BITFIELD:
                assert isinstance(value, bytes)
                await self.handle_bitfield(conn, value)
            elif msg_type == messages.REQUEST:
                assert isinstance(value, int)
                await self.handle_request(conn, self._check_index(value))
            elif msg_type == messages.PIECE:
                assert isinstance(value, tuple)
                index, data = value
                await self.handle_piece(conn, self._check_index(index), data)
            else:
                raise messages.ProtocolError(f"unknown message type {msg_type}")
        finally:
            self._awaiting_first_message.discard(conn.remote_id)

    # --- message handlers --------------------------------------------------

    async def handle_bitfield(self, conn: Connection, bitfield_bytes: bytes) -> None:
        """Record their bitfield and reply ``interested``/``not interested``.

        Legal only as the first message after the handshake; a bitfield
        arriving later is a protocol error. A neighbour with no pieces sends
        none at all, which is why ``their_bitfield`` starts all-zero.
        """
        if conn.remote_id not in self._awaiting_first_message:
            raise messages.ProtocolError(
                "bitfield is only legal as the first message"
            )
        try:
            conn.their_bitfield = Bitfield.from_bytes(
                bitfield_bytes, self.common.num_pieces
            )
        except ValueError as err:
            raise messages.ProtocolError(str(err)) from err

        # Always reply, even when our interest flag does not change.
        interested = bool(
            self.piece_manager.interesting_pieces(conn.their_bitfield)
        )
        await self._send_interest(conn, interested)
        self._check_termination()

    async def handle_have(self, conn: Connection, index: int) -> None:
        """Set *index* in their bitfield, log it, re-evaluate interest.

        Logs ``received the 'have' message``. If *index* is a piece we lack
        and we were not interested, send ``interested``. A ``have`` that
        completes their bitfield may make us terminable -- check.
        """
        conn.their_bitfield.set(index)
        self.peer_logger.log_have(conn.remote_id, index)
        await self.update_interest(conn)
        # They may now have something to give us on an unchoked, idle link.
        await self.request_next(conn)
        self._check_termination()

    async def handle_interested(self, conn: Connection) -> None:
        """Set ``peer_interested`` and log ``received the 'interested'``."""
        conn.peer_interested = True
        self.peer_logger.log_interested(conn.remote_id)

    async def handle_not_interested(self, conn: Connection) -> None:
        """Clear ``peer_interested`` and log the ``not interested`` line.

        The neighbour stays eligible for nothing until it is interested
        again; the next timer tick will choke it if it was unchoked.
        """
        conn.peer_interested = False
        self.peer_logger.log_not_interested(conn.remote_id)

    async def handle_choke(self, conn: Connection) -> None:
        """Mark us choked and release any outstanding request.

        Logs ``is choked by``. A ``pending_request`` that will now never
        arrive is removed from ``requested``, so the piece returns to the
        requestable pool for other neighbours.
        """
        conn.peer_choking = True
        self.peer_logger.log_choked_by(conn.remote_id)
        if self._release_request(conn) is not None:
            # Another unchoked neighbour may be idle only because this piece
            # was taken; without a nudge it could wait forever for a ``have``.
            await self._request_from_idle_neighbors()

    async def handle_unchoke(self, conn: Connection) -> None:
        """Mark us unchoked, log it, and send one request.

        Logs ``is unchoked by``, then :meth:`request_next`. If there is
        nothing interesting to ask this neighbour for, send nothing and wait
        for a ``have``.
        """
        conn.peer_choking = False
        self.peer_logger.log_unchoked_by(conn.remote_id)
        await self.request_next(conn)

    async def handle_request(self, conn: Connection, index: int) -> None:
        """Serve piece *index* unless we are choking them.

        A request from a choked neighbour is ignored (it raced with our
        ``choke``), as is a request for a piece we do not have. There is no
        ``cancel`` message and no pipelining: one piece, one reply.
        """
        if conn.am_choking or not self.piece_manager.has_piece(index):
            return
        data = self.piece_manager.read_piece(index)
        await conn.send(messages.build_piece(index, data))

    async def handle_piece(self, conn: Connection, index: int, data: bytes) -> None:
        """Store the piece, broadcast ``have``, re-evaluate, request again.

        In order:

        1. credit ``len(data)`` to their interval byte counter (the
           download-rate ranking key);
        2. write the piece and discard *index* from ``requested`` and from
           ``pending_request``;
        3. log ``has downloaded the piece`` with the new count;
        4. if now complete, log ``has downloaded the complete file``;
        5. send ``have`` to **all** neighbours, not just this one;
        6. re-evaluate interest with **every** neighbour, since this piece may
           have been the last one that made some of them interesting;
        7. send the next request to this neighbour if still unchoked;
        8. :meth:`all_peers_have_complete_file`.

        A duplicate or unrequested piece is dropped after step 1.
        """
        conn.credit_bytes(len(data))

        expected = self.piece_manager.piece_length(index)
        if len(data) != expected:
            raise messages.ProtocolError(
                f"piece {index} is {len(data)} bytes, expected {expected}"
            )
        if conn.pending_request != index or self.piece_manager.has_piece(index):
            debug(f"dropping unrequested piece {index} from peer {conn.remote_id}")
            return

        self.piece_manager.write_piece(index, data)
        self.requested.discard(index)
        conn.pending_request = None

        self.peer_logger.log_downloaded(
            conn.remote_id, index, self.piece_manager.count()
        )
        if self.piece_manager.is_complete():
            self.peer_logger.log_complete()

        await self.broadcast_have(index)
        for neighbor in list(self.connections.values()):
            await self.update_interest(neighbor)
        await self.request_next(conn)
        self._check_termination()

    # --- protocol helpers --------------------------------------------------

    async def update_interest(self, conn: Connection) -> None:
        """Send ``interested``/``not interested`` to *conn* on a change.

        Interest is "they have at least one piece we lack" -- computed from
        the full bitfield, ignoring ``requested``, so a neighbour we have
        nothing to ask for *right now* still counts as interesting. Sends
        only when the flag flips, to avoid a storm of redundant messages.
        """
        if conn.is_closed():
            return
        interested = bool(
            self.piece_manager.interesting_pieces(conn.their_bitfield)
        )
        if interested != conn.am_interested:
            await self._send_interest(conn, interested)

    def pick_piece_to_request(self, conn: Connection) -> Optional[int]:
        """Pick a random piece to ask *conn* for, or ``None``.

        Candidates: pieces *conn* has, we lack, and that are not in
        ``requested``. Chosen uniformly at random with ``self.rng`` -- no
        rarest-first.
        """
        candidates = [
            index
            for index in self.piece_manager.interesting_pieces(conn.their_bitfield)
            if index not in self.requested
        ]
        if not candidates:
            return None
        return self.rng.choice(candidates)

    async def request_next(self, conn: Connection) -> None:
        """Send one ``request`` to *conn* if it is appropriate.

        No-op when they are choking us, when ``pending_request`` is already
        set (one outstanding request per neighbour), or when
        :meth:`pick_piece_to_request` finds nothing. On success, records the
        index in both ``requested`` and ``conn.pending_request``.
        """
        if (
            conn.peer_choking
            or conn.pending_request is not None
            or conn.is_closed()
        ):
            return
        index = self.pick_piece_to_request(conn)
        if index is None:
            return
        # Claim the piece before the await so no other task picks it too.
        self.requested.add(index)
        conn.pending_request = index
        await conn.send(messages.build_request(index))

    async def broadcast_have(self, index: int) -> None:
        """Send ``have`` for *index* to every connected neighbour."""
        msg = messages.build_have(index)
        for conn in list(self.connections.values()):
            if not conn.is_closed():
                await conn.send(msg)

    async def _send_interest(self, conn: Connection, interested: bool) -> None:
        """Set ``am_interested`` and send the matching message to *conn*."""
        conn.am_interested = interested
        if interested:
            await conn.send(messages.build_interested())
        else:
            await conn.send(messages.build_not_interested())

    def _release_request(self, conn: Connection) -> Optional[int]:
        """Return *conn*'s outstanding request to the pool; give its index."""
        index = conn.pending_request
        if index is not None:
            self.requested.discard(index)
            conn.pending_request = None
        return index

    async def _request_from_idle_neighbors(self) -> None:
        """Give every unchoked neighbour with no request out a chance to ask."""
        for conn in list(self.connections.values()):
            await self.request_next(conn)

    def _check_index(self, index: int) -> int:
        """Return *index*, or raise ProtocolError if no such piece exists."""
        if not 0 <= index < self.common.num_pieces:
            raise messages.ProtocolError(
                f"piece index {index} outside range({self.common.num_pieces})"
            )
        return index

    # --- scheduler callbacks -----------------------------------------------

    def neighbor_snapshots(self) -> list[NeighborSnapshot]:
        """Snapshot every connection for the selection functions."""
        return [
            NeighborSnapshot(
                peer_id=peer_id,
                peer_interested=connection.peer_interested,
                am_choking=connection.am_choking,
                bytes_received_this_interval=(
                    connection.bytes_received_this_interval
                ),
            )
            for peer_id, connection in self.connections.items()
        ]

    def reset_interval_counters(self) -> None:
        """Zero every neighbour's ``bytes_received_this_interval``."""
        for connection in self.connections.values():
            connection.reset_interval_counter()

    async def apply_preferred(
        self,
        preferred_ids: list[int],
        to_unchoke_ids: list[int],
        to_choke_ids: list[int],
    ) -> None:
        """Apply preferred-neighbour changes and log when the set changes."""
        preferred_set = set(preferred_ids)
        if preferred_set != self.preferred:
            self.peer_logger.log_preferred(preferred_ids)

        for peer_id in to_unchoke_ids:
            connection = self.connections[peer_id]
            if connection.am_choking:
                await connection.send(messages.build_unchoke())
                connection.am_choking = False

        for peer_id in to_choke_ids:
            connection = self.connections[peer_id]
            if not connection.am_choking:
                await connection.send(messages.build_choke())
                connection.am_choking = True

        self.preferred = preferred_set

    async def apply_optimistic(self, peer_id: Optional[int]) -> None:
        """Apply and log a selected optimistic neighbour, if any."""
        if peer_id is None:
            return

        connection = self.connections[peer_id]
        self.peer_logger.log_optimistic(peer_id)
        if connection.am_choking:
            await connection.send(messages.build_unchoke())
            connection.am_choking = False
        self.optimistic = peer_id

    # --- termination -------------------------------------------------------

    def all_peers_have_complete_file(self) -> bool:
        """Return whether this peer and all configured neighbours are complete."""
        if not self.piece_manager.is_complete():
            return False

        for peer in self.peers:
            if peer.peer_id == self.peer_id:
                continue
            connection = self.connections.get(peer.peer_id)
            if (
                connection is None
                or not connection.their_bitfield.is_complete()
            ):
                return False

        return True

    def _check_termination(self) -> None:
        """Schedule :meth:`shutdown` once everyone has the complete file.

        Runs shutdown as its own task, so the reader that noticed is not
        blocked for the grace period and keeps serving requests.
        """
        if self._shutdown_started or self._task_group is None:
            return
        if self.all_peers_have_complete_file():
            self._task_group.create_task(self.shutdown(), name="shutdown")

    async def shutdown(self) -> None:
        """Close peer resources and stop the run task."""
        if self._shutdown_started:
            return
        self._shutdown_started = True

        await asyncio.sleep(SHUTDOWN_GRACE)

        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

        for connection in self.connections.values():
            await connection.close()
        self.connections.clear()

        self.piece_manager.close()
        self.peer_logger.close()

        if self._run_task is not None and not self._run_task.done():
            self._run_task.cancel()


def main(argv: list[str]) -> int:
    """
    Parse ``argv``, built the PeerProcess instance and run it.
    """
    program = argv[0] if argv else "peerProcess.py"
    if len(argv) != 2:
        print("Error: expected exactly one peer ID argument.")
        print(f"Expected usage: {program} <peerID>")
        return 2

    try:
        peer_id = int(argv[1])
    except ValueError:
        print("Error: peer ID must be an integer.")
        print(f"Expected usage: {program} <peerID>")
        return 2

    try:
        peer = PeerProcess(peer_id)
    except ConfigError as error:
        print(error)
        return 1

    asyncio.run(peer.run())
    return 0


if __name__ == "__main__":
    import sys

    raise SystemExit(main(sys.argv))
