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
)
from connection import Connection
from logger import PeerLogger
from piece_manager import PieceManager
from scheduler import (
    NeighborSnapshot,
    run_optimistic_timer,
    run_preferred_timer,
)

LISTEN_HOST = "0.0.0.0"
SHUTDOWN_GRACE = 2.0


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

                await asyncio.Future()
        except asyncio.CancelledError:
            if not self._shutdown_started:
                raise
        finally:
            self._task_group = None
            self._run_task = None

    async def _serve(self) -> None:
        """Run the listening socket, registering each inbound neighbour."""
        raise NotImplementedError

    async def _dial_earlier_peers(self) -> None:
        """Dial every peer listed before us, in file order.

        Logs ``makes a connection to`` per success, registers the
        connection, and sends our bitfield.
        """
        raise NotImplementedError

    async def register(self, conn: Connection, inbound: bool) -> None:
        """Add *conn* to ``connections``, log it, send our bitfield, read it.

        *inbound* picks the log line: ``is connected from`` for a peer that
        dialled us, ``makes a connection to`` for one we dialled. A second
        connection claiming an ID we already hold is closed and dropped.
        Starts the reader task for *conn* in the task group.
        """
        raise NotImplementedError

    async def _reader_task(self, conn: Connection) -> None:
        """Read messages from *conn* forever and dispatch each one.

        Exits on EOF, a closed socket, or cancellation. A
        :class:`messages.ProtocolError` from one neighbour closes that
        connection only; it must not take down the peer.
        """
        raise NotImplementedError

    async def dispatch(self, conn: Connection, msg_type: int, payload: bytes) -> None:
        """Decode *payload* and route it to the matching ``handle_*`` method.

        Raises
        ------
        messages.ProtocolError
            Unknown type, or a payload the type cannot carry.
        """
        raise NotImplementedError

    # --- message handlers --------------------------------------------------

    async def handle_bitfield(self, conn: Connection, bitfield_bytes: bytes) -> None:
        """Record their bitfield and reply ``interested``/``not interested``.

        Legal only as the first message after the handshake; a bitfield
        arriving later is a protocol error. A neighbour with no pieces sends
        none at all, which is why ``their_bitfield`` starts all-zero.
        """
        raise NotImplementedError

    async def handle_have(self, conn: Connection, index: int) -> None:
        """Set *index* in their bitfield, log it, re-evaluate interest.

        Logs ``received the 'have' message``. If *index* is a piece we lack
        and we were not interested, send ``interested``. A ``have`` that
        completes their bitfield may make us terminable -- check.
        """
        raise NotImplementedError

    async def handle_interested(self, conn: Connection) -> None:
        """Set ``peer_interested`` and log ``received the 'interested'``."""
        raise NotImplementedError

    async def handle_not_interested(self, conn: Connection) -> None:
        """Clear ``peer_interested`` and log the ``not interested`` line.

        The neighbour stays eligible for nothing until it is interested
        again; the next timer tick will choke it if it was unchoked.
        """
        raise NotImplementedError

    async def handle_choke(self, conn: Connection) -> None:
        """Mark us choked and release any outstanding request.

        Logs ``is choked by``. A ``pending_request`` that will now never
        arrive is removed from ``requested``, so the piece returns to the
        requestable pool for other neighbours.
        """
        raise NotImplementedError

    async def handle_unchoke(self, conn: Connection) -> None:
        """Mark us unchoked, log it, and send one request.

        Logs ``is unchoked by``, then :meth:`request_next`. If there is
        nothing interesting to ask this neighbour for, send nothing and wait
        for a ``have``.
        """
        raise NotImplementedError

    async def handle_request(self, conn: Connection, index: int) -> None:
        """Serve piece *index* unless we are choking them.

        A request from a choked neighbour is ignored (it raced with our
        ``choke``), as is a request for a piece we do not have. There is no
        ``cancel`` message and no pipelining: one piece, one reply.
        """
        raise NotImplementedError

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
        raise NotImplementedError

    # --- protocol helpers --------------------------------------------------

    async def update_interest(self, conn: Connection) -> None:
        """Send ``interested``/``not interested`` to *conn* on a change.

        Interest is "they have at least one piece we lack" -- computed from
        the full bitfield, ignoring ``requested``, so a neighbour we have
        nothing to ask for *right now* still counts as interesting. Sends
        only when the flag flips, to avoid a storm of redundant messages.
        """
        raise NotImplementedError

    def pick_piece_to_request(self, conn: Connection) -> Optional[int]:
        """Pick a random piece to ask *conn* for, or ``None``.

        Candidates: pieces *conn* has, we lack, and that are not in
        ``requested``. Chosen uniformly at random with ``self.rng`` -- no
        rarest-first.
        """
        raise NotImplementedError

    async def request_next(self, conn: Connection) -> None:
        """Send one ``request`` to *conn* if it is appropriate.

        No-op when they are choking us, when ``pending_request`` is already
        set (one outstanding request per neighbour), or when
        :meth:`pick_piece_to_request` finds nothing. On success, records the
        index in both ``requested`` and ``conn.pending_request``.
        """
        raise NotImplementedError

    async def broadcast_have(self, index: int) -> None:
        """Send ``have`` for *index* to every connected neighbour."""
        raise NotImplementedError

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
