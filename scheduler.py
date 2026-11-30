"""Select preferred and optimistic neighbours for one peer.

Ranks interested neighbours by bytes received, or randomly when this peer has
the complete file. Timer callbacks apply the decisions through peerProcess.py.
"""

# Owner: Blake

from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass
from typing import Awaitable, Callable, Optional

@dataclass(frozen=True)
class NeighborSnapshot:
    """Information for one neighbor at the top of an interval."""

    peer_id: int
    peer_interested: bool
    am_choking: bool
    bytes_received_this_interval: int


def select_preferred(
    neighbors: list[NeighborSnapshot],
    k: int,
    have_complete: bool,
    rng: random.Random,
    optimistic_id: Optional[int] = None,
) -> tuple[list[int], list[int], list[int]]:
    """
    Choose the ``k`` preferred neighbours for the next interval.
    If peer does not have full file, chooses preferred neighbors
    based on previous interval download rate, else chooses randomly.
    """

    candidates = [neighbor for neighbor in neighbors if neighbor.peer_interested]

    if k > 0 and candidates:
        rng.shuffle(candidates)
        if not have_complete:
            candidates.sort(
                key=lambda neighbor: neighbor.bytes_received_this_interval,
                reverse=True,
            )
        preferred = candidates[:k]
    else:
        preferred = []

    preferred_ids = [neighbor.peer_id for neighbor in preferred]
    preferred_set = set(preferred_ids)

    to_unchoke_ids = [
        neighbor.peer_id
        for neighbor in preferred
        if neighbor.am_choking
    ]

    to_choke_ids = [
        neighbor.peer_id
        for neighbor in neighbors
        if not neighbor.am_choking
        and neighbor.peer_id not in preferred_set
        and neighbor.peer_id != optimistic_id
    ]

    return preferred_ids, to_unchoke_ids, to_choke_ids


def select_optimistic(
    neighbors: list[NeighborSnapshot],
    rng: random.Random,
) -> Optional[int]:
    """Choose one neighbor at random to unchoke."""

    candidates = [
        neighbor
        for neighbor in neighbors
        if neighbor.am_choking and neighbor.peer_interested
    ]
    if not candidates:
        return None

    return rng.choice(candidates).peer_id


async def run_preferred_timer(
    interval: int,
    get_neighbors: Callable[[], list[NeighborSnapshot]],
    get_optimistic_id: Callable[[], Optional[int]],
    apply: Callable[[list[int], list[int], list[int]], Awaitable[None]],
    reset_counters: Callable[[], None],
    k: int,
    have_complete: Callable[[], bool],
    rng: random.Random,
) -> None:
    """
    Periodically choose and apply preferred neighbours.
    Resets interval byte counters after each selection.
    """
    while True:
        preferred_ids, to_unchoke_ids, to_choke_ids = select_preferred(
            get_neighbors(),
            k,
            have_complete(),
            rng,
            get_optimistic_id(),
        )
        await apply(preferred_ids, to_unchoke_ids, to_choke_ids)
        reset_counters()
        await asyncio.sleep(interval)


async def run_optimistic_timer(
    interval: int,
    get_neighbors: Callable[[], list[NeighborSnapshot]],
    apply: Callable[[Optional[int]], Awaitable[None]],
    rng: random.Random,
) -> None:
    """Periodically choose and apply an optimistic neighbour."""
    while True:
        peer_id = select_optimistic(get_neighbors(), rng)
        await apply(peer_id)
        await asyncio.sleep(interval)
