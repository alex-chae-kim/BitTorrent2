#!/usr/bin/env python3
"""Generate the configured test file for every seed peer.

Run from the working directory containing ``Common.cfg``, ``PeerInfo.cfg``
and the rest of the .py files needed for file sharing.
"""

# Owner: Unclaimed

from __future__ import annotations

import random
import sys
from pathlib import Path

# The script runs from scripts/, while the shared config module is in the root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config import ConfigError, load_common, load_peer_info

#: Fixed RNG seed so every run produces identical contents.
RNG_SEED = 0xB17B0117

#: Write in chunks rather than building FileSize bytes in memory.
CHUNK_SIZE = 1 << 20


def generate_file(path: str, size: int) -> None:
    """Write *size* deterministic pseudo-random bytes to *path*.

    Creates parent directories as needed and overwrites an existing file.
    """
    if size < 0:
        raise ValueError("file size must be non-negative")

    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(RNG_SEED)
    remaining = size
    with destination.open("wb") as output:
        while remaining:
            chunk_size = min(CHUNK_SIZE, remaining)
            output.write(rng.randbytes(chunk_size))
            remaining -= chunk_size


def main() -> int:
    """Generate a file for every configured seed peer."""
    if len(sys.argv) > 1:
        print(
            "This script takes no arguments; run it from the working "
            "directory containing Common.cfg and PeerInfo.cfg.",
            file=sys.stderr,
        )
        return 2

    try:
        common = load_common()
        peers = load_peer_info()
    except ConfigError as error:
        print(error, file=sys.stderr)
        return 1

    if common.file_size < 0:
        print("Configured file size must be non-negative.", file=sys.stderr)
        return 1

    seed_peers = [peer for peer in peers if peer.has_file]
    if not seed_peers:
        print(
            "PeerInfo.cfg does not contain any peers with hasFile set to 1.",
            file=sys.stderr,
        )
        return 1

    working_dir = Path.cwd()
    for peer in seed_peers:
        path = working_dir / f"peer_{peer.peer_id}" / common.file_name
        try:
            generate_file(str(path), common.file_size)
        except OSError as error:
            print(f"Could not generate {path}: {error}", file=sys.stderr)
            return 1
        print(f"Generated {path} ({common.file_size} bytes).")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
