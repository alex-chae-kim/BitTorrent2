# BitTorrent-style P2P File Sharing

A simplified BitTorrent clone in Python 3.11. Each
peer runs as its own process, connects to every other peer, exchanges
bitfields, and trades whole pieces of one shared file under a
choke/unchoke policy driven by download rate plus a periodic random
"optimistic" unchoke. A peer exits once it and all of its neighbours hold the
complete file.

Concurrency model: **asyncio**, one event loop per peer, one reader task per
connection, two timer loops, all inside a single `asyncio.TaskGroup`

## Demo Video Link
https://youtu.be/XwJr4kpJ2YU

## Layout

```
Common.cfg          shared parameters (k, p, m, file name/size, piece size)
PeerInfo.cfg        peer ID, host, port, hasFile, (in start order)
peerProcess.py      entry point, shared state, message handlers
config.py           config parsing
messages.py         wire format (handshake + framed messages)
piece_manager.py    bitfield, on-disk pieces in peer_<ID>/
logger.py           the graded log_peer_<ID>.log
connection.py       one TCP connection per neighbour
scheduler.py        preferred / optimistic neighbour selection
scripts/            test-file generation, verify
```

## Running locally

Everything is relative to the **working directory**: the directory holding
`Common.cfg` and `PeerInfo.cfg` (the repo root is fine). Each peer writes its
pieces to `peer_<peerID>/` and its log to `log_peer_<peerID>.log` there.

1. Generate the seed's copy of the file (peer 1001 has `hasFile 1`):

   ```bash
   python scripts/make_test_file.py
   ```

   For a quick run, shrink it: `python scripts/make_test_file.py --size 1048576`
   and set `FileSize` in `Common.cfg` to match.

2. Start one peer per terminal, **in `PeerInfo.cfg` order** -- each peer dials
   only the peers listed above it, so starting out of order means a peer tries
   to dial someone who is not listening yet:

   ```bash
   python peerProcess.py 1001   # terminal 1 (the seed)
   python peerProcess.py 1002   # terminal 2
   python peerProcess.py 1003   # terminal 3
   ...                          # through 1006
   ```

3. When the peers exit, check the result and the logs:

   ```bash
   ./verify_peers.sh <peer_id_a> <peer_id_b>
   tail -n 5 log_peer_*.log
   ```

Running fewer than six peers is fine -- trim `PeerInfo.cfg` to the peers you
intend to start, since `all_peers_have_complete_file` waits for every peer listed there.

## Module ownership

| Module | Owner | Responsibility | May import |
| --- | --- | --- | --- |
| `config.py` | Blake | Parse `Common.cfg` / `PeerInfo.cfg`; `peers_before` | stdlib only |
| `piece_manager.py` | Ethan, Alex | Bitfield + pieces on disk in `peer_<ID>/` | `config` |
| `logger.py` | Alex | The graded log, exact wording | stdlib only |
| `messages.py` | Ethan | Handshake and message framing | stdlib only |
| `connection.py` | Ethan | One TCP link per neighbour; transport only | `config`, `messages`, `piece_manager` |
| `scheduler.py` | Blake | Preferred / optimistic selection, timer loops | stdlib only |
| `peerProcess.py` | Blake, Alex | Startup, shared state, handlers, termination | all of the above |
| `scripts/` | Blake, Alex | Test file, clean, verify | -- |
| Integration | Blake, Alex, Ethan | End-to-end runs, multi-host testing | -- |


**Log rule:** the format strings in `logger.py` come from the spec and are
matched by the grader. Change them only to fix a mismatch with the spec and never write anything else to the log file -- debug output goes
to stderr via `logger.debug`.
