"""This peer's bitfield and its copy of the shared file.

Storage model: one pre-allocated file of ``file_size`` bytes at
``<working_dir>/peer_<peer_id>/<file_name>``. Piece ``i`` lives at byte offset
``i * piece_size`` and is ``piece_length(i)`` bytes long, so writes are plain
seek-and-write with no reassembly pass at the end.
"""

# Owner: Alex (Bitfield), Ethan (PieceManager)

from __future__ import annotations

import math
import os

from config import CommonConfig

#: Bits per bitfield byte. Byte 0 covers pieces 0-7, most significant bit
#: first, so piece i is bit ``7 - (i % 8)`` of byte ``i // 8``.
BITS_PER_BYTE = 8


class Bitfield:
    """A fixed-length bitmap of owned pieces.

    Spare trailing bits in the final byte (when ``num_pieces % 8 != 0``) are
    always zero, both in memory and in :meth:`to_bytes`
    """

    def __init__(self, num_pieces: int) -> None:
        """Create an all-zero bitfield covering *num_pieces* pieces."""
        self.num_pieces = num_pieces
        self._bytes = bytearray(math.ceil(num_pieces / BITS_PER_BYTE))

    def _locate(self, index: int) -> tuple[int, int]:
        """Byte position and bit mask of piece *index*"""
        if not 0 <= index < self.num_pieces:
            raise IndexError(
                f"piece index {index} outside range({self.num_pieces})"
            )
        return index // BITS_PER_BYTE, 0x80 >> (index % BITS_PER_BYTE)

    def set(self, index: int) -> None:
        """Mark piece *index* as owned.
        """
        pos, mask = self._locate(index)
        self._bytes[pos] |= mask

    def has(self, index: int) -> bool:
        """Whether piece *index* is owned.
        """
        pos, mask = self._locate(index)
        return bool(self._bytes[pos] & mask)

    def count(self) -> int:
        """Number of pieces owned."""
        return sum(byte.bit_count() for byte in self._bytes)

    def is_complete(self) -> bool:
        """Whether every piece in ``range(num_pieces)`` is owned."""
        return self.count() == self.num_pieces

    def to_bytes(self) -> bytes:
        """Serialise to ``ceil(num_pieces / 8)`` bytes, spare bits zero."""
        return bytes(self._bytes)

    @classmethod
    def from_bytes(cls, data: bytes, num_pieces: int) -> "Bitfield":
        """Deserialise a received bitfield payload."""
        bitfield = cls(num_pieces)
        if len(data) != len(bitfield._bytes):
            raise ValueError(
                f"bitfield is {len(data)} bytes, expected "
                f"{len(bitfield._bytes)} for {num_pieces} pieces"
            )
        spare_bits = len(data) * BITS_PER_BYTE - num_pieces
        if data and data[-1] & ((1 << spare_bits) - 1):
            raise ValueError("bitfield sets a spare trailing bit")
        bitfield._bytes[:] = data
        return bitfield

    def missing_from(self, other: "Bitfield") -> list[int]:
        """Indices *other* has and ``self`` lacks, ascending.

        An empty result means "not interested in *other*".
        """
        return [
            i for i in range(self.num_pieces) if other.has(i) and not self.has(i)
        ]


class PieceManager:
    """This peer's pieces plus the file they are stored in."""

    def __init__(self, config: CommonConfig, peer_id: int, working_dir: str, has_file: bool,) -> None:
        """Create ``peer_<peer_id>/`` and open the data file."""
        self._config = config
        self._num_pieces = config.num_pieces
        self._bitfield = Bitfield(self._num_pieces)

        peer_dir = os.path.join(working_dir, f"peer_{peer_id}")
        os.makedirs(peer_dir, exist_ok=True)
        self.path = os.path.join(peer_dir, config.file_name)

        if has_file:
            actual = os.path.getsize(self.path)  # FileNotFoundError if absent
            if actual != config.file_size:
                raise ValueError(
                    f"{self.path} is {actual} bytes, expected "
                    f"{config.file_size} from Common.cfg"
                )
            self._file = open(self.path, "r+b")
            for i in range(self._num_pieces):
                self._bitfield.set(i)
        else:
            # "w+b" discards any partial copy from an earlier run, truncate extends to file_size without writing data.
            self._file = open(self.path, "w+b")
            self._file.truncate(config.file_size)

    @property
    def bitfield(self) -> Bitfield:
        """This peer's bitfield."""
        return self._bitfield

    def read_piece(self, index: int) -> bytes:
        """Read piece index from disk, ``piece_length(index)`` bytes.
        """
        if not self.has_piece(index):
            raise ValueError(f"piece {index} is not owned")
        length = self.piece_length(index)
        self._file.seek(index * self._config.piece_size)
        data = self._file.read(length)
        if len(data) != length:
            raise OSError(f"short read of piece {index}: {len(data)}/{length}")
        return data

    def write_piece(self, index: int, data: bytes) -> None:
        """Write data at offset ``index * piece_size`` and set the bit."""
        length = self.piece_length(index) 
        if len(data) != length:
            raise ValueError(
                f"piece {index} is {len(data)} bytes, expected {length}"
            )
        if self.has_piece(index):
            return
        self._file.seek(index * self._config.piece_size)
        self._file.write(data)
        self._file.flush()
        self._bitfield.set(index)

    def has_piece(self, index: int) -> bool:
        """Whether this peer owns piece *index*."""
        return self._bitfield.has(index)

    def count(self) -> int:
        """Number of pieces owned -- the count in the "downloaded" log line."""
        return self._bitfield.count()

    def is_complete(self) -> bool:
        """Whether this peer has the whole file."""
        return self._bitfield.is_complete()

    def interesting_pieces(self, their_bitfield: Bitfield) -> list[int]:
        """Indices iheir_bitfield has that this peer lacks, ascending."""
        return self._bitfield.missing_from(their_bitfield)

    def piece_length(self, index: int) -> int:
        """Length of piece *index* in bytes. Final piece will be different size if it's shorter than the allowed size."""
        if not 0 <= index < self._num_pieces:
            raise IndexError(
                f"piece index {index} outside range({self._num_pieces})"
            )
        if index == self._num_pieces - 1:
            return self._config.file_size - index * self._config.piece_size
        return self._config.piece_size

    def close(self) -> None:
        """Flush and close the data file. Safe to call twice."""
        if not self._file.closed:
            self._file.close()
