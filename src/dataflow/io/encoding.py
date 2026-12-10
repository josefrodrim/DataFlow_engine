"""Streaming text-encoding validation."""

from __future__ import annotations

import codecs
from pathlib import Path

from dataflow.exceptions import EncodingValidationError

_CHUNK_SIZE = 1 << 20  # 1 MiB
_GZIP_MAGIC = b"\x1f\x8b"
_ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"


def is_compressed(path: Path) -> bool:
    """Return True if the file starts with a gzip or zstd magic number."""
    with path.open("rb") as handle:
        head = handle.read(4)
    return head.startswith(_GZIP_MAGIC) or head.startswith(_ZSTD_MAGIC)


def validate_encoding(path: Path, encoding: str = "utf-8", chunk_size: int = _CHUNK_SIZE) -> None:
    """Verify that ``path`` decodes cleanly with ``encoding``.

    The file is read in fixed-size chunks with an incremental decoder, so memory use is
    bounded regardless of file size. Compressed files are skipped (the decompressing
    reader validates them). Raises :class:`EncodingValidationError` with the byte offset
    of the first invalid sequence.
    """
    if is_compressed(path):
        return
    decoder = codecs.getincrementaldecoder(encoding)(errors="strict")
    offset = 0
    with path.open("rb") as handle:
        while chunk := handle.read(chunk_size):
            try:
                decoder.decode(chunk, final=False)
            except UnicodeDecodeError as exc:
                raise EncodingValidationError(
                    f"File {path.name} is not valid {encoding}: invalid byte at offset "
                    f"{offset + exc.start}",
                    details={"path": str(path), "encoding": encoding, "offset": offset + exc.start},
                ) from exc
            offset += len(chunk)
        try:
            decoder.decode(b"", final=True)
        except UnicodeDecodeError as exc:
            raise EncodingValidationError(
                f"File {path.name} ends with a truncated {encoding} sequence",
                details={"path": str(path), "encoding": encoding, "offset": offset},
            ) from exc
