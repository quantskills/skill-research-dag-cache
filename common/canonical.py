"""Deterministic JSON and small atomic persistence helpers."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import tempfile
from collections.abc import Mapping
from datetime import date, datetime, time
from pathlib import Path
from typing import Any


def canonicalize(value: Any) -> Any:
    """Convert common Python containers to deterministic JSON-compatible values."""
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return canonicalize(dataclasses.asdict(value))
    if isinstance(value, Mapping):
        return {str(key): canonicalize(value[key]) for key in sorted(value, key=lambda item: str(item))}
    if isinstance(value, (list, tuple)):
        return [canonicalize(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return sorted((canonicalize(item) for item in value), key=lambda item: stable_json(item))
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, bytes):
        return {"__bytes_sha256__": hashlib.sha256(value).hexdigest(), "length": len(value)}
    if value is None or isinstance(value, (str, int, bool, float)):
        return value
    raise TypeError(f"value of type {type(value).__name__} is not JSON serializable")


def stable_json(value: Any) -> str:
    """Return a compact, sorted JSON representation suitable for hashing."""
    return json.dumps(
        canonicalize(value),
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def stable_hash(value: Any, *, algorithm: str = "sha256") -> str:
    """Hash a value after deterministic JSON normalization."""
    digest = hashlib.new(algorithm)
    digest.update(stable_json(value).encode("utf-8"))
    return digest.hexdigest()


def atomic_write_text(path: str | os.PathLike[str], text: str) -> Path:
    """Write text through a same-directory temporary file and replace atomically."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(prefix=f".{destination.name}.", suffix=".tmp", dir=destination.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_name, destination)
    finally:
        if os.path.exists(temporary_name):
            os.unlink(temporary_name)
    return destination


def atomic_write_json(path: str | os.PathLike[str], value: Any) -> Path:
    """Atomically persist a JSON-compatible value."""
    text = json.dumps(canonicalize(value), ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n"
    return atomic_write_text(path, text)


def read_json(path: str | os.PathLike[str], default: Any = None) -> Any:
    """Read JSON, returning ``default`` only when the path does not exist."""
    source = Path(path)
    if not source.exists():
        return default
    with source.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def append_jsonl(path: str | os.PathLike[str], value: Any) -> Path:
    """Append one normalized JSON record to a UTF-8 JSONL log."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("a", encoding="utf-8", newline="\n") as handle:
        handle.write(json.dumps(canonicalize(value), ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n")
    return destination
