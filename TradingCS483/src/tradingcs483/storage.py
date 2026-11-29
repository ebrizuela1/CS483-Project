from __future__ import annotations

import gzip
import hashlib
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def save_json(path: str | Path, value) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    temp.write_text(json.dumps(value, indent=2, sort_keys=True, default=str, allow_nan=False) + "\n")
    os.replace(temp, path)


def write_gzip_jsonl(path: Path, records) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    count = 0
    try:
        with gzip.open(temp, "wt", encoding="utf-8") as out:
            for record in records:
                out.write(json.dumps(record, default=str, allow_nan=False) + "\n")
                count += 1
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)
    return count


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def raw_root(cfg: dict) -> Path:
    return (Path(cfg["root"]) / "bronze" / "bars" / cfg["provider"] /
            cfg["feed"] / cfg["interval"] / cfg["adjustment"])


def inventory(root: str | Path) -> dict:
    root = Path(root)
    groups = {}
    for stage in ("bronze", "silver", "gold", "models", "reports"):
        files = [p for p in (root / stage).rglob("*") if p.is_file()]
        groups[stage] = {"files": len(files), "bytes": sum(p.stat().st_size for p in files)}
    return {"measured_at_utc": utcnow(), "stages": groups}
