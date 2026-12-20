"""
pstore -- tiny file-backed key/value store mirroring the Params subset the palisade
add-ons use (ported from sunnypilot mici-nav navstore.NavParams).

Why: release branches ship a prebuilt params registry, so new keys raise
UnknownKeyName and adding one needs a build. This store is build-free: each key is a
plain file under /data/palisade/params, written atomically, and shared between
processes (doubles as IPC/status). It is NOT a general Params replacement.

Keys used today (all optional, defaults in the callers):
  NasHost NasUser NasBwLimitKBps NasLoadMax   -> nas_uploader config overrides
  NasUploadStatus (JSON)                      -> nas_uploader status, written by it
"""
from __future__ import annotations

import json
import os

from openpilot.system.palisade.flags import ROOT

STORE_DIR = os.environ.get("PALISADE_STORE_DIR", os.path.join(ROOT, "params"))


class PStore:
  def __init__(self, d: str | None = None):
    self._dir = d or STORE_DIR
    try:
      os.makedirs(self._dir, exist_ok=True)
    except OSError:
      pass

  def _path(self, key) -> str:
    if isinstance(key, bytes):
      key = key.decode()
    return os.path.join(self._dir, key)

  def _read(self, key) -> str | None:
    try:
      with open(self._path(key), encoding="utf-8") as f:
        return f.read()
    except OSError:
      return None

  def _write(self, key, text: str) -> None:
    path = self._path(key)
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
      f.write(text)
      f.flush()
      os.fsync(f.fileno())
    os.replace(tmp, path)  # atomic: a reader never sees a partial value

  def get(self, key, default: str | None = None) -> str | None:
    raw = self._read(key)
    return default if raw is None else raw.strip()

  def get_json(self, key, default=None):
    raw = self._read(key)
    if raw is None:
      return default
    try:
      return json.loads(raw)
    except ValueError:
      return default

  def get_bool(self, key, default: bool = False) -> bool:
    raw = self._read(key)
    return default if raw is None else raw.strip() == "1"

  def put(self, key, dat) -> None:
    if isinstance(dat, (dict, list)):
      text = json.dumps(dat)
    elif isinstance(dat, bytes):
      text = dat.decode("utf-8", "replace")
    else:
      text = str(dat)
    self._write(key, text)

  def put_bool(self, key, val) -> None:
    self._write(key, "1" if val else "0")

  def remove(self, key) -> None:
    try:
      os.remove(self._path(key))
    except OSError:
      pass
