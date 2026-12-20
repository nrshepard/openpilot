"""
palisade flags -- dead-simple, build-free feature flags for the palisade add-ons
(ported from sunnypilot mici-nav nav_flags).

A flag is ON iff the file /data/palisade/flags/<name> exists. Default (no file) =
OFF, so a fresh install behaves exactly like stock openpilot: the add-on processes
are not even registered with the manager (managerState is unchanged).

Process flags are read once when manager imports process_config, so toggle the file
and REBOOT for it to take effect:

  telemetryd    -> session/git stamp + device-wide system stats + per-process CPU
                   heartbeats to the on-disk telemetry spool (runs on/offroad)
  can_logger    -> changed-frame CAN + GPS capture to the telemetry spool (onroad only)
  nas_upload    -> push finished segments (qlog/rlog) + telemetry bundles to nas24
                   over Tailscale; offroad by default (see nas_uploader.py)

Runtime flags (read live, no reboot):
  nas_upload_onroad   -> also upload while driving, when load is low (default: offroad only)
  nas_upload_metered  -> also push rlogs on a metered connection (default: qlogs+telemetry only)
  logmode             -> file CONTENT 'off' | 'disk' (default 'disk' when a logger runs);
                         'off' is a kill switch for every telemetry writer

  ssh comma 'mkdir -p /data/palisade/flags && touch /data/palisade/flags/nas_upload'
"""
import os

ROOT = os.environ.get("PALISADE_ROOT", "/data/palisade")
FLAG_DIR = os.environ.get("PALISADE_FLAG_DIR", os.path.join(ROOT, "flags"))


def enabled(name: str) -> bool:
  try:
    return os.path.exists(os.path.join(FLAG_DIR, name))
  except Exception:
    return False


def value(name: str, default: str = "") -> str:
  """Content of a flag file (stripped, lowercased), or default if absent/unreadable."""
  try:
    with open(os.path.join(FLAG_DIR, name)) as f:
      return f.read().strip().lower() or default
  except Exception:
    return default


def is_onroad() -> bool:
  """Onroad per manager's IsOffroad param (raw file, no Params registry needed).
  Missing/unreadable counts as onroad -- the conservative answer for add-ons."""
  try:
    with open("/data/params/d/IsOffroad", "rb") as f:
      return f.read(1) != b"1"
  except OSError:
    return True


def set_flag(name: str, on: bool, content: str = "") -> None:
  os.makedirs(FLAG_DIR, exist_ok=True)
  path = os.path.join(FLAG_DIR, name)
  if on:
    with open(path, "w") as f:
      f.write(content)
  elif os.path.exists(path):
    os.remove(path)
