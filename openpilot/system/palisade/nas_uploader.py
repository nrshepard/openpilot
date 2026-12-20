#!/usr/bin/env python3
"""
nas_uploader -- push drive logs + palisade telemetry DIRECTLY to nas24 over Tailscale
(flag: /data/palisade/flags/nas_upload). Replaces the old Helsinki pull/relay chain
(navlog-collector / comma-relay / comma-spool-check).

What goes where (NAS base /volume1/Helsinki/groups/pennybacker/comma-telemetry):
  rlogs/<route>--<seg>/qlog.zst, rlog.zst      finished segments from /data/media/0/realdata
  telemetry/<YYYY-MM-DD>/<file>.jsonl.gz      closed tlog / can_logger spool files, gzipped

When: only while OFFROAD (parked), 1-min load < NasLoadMax, nas24:22 reachable.
  flag nas_upload_onroad  -> also while driving (still load-gated, never the live segment)
  NetworkMetered          -> qlogs + telemetry only, unless flag nas_upload_metered
Order: telemetry, then every pending qlog (newest first), then rlogs (newest first).

How: one ssh session per file to a forced-command receiver on the NAS
(openpilot/system/palisade/nas/comma-nasrecv) that is write-only, never clobbers,
resumes partial files, and renames into place only after sha256 matches. The
process runs nice 19 + ionice idle and throttles to NasBwLimitKBps, and aborts a
transfer (resumable) the moment the car goes onroad.

Key: /data/palisade/ssh/id_ed25519_nas (authorized on nas24 root with
command="/root/bin/comma-nasrecv",restrict). Host key pinned in
/data/palisade/ssh/known_hosts. Status JSON: /data/palisade/params/NasUploadStatus.

Manual:  python -m openpilot.system.palisade.nas_uploader --once [--dry-run] [--force]
"""
import argparse
import glob
import gzip
import hashlib
import os
import re
import shutil
import socket
import subprocess
import time

from openpilot.system.palisade import flags, tlog
from openpilot.system.palisade.pstore import PStore

SEG_RE = re.compile(r"^[0-9a-f]{8}--[0-9a-f]{10}--\d+$")
SSH_DIR = os.path.join(flags.ROOT, "ssh")
KEY = os.path.join(SSH_DIR, "id_ed25519_nas")
KNOWN_HOSTS = os.path.join(SSH_DIR, "known_hosts")
STATE_DIR = os.path.join(flags.ROOT, "nas_upload")
DONE_LIST = os.path.join(STATE_DIR, "uploaded.txt")
OUTBOX = os.path.join(tlog.TELEM_DIR, "outbox")
TELEM_CAP_BYTES = 2 << 30          # local telemetry (done+outbox) cap; oldest dropped first
SETTLE_SECS = 90                   # a segment file must be this quiet before we touch it
IDLE_SLEEP = 60
CHUNK = 64 * 1024

_ps = PStore()


def cfg(key, default):
  v = _ps.get(key)
  if v is None or v == "":
    return default
  try:
    return type(default)(v)
  except ValueError:
    return default


def log_root() -> str:
  try:
    from openpilot.common.hardware.hw import Paths
    return Paths.log_root()
  except Exception:
    return "/data/media/0/realdata/"


def param_bool(key: str) -> bool:
  try:
    with open(os.path.join("/data/params/d", key), "rb") as f:
      return f.read(1) == b"1"
  except OSError:
    return False


def onroad() -> bool:
  return flags.is_onroad()


class Gate:
  """Decides whether we may upload right now."""
  def __init__(self, force=False):
    self.force = force
    self.reason = ""

  def ok(self) -> bool:
    if self.force:
      return True
    if not flags.enabled("nas_upload"):
      self.reason = "flag nas_upload off"
      return False
    if onroad() and not flags.enabled("nas_upload_onroad"):
      self.reason = "onroad"
      return False
    try:
      if os.getloadavg()[0] > cfg("NasLoadMax", 5.0):
        self.reason = "load high"
        return False
    except OSError:
      pass
    self.reason = ""
    return True


class Nas:
  def __init__(self):
    self.host = cfg("NasHost", "100.119.114.51")
    self.user = cfg("NasUser", "root")
    self.bw = cfg("NasBwLimitKBps", 2000) * 1024
    self.ctl = "/tmp/palisade-nas-%C"

  def reachable(self) -> bool:
    try:
      socket.create_connection((self.host, 22), timeout=4).close()
      return True
    except OSError:
      return False

  def _ssh(self, *remote):
    return ["ssh", "-i", KEY, "-o", "IdentitiesOnly=yes", "-o", "IdentityAgent=none",
            "-o", f"UserKnownHostsFile={KNOWN_HOSTS}", "-o", "StrictHostKeyChecking=yes",
            "-o", "BatchMode=yes", "-o", "ConnectTimeout=15", "-o", "ServerAliveInterval=15",
            "-o", "ServerAliveCountMax=4", "-o", "ControlMaster=auto", "-o", f"ControlPath={self.ctl}",
            "-o", "ControlPersist=120", f"{self.user}@{self.host}", *remote]

  def stat(self, rel):
    r = subprocess.run(self._ssh("stat", rel), capture_output=True, text=True, timeout=60)
    parts = r.stdout.split()
    if r.returncode != 0 or len(parts) != 2:
      raise RuntimeError(f"stat {rel}: rc={r.returncode} {r.stdout.strip()} {r.stderr.strip()[-200:]}")
    return int(parts[0]), int(parts[1])

  def push(self, local, rel, gate: Gate) -> str:
    """Upload one file. Returns OK | EXISTS | CONFLICT | ABORTED; raises on error."""
    size = os.path.getsize(local)
    final, partial = self.stat(rel)
    if final == size:
      return "EXISTS"
    if final >= 0:
      return "CONFLICT"            # different file already there -- never clobber
    off = partial if 0 < partial <= size else 0
    h = hashlib.sha256()
    with open(local, "rb") as f:
      for chunk in iter(lambda: f.read(1 << 20), b""):
        h.update(chunk)
    if os.path.getsize(local) != size:
      raise RuntimeError(f"{local} changed while hashing")
    p = subprocess.Popen(self._ssh("put", rel, str(size), str(off), h.hexdigest()),
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    sent, t0, last_gate = 0, time.monotonic(), time.monotonic()
    try:
      with open(local, "rb") as f:
        f.seek(off)
        while True:
          buf = f.read(CHUNK)
          if not buf:
            break
          p.stdin.write(buf)
          sent += len(buf)
          if self.bw > 0:
            ahead = sent / self.bw - (time.monotonic() - t0)
            if ahead > 0:
              time.sleep(ahead)
          if time.monotonic() - last_gate > 2.0:
            last_gate = time.monotonic()
            if not gate.ok():
              p.kill()
              p.wait()
              return "ABORTED"     # partial stays on the NAS; resumed next time
    except BrokenPipeError:
      pass                         # receiver bailed early; its verdict is on stdout
    try:
      p.stdin.close()
    except BrokenPipeError:
      pass
    p.stdin = None                 # so communicate() doesn't flush a closed pipe
    out, err = p.communicate(timeout=600)
    res = out.decode(errors="replace").strip()
    if p.returncode == 0 and res in ("OK", "EXISTS"):
      return res
    raise RuntimeError(f"put {rel}: rc={p.returncode} {res} {err.decode(errors='replace').strip()[-200:]}")


class Uploader:
  def __init__(self, dry_run=False, force=False):
    self.dry = dry_run
    self.gate = Gate(force)
    self.nas = Nas()
    self.done = set()
    self.stats = {"files": 0, "bytes": 0, "errors": 0}
    self.last_err = ""
    os.makedirs(STATE_DIR, exist_ok=True)
    self._load_done()

  # ---- uploaded-set bookkeeping ----
  def _load_done(self):
    try:
      with open(DONE_LIST) as f:
        self.done = {ln.strip() for ln in f if ln.strip()}
    except OSError:
      self.done = set()
    root = log_root()
    keep = {k for k in self.done if os.path.isdir(os.path.join(root, k.split("/")[0]))}
    if keep != self.done:
      self.done = keep
      tmp = DONE_LIST + ".tmp"
      with open(tmp, "w") as f:
        f.writelines(k + "\n" for k in sorted(keep))
      os.replace(tmp, DONE_LIST)

  def _mark(self, key):
    self.done.add(key)
    with open(DONE_LIST, "a") as f:
      f.write(key + "\n")

  def status(self, state):
    try:
      _ps.put("NasUploadStatus", {"t": round(time.time()), "state": state, "gate": self.gate.reason,
                                  "last_err": self.last_err, **self.stats})
    except Exception:
      pass

  # ---- telemetry ----
  def bundle_telemetry(self):
    tlog.sweep_stale_spool()
    for src in sorted(glob.glob(os.path.join(tlog.DONE_DIR, "*.jsonl"))):
      day = time.strftime("%Y-%m-%d", time.localtime(os.path.getmtime(src)))
      dst_dir = os.path.join(OUTBOX, day)
      os.makedirs(dst_dir, exist_ok=True)
      dst = os.path.join(dst_dir, os.path.basename(src) + ".gz")
      tmp = dst + ".tmp"
      with open(src, "rb") as fi, gzip.open(tmp, "wb", compresslevel=6) as fo:
        shutil.copyfileobj(fi, fo, 1 << 20)
      os.replace(tmp, dst)
      os.remove(src)
    self._cap_telemetry()

  def _cap_telemetry(self):
    files = [p for p in glob.glob(os.path.join(OUTBOX, "*", "*.gz")) + glob.glob(os.path.join(tlog.DONE_DIR, "*.jsonl"))]
    files.sort(key=lambda p: os.path.getmtime(p))
    total = sum(os.path.getsize(p) for p in files)
    while files and total > TELEM_CAP_BYTES:
      p = files.pop(0)
      total -= os.path.getsize(p)
      os.remove(p)

  def telemetry_jobs(self):
    for p in sorted(glob.glob(os.path.join(OUTBOX, "*", "*.gz"))):
      day = os.path.basename(os.path.dirname(p))
      yield p, f"telemetry/{day}/{os.path.basename(p)}", None

  # ---- segments ----
  def segment_jobs(self, fname):
    root = log_root()
    try:
      segs = [d for d in os.listdir(root) if SEG_RE.match(d)]
    except OSError:
      return
    def key(d):
      r, s = d.rsplit("--", 1)
      return (os.path.getmtime(os.path.join(root, d)), r, int(s))
    segs.sort(key=key, reverse=True)       # newest first
    live = segs[0] if (segs and onroad()) else None
    now = time.time()
    for seg in segs:
      if seg == live:
        continue
      p = os.path.join(root, seg, fname)
      k = f"{seg}/{fname}"
      if k in self.done or not os.path.isfile(p):
        continue
      try:
        if now - os.path.getmtime(p) < SETTLE_SECS:
          continue
      except OSError:
        continue
      yield p, f"rlogs/{seg}/{fname}", k

  def jobs(self):
    yield from self.telemetry_jobs()
    yield from self.segment_jobs("qlog.zst")
    if not param_bool("NetworkMetered") or flags.enabled("nas_upload_metered"):
      yield from self.segment_jobs("rlog.zst")

  # ---- main pass ----
  def run_once(self) -> int:
    """One pass over everything pending. Returns number of files handled."""
    if not self.gate.ok():
      self.status("waiting")
      return 0
    if not self.dry:
      self.bundle_telemetry()
    if not self.nas.reachable():
      self.gate.reason = "nas unreachable"
      self.status("waiting")
      return 0
    n = 0
    for local, rel, key in self.jobs():
      if not self.gate.ok():
        break
      if self.dry:
        print(f"would push {local} -> {rel}")
        n += 1
        continue
      try:
        size = os.path.getsize(local)
        res = self.nas.push(local, rel, self.gate)
      except FileNotFoundError:
        continue                          # deleter got there first
      except Exception as e:
        self.stats["errors"] += 1
        self.last_err = str(e)[:300]
        tlog.log("nas_upload", ev="error", rel=rel, err=self.last_err)
        self.status("error")
        break                             # back off; retry next pass
      if res == "ABORTED":
        break
      n += 1
      if res in ("OK", "EXISTS", "CONFLICT"):
        if key is None:
          os.remove(local)                # telemetry bundle: NAS copy is the record
        else:
          self._mark(key)
        if res == "OK":
          self.stats["files"] += 1
          self.stats["bytes"] += size
        tlog.log("nas_upload", ev=res.lower(), rel=rel)
      self.status("uploading")
    self.status("idle" if n == 0 else "pass done")
    return n


def _deprioritize():
  try:
    os.nice(19)
  except OSError:
    pass
  try:
    subprocess.run(["ionice", "-c3", "-p", str(os.getpid())], timeout=5, capture_output=True)
  except Exception:
    pass


def main(argv=None):
  ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
  ap.add_argument("--once", action="store_true", help="single pass, then exit")
  ap.add_argument("--dry-run", action="store_true", help="list what would be pushed")
  ap.add_argument("--force", action="store_true", help="ignore flag/onroad/load gating (manual use)")
  args = ap.parse_args(argv)
  _deprioritize()
  up = Uploader(dry_run=args.dry_run, force=args.force)
  if args.once or args.dry_run:
    return up.run_once()
  while True:
    try:
      n = up.run_once()
    except Exception as e:
      up.last_err = repr(e)[:300]
      up.status("crash")
      n = 0
    time.sleep(5 if n else IDLE_SLEEP)


if __name__ == "__main__":
  main()
