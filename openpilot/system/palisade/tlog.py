"""
tlog -- unified, non-blocking telemetry logger for the palisade add-ons
(ported from sunnypilot mici-nav navlog: 9c69220, 9f16f5c, b903f78).

Disk is the only sink. Records are NDJSON appended to a rotating spool under
/data/palisade/telemetry/spool/; closed files are moved to .../done/ where
nas_uploader bundles (gzip) and pushes them to nas24 when parked. The old
navlog HTTP stream to the Helsinki collector is gone -- the NAS push replaces it,
so nothing ever touches the network while driving.

MODE: flag-file CONTENT /data/palisade/flags/logmode (or env PALISADE_LOGMODE):
  off   - logging disabled (zero overhead beyond a cached file read)
  disk  - append to the spool  [default when a logger process is enabled]
(legacy navlog values 'stream'/'opportunistic' are treated as 'disk')

API:
  log(src, **fields)        cheap, never blocks, never raises
  Heartbeat(src).tick()     per-process cpu% / loop-rate / RSS every `period` s
  start_system_monitor()    device-wide cpu/load/mem/disk/temp heartbeats
  start_session_stamper()   repo/branch/commit/dirty stamp, re-emitted every 30 s
  RotatingJsonl(kind)       the spool writer, also used directly by can_logger
"""
import glob
import json
import os
import sys
import threading
import time
import subprocess

from openpilot.system.palisade import flags

TELEM_DIR = os.environ.get("PALISADE_TELEM_DIR", os.path.join(flags.ROOT, "telemetry"))
SPOOL_DIR = os.path.join(TELEM_DIR, "spool")
DONE_DIR = os.path.join(TELEM_DIR, "done")
MIN_FREE_BYTES = int(os.environ.get("PALISADE_MIN_FREE_MB", "4096")) << 20   # never compete with loggerd for /data
ROTATE_BYTES = 16 << 20
ROTATE_SECS = 30 * 60
VALID_MODES = ("off", "disk")

PROC = os.environ.get("PALISADE_PROC") or (os.path.basename(sys.argv[0]) if sys.argv and sys.argv[0] else "palisade")
_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
SESSION_PERIOD = float(os.environ.get("PALISADE_SESSION_PERIOD", "30.0"))
SYS_PERIOD = float(os.environ.get("PALISADE_SYS_PERIOD", "5.0"))

_mode_cache = ("disk", 0.0)


def mode() -> str:
  global _mode_cache
  m, t = _mode_cache
  now = time.monotonic()
  if now - t < 5.0:
    return m
  m = flags.value("logmode", os.environ.get("PALISADE_LOGMODE", "disk"))
  if m in ("stream", "opportunistic"):
    m = "disk"
  if m not in VALID_MODES:
    m = "disk"
  _mode_cache = (m, now)
  return m


def disk_ok() -> bool:
  try:
    st = os.statvfs(TELEM_DIR if os.path.isdir(TELEM_DIR) else "/data")
    return st.f_bavail * st.f_frsize > MIN_FREE_BYTES
  except OSError:
    return False


def _pid_alive(pid: int) -> bool:
  try:
    os.kill(pid, 0)
    return True
  except ProcessLookupError:
    return False
  except OSError:
    return True


def sweep_stale_spool() -> int:
  """Move spool files whose writer pid is gone (crash / reboot) into done/."""
  n = 0
  for p in glob.glob(os.path.join(SPOOL_DIR, "*.jsonl")):
    try:
      pid = int(os.path.basename(p).rsplit("-", 1)[1].split(".")[0])
    except (IndexError, ValueError):
      pid = -1
    if pid == os.getpid() or (pid > 0 and _pid_alive(pid)):
      continue
    try:
      if os.path.getsize(p) == 0:
        os.remove(p)
      else:
        os.makedirs(DONE_DIR, exist_ok=True)
        os.replace(p, os.path.join(DONE_DIR, os.path.basename(p)))
        n += 1
    except OSError:
      pass
  return n


class RotatingJsonl:
  """Append-only NDJSON spool file; rotates by size/age into done/. Not thread-safe
  by itself -- callers serialize writes (tlog's writer thread, or a single loop)."""

  def __init__(self, kind: str, rotate_bytes: int = ROTATE_BYTES, rotate_secs: float = ROTATE_SECS):
    self.kind = kind.replace("-", "_")
    self.rotate_bytes = rotate_bytes
    self.rotate_secs = rotate_secs
    self._f = None
    self._path = None
    self._opened = 0.0

  def _open(self):
    os.makedirs(SPOOL_DIR, exist_ok=True)
    name = "%s-%s-%s-%d.jsonl" % (self.kind, PROC.replace("-", "_").replace(".", "_"),
                                   time.strftime("%Y%m%d_%H%M%S"), os.getpid())
    self._path = os.path.join(SPOOL_DIR, name)
    self._f = open(self._path, "a")
    self._opened = time.monotonic()

  def write_lines(self, lines) -> None:
    if not lines:
      return
    if self._f is None:
      self._open()
    for ln in lines:
      self._f.write(ln)
      self._f.write("\n")
    self._f.flush()
    if self._f.tell() >= self.rotate_bytes or time.monotonic() - self._opened >= self.rotate_secs:
      self.rotate()

  def write(self, rec: dict) -> None:
    self.write_lines([json.dumps(rec, separators=(",", ":"))])

  def rotate(self) -> None:
    if self._f is None:
      return
    try:
      self._f.close()
      os.makedirs(DONE_DIR, exist_ok=True)
      if os.path.getsize(self._path) > 0:
        os.replace(self._path, os.path.join(DONE_DIR, os.path.basename(self._path)))
      else:
        os.remove(self._path)
    except OSError:
      pass
    self._f = None
    self._path = None

  close = rotate


def _git_info() -> dict:
  """repo / branch / commit / dirty of the running tree -- the 'what code produced this
  data' stamp, so a stale checkout is obvious in the data instead of silently old."""
  def _g(args):
    try:
      return subprocess.run(["git", "-C", _REPO_ROOT, *args], capture_output=True, text=True, timeout=5).stdout.strip()
    except Exception:
      return ""

  upstream = _g(["rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"])
  remote = upstream.split("/")[0] if "/" in upstream else "origin"
  return {
    "repo": _g(["remote", "get-url", remote]) or "?",
    "branch": _g(["rev-parse", "--abbrev-ref", "HEAD"]) or "?",
    "commit": _g(["rev-parse", "--short=10", "HEAD"]) or "?",
    "upstream": upstream or "?",
    "dirty": bool(_g(["status", "--porcelain", "--untracked-files=no"])),
  }


_GIT = None


def git_info() -> dict:
  global _GIT
  if _GIT is None:
    _GIT = _git_info()
  return _GIT


def sys_sample() -> dict:
  """Device-wide stats: load, memory, /data disk, SoC temperature (best-effort)."""
  d = {}
  try:
    la = os.getloadavg()
    d["load1"], d["load5"] = round(la[0], 2), round(la[1], 2)
  except OSError:
    pass
  try:
    mi = {}
    with open("/proc/meminfo") as f:
      for line in f:
        k, _, v = line.partition(":")
        mi[k] = int(v.split()[0])
    total, avail = mi.get("MemTotal", 0), mi.get("MemAvailable", 0)
    if total:
      d["mem_total_mb"] = total // 1024
      d["mem_used_mb"] = (total - avail) // 1024
      d["mem_pct"] = round(100.0 * (total - avail) / total, 1)
  except Exception:
    pass
  try:
    st = os.statvfs("/data")
    tot = st.f_blocks * st.f_frsize
    used = (st.f_blocks - st.f_bfree) * st.f_frsize
    if tot:
      d["disk_used_gb"] = round(used / 1e9, 1)
      d["disk_pct"] = round(100.0 * used / tot, 1)
  except Exception:
    pass
  temps = []
  for zone in glob.glob("/sys/class/thermal/thermal_zone*/temp"):
    try:
      with open(zone) as f:
        t = int(f.read().strip())
      temps.append(t / 1000.0 if t > 1000 else float(t))
    except Exception:
      pass
  if temps:
    d["temp_max_c"] = round(max(temps), 1)
  return d


class _TLog:
  def __init__(self):
    self._buf = []
    self._lock = threading.Lock()
    self._out = RotatingJsonl("tlog")
    threading.Thread(target=self._writer, name="tlog_disk", daemon=True).start()

  def log(self, src, **fields):
    if mode() == "off":
      return
    rec = {"t": round(time.time(), 3), "src": src}
    rec.update(fields)
    with self._lock:
      if len(self._buf) < 50000:     # bounded: drop rather than grow if the disk stalls
        self._buf.append(rec)

  def _writer(self):
    while True:
      time.sleep(1.0)
      with self._lock:
        batch, self._buf = self._buf, []
      if not batch or mode() == "off" or not disk_ok():
        continue
      try:
        self._out.write_lines([json.dumps(r, separators=(",", ":"), default=str) for r in batch])
      except Exception:
        pass

  def flush_and_rotate(self):
    with self._lock:
      batch, self._buf = self._buf, []
    try:
      if batch:
        self._out.write_lines([json.dumps(r, separators=(",", ":"), default=str) for r in batch])
      self._out.rotate()
    except Exception:
      pass


_LOG = None
_LOG_LOCK = threading.Lock()


def get() -> _TLog:
  global _LOG
  with _LOG_LOCK:
    if _LOG is None:
      _LOG = _TLog()
  return _LOG


def log(src: str, **fields):
  try:
    get().log(src, **fields)
  except Exception:
    pass


def _session_loop():
  while True:
    if mode() != "off":
      log("session", ev="hello", proc=PROC, **git_info())
    time.sleep(SESSION_PERIOD)


_SESSION_ON = False


def start_session_stamper():
  global _SESSION_ON
  if not _SESSION_ON:
    _SESSION_ON = True
    threading.Thread(target=_session_loop, name="tlog_session", daemon=True).start()


class _SysMon(threading.Thread):
  """Device-wide heartbeat on its own thread: src='system' cpu%, load, mem, disk, temp."""
  def __init__(self, period: float, extra=None):
    super().__init__(name="tlog_sysmon", daemon=True)
    self.period = period
    self.extra = extra
    self._last = self._cpu_ticks()

  @staticmethod
  def _cpu_ticks():
    try:
      with open("/proc/stat") as f:
        vals = list(map(int, f.readline().split()[1:]))
      return sum(vals), vals[3] + (vals[4] if len(vals) > 4 else 0)  # total, idle+iowait
    except Exception:
      return None

  def run(self):
    while True:
      time.sleep(self.period)
      if mode() == "off":
        continue
      d = sys_sample()
      cur = self._cpu_ticks()
      if cur and self._last and cur[0] > self._last[0]:
        dt, di = cur[0] - self._last[0], cur[1] - self._last[1]
        d["cpu_pct"] = round(100.0 * (dt - di) / dt, 1)
      self._last = cur or self._last
      if self.extra is not None:
        try:
          d.update(self.extra())
        except Exception:
          pass
      log("system", ev="hb", proc=PROC, **d)


_SYSMON_ON = False


def start_system_monitor(period: float | None = None, extra=None):
  """Begin device-wide system heartbeats. Idempotent. `extra()` may return a dict
  merged into each record (e.g. onroad state)."""
  global _SYSMON_ON
  if _SYSMON_ON:
    return
  _SYSMON_ON = True
  get()
  _SysMon(period or SYS_PERIOD, extra).start()


class Heartbeat:
  """Per-process cpu% / loop-rate / RSS, emitted every `period` seconds from tick()."""
  _HZ = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100

  def __init__(self, src: str, period: float = 5.0):
    self.src = src
    self.period = period
    self.n = 0
    self.t0 = time.time()
    self.last_ticks = self._ticks()

  @staticmethod
  def _ticks() -> int:
    try:
      with open("/proc/self/stat") as f:
        p = f.read().rsplit(")", 1)[1].split()
      return int(p[11]) + int(p[12])   # utime + stime
    except Exception:
      return 0

  @staticmethod
  def _rss_mb() -> int:
    try:
      with open("/proc/self/statm") as f:
        return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") // (1 << 20)
    except Exception:
      return -1

  def tick(self, **extra):
    self.n += 1
    now = time.time()
    dt = now - self.t0
    if dt >= self.period:
      ticks = self._ticks()
      cpu = 100.0 * (ticks - self.last_ticks) / self._HZ / dt if dt > 0 else 0.0
      log(self.src, ev="hb", loops=self.n, hz=round(self.n / dt, 1), cpu=round(cpu, 1), rss_mb=self._rss_mb(), **extra)
      self.n = 0
      self.t0 = now
      self.last_ticks = ticks
