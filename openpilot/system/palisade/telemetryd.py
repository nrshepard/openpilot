#!/usr/bin/env python3
"""
telemetryd -- palisade device telemetry (flag: /data/palisade/flags/telemetryd).

Generalizes the mici-nav per-feature CPU heartbeats (navlog Heartbeat in each nav
daemon) to the WHOLE device without touching any stock process: every PERIOD s it
samples /proc and writes, via tlog, to the on-disk spool:

  src=session  repo/branch/commit/dirty stamp (every 30 s)
  src=system   device cpu%, load, mem, /data disk, max SoC temp, onroad
  src=procs    top-N processes by cpu% (name from proctitle, so openpilot daemons
               show as e.g. openpilot.selfdrive.controls.controlsd) + rss

Runs niced; reads only /proc and the IsOffroad param. Never raises out of main().
"""
import os
import time

from openpilot.system.palisade import flags, tlog

PERIOD = float(os.environ.get("PALISADE_PROCS_PERIOD", "10.0"))
TOP_N = int(os.environ.get("PALISADE_PROCS_TOP", "15"))
HZ = os.sysconf("SC_CLK_TCK")
PAGE = os.sysconf("SC_PAGE_SIZE")


def _onroad() -> bool:
  return flags.is_onroad()


def _name(pid: str) -> str:
  try:
    with open(f"/proc/{pid}/cmdline", "rb") as f:
      raw = f.read(256)
    if raw:
      argv = [a for a in raw.split(b"\0") if a]
      # python daemons: proctitle is the module; native: argv[0]
      first = argv[0].decode(errors="replace")
      if first.endswith(("python", "python3")) and len(argv) > 1:
        first = " ".join(a.decode(errors="replace") for a in argv[1:3])
      return first[:80]
    with open(f"/proc/{pid}/comm") as f:
      return "[" + f.read().strip() + "]"
  except OSError:
    return "?"


def _sample() -> dict:
  out = {}
  for pid in os.listdir("/proc"):
    if not pid.isdigit():
      continue
    try:
      with open(f"/proc/{pid}/stat") as f:
        s = f.read().rsplit(")", 1)[1].split()
      out[pid] = (int(s[11]) + int(s[12]), int(s[21]) * PAGE)   # utime+stime, rss bytes
    except (OSError, IndexError, ValueError):
      pass
  return out


def run():
  try:
    os.nice(10)
  except OSError:
    pass
  tlog.sweep_stale_spool()
  tlog.start_session_stamper()
  tlog.start_system_monitor(extra=lambda: {"onroad": _onroad()})
  hb = tlog.Heartbeat("telemetryd", period=60.0)
  prev, t_prev = _sample(), time.monotonic()
  names = {}
  while True:
    time.sleep(PERIOD)
    hb.tick()
    if tlog.mode() == "off":
      prev, t_prev = _sample(), time.monotonic()
      continue
    cur, now = _sample(), time.monotonic()
    dt = now - t_prev
    rows = []
    for pid, (ticks, rss) in cur.items():
      p = prev.get(pid)
      if p is None or dt <= 0:
        continue
      cpu = 100.0 * (ticks - p[0]) / HZ / dt
      if cpu >= 0.5:
        rows.append((cpu, pid, rss))
    rows.sort(reverse=True)
    top = []
    for cpu, pid, rss in rows[:TOP_N]:
      if pid not in names:
        names[pid] = _name(pid)
      top.append({"pid": int(pid), "name": names[pid], "cpu": round(cpu, 1), "rss_mb": rss >> 20})
    for gone in set(names) - set(cur):
      names.pop(gone, None)
    tlog.log("procs", ev="top", onroad=_onroad(), n=len(cur), top=top)
    prev, t_prev = cur, now


def main():
  # A crash here must never surface as processNotRunning (selfdrived also ignores
  # palisade procs); log, back off, and retry.
  while True:
    try:
      run()
    except Exception as e:
      tlog.log("telemetryd", ev="crash", err=repr(e)[:300])
      time.sleep(30)


if __name__ == "__main__":
  main()
