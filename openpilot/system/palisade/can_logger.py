#!/usr/bin/env python3
"""
can_logger -- changed-frame CAN + GPS capture (flag: /data/palisade/flags/can_logger).
Ported from sunnypilot mici-nav can_capture (9c69220 / 373fbe9), minus the navd parts.

Onroad only. Writes NDJSON to the telemetry spool (kind 'can', rotated every 10 min
or 32 MB) so nas_uploader bundles and ships it with the rest when parked:
  {"t": wall, "k": "can", "bus": 0, "a": "0x1a4", "d": "hex"}   only when a frame's data CHANGES
  {"t": wall, "k": "gps", "lat":.., "lon":.., "brg":.., "spd":..}
A heartbeat (frames/s, distinct ids, gps fix) goes to the tlog stream every 5 s.

Note: full CAN is already in rlog; this exists for quick offline decoding with no
capnp tooling. It costs real CPU at 100 Hz in Python -- keep it off unless needed.
"""
import os
import time

import openpilot.cereal.messaging as messaging
from openpilot.system.palisade import tlog

BUSES = (0, 1, 2)
GPS_SERVICES = ("gpsLocationExternal", "gpsLocation")


def run():
  try:
    os.nice(5)
  except OSError:
    pass
  tlog.sweep_stale_spool()
  out = tlog.RotatingJsonl("can", rotate_bytes=32 << 20, rotate_secs=600)
  sm = messaging.SubMaster(["can", *GPS_SERVICES])
  last = {}
  frames = 0
  hbt = time.monotonic()
  gps_fix = False
  try:
    while True:
      sm.update(100)
      if tlog.mode() == "off" or not tlog.disk_ok():
        continue
      now_wall = round(time.time(), 3)
      lines = []
      if sm.updated["can"]:
        for c in sm["can"]:
          if c.src in BUSES:
            frames += 1
            k = (c.src, c.address)
            d = bytes(c.dat)
            if last.get(k) != d:
              last[k] = d
              lines.append('{"t":%s,"k":"can","bus":%d,"a":"%s","d":"%s"}' % (now_wall, c.src, hex(c.address), d.hex()))
      for svc in GPS_SERVICES:
        if sm.updated[svc]:
          g = sm[svc]
          if getattr(g, "hasFix", False):
            gps_fix = True
            lines.append('{"t":%s,"k":"gps","src":"%s","lat":%.7f,"lon":%.7f,"brg":%.1f,"spd":%.2f}' %
                         (now_wall, svc, g.latitude, g.longitude, getattr(g, "bearingDeg", 0.0), getattr(g, "speed", 0.0)))
      if lines:
        out.write_lines(lines)
      now = time.monotonic()
      if now - hbt >= 5.0:
        tlog.log("can_logger", ev="hb", fps=round(frames / (now - hbt)), distinct=len(last), gps=gps_fix)
        frames = 0
        gps_fix = False
        hbt = now
  finally:
    out.close()


def main():
  while True:
    try:
      run()
    except Exception as e:
      tlog.log("can_logger", ev="crash", err=repr(e)[:300])
      time.sleep(10)


if __name__ == "__main__":
  main()
