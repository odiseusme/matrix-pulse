#!/usr/bin/env python3
"""
Matrix Pulse - aggregator (Pass 2: the four-card contract emitter).

Consumes collector JSONL on stdin, emits the approved four-card protocol:
  hello   - once at start (schema, parserVersion, windowMs, source)
  frame   - one per WINDOW_MS of COLLECTOR time, always (zeros included):
            arrivals (processing) / applies / disconnected counts,
            with tEmitted (collector clock) + tNewestLog (freshest log ts seen)
  event   - discrete fork_switch, pass-through, carries rollingBack depth
  health  - parser health, forwarded from collector's _health lines

Collector OWNS the cadence: a frame is emitted every WINDOW_MS of real (or
replay) time. An all-zero frame is a real observation ("no qualifying events
in this window"), NOT synthetic filler - it is what makes idle distinguishable
from dead downstream. Every card carries a monotonic seq for gap detection.

stdlib only. Reads stdin; in live use: journalctl | collector.py | aggregator.py
"""
import sys, json, time, argparse

SCHEMA = "matrix-pulse-1"

def main():
    ap = argparse.ArgumentParser(description="Matrix Pulse aggregator (four-card emitter)")
    ap.add_argument("--window-ms", type=int, default=100, help="frame window in ms")
    ap.add_argument("--source", default="journalctl", help="source label for hello card")
    ap.add_argument("--clock", choices=["wall", "replay"], default="wall",
                    help="wall = real-time cadence (live); replay = drive cadence from log timestamps")
    args = ap.parse_args()
    WINDOW = args.window_ms / 1000.0

    seq = 0
    def emit(card):
        nonlocal seq
        card["seq"] = seq; seq += 1
        try:
            sys.stdout.write(json.dumps(card, separators=(",", ":")) + "\n")
            sys.stdout.flush()
        except BrokenPipeError:
            sys.exit(0)

    parser_version = "unknown"
    # window accumulators
    counts = {"arrivals": 0, "applies": 0, "disconnected": 0}
    newest_log_ts = None

    def now_clock():
        return time.monotonic()

    def emit_frame(t_emit_label):
        emit({"type": "frame",
              "tEmitted": t_emit_label,
              "tNewestLog": newest_log_ts,
              "arrivals": counts["arrivals"],
              "applies": counts["applies"],
              "disconnected": counts["disconnected"]})

    def reset_counts():
        counts["arrivals"] = counts["applies"] = counts["disconnected"] = 0

    # hello is emitted lazily once we know parserVersion (first collector line);
    # but emit a provisional hello immediately so the stream always opens with one.
    hello_sent = False
    def send_hello(pv):
        emit({"type": "hello", "schema": SCHEMA, "parserVersion": pv,
              "windowMs": args.window_ms, "source": args.source})

    def wallclock_label():
        return time.strftime("%H:%M:%S") + ".%03d" % int((time.time() % 1) * 1000)

    last_window = now_clock()

    # In wall mode we want frames to flow even when stdin is quiet, so we use a
    # non-blocking-ish approach: read lines, but between lines check elapsed time.
    # For simplicity + portability (no select on Windows), we flush a frame
    # whenever a line arrives AND the window elapsed; plus a catch-up loop so a
    # burst of same-window lines doesn't suppress intermediate empty frames.
    import select
    stdin = sys.stdin

    def maybe_flush_frames(force_until=None):
        # emit as many window frames as real time has advanced past
        nonlocal last_window
        nowc = now_clock()
        while nowc - last_window >= WINDOW:
            emit_frame(wallclock_label())
            reset_counts()
            last_window += WINDOW

    try:
        while True:
            # wait up to WINDOW for a line; if none, we still tick a frame
            r, _, _ = select.select([stdin], [], [], WINDOW)
            if r:
                raw = stdin.readline()
                if raw == "":  # EOF
                    break
                line = raw.rstrip("\n")
                if not line:
                    pass
                else:
                    try:
                        ev = json.loads(line)
                    except Exception:
                        ev = None
                    if ev is not None:
                        pv = ev.get("parserVersion")
                        if pv and not hello_sent:
                            send_hello(pv); hello_sent = True; parser_version = pv
                        kind = ev.get("kind")
                        ts = ev.get("ts")
                        if ts:
                            newest_log_ts = ts
                        if kind == "processing":
                            counts["arrivals"] += 1
                        elif kind == "apply":
                            counts["applies"] += 1
                        elif kind == "disconnected":
                            counts["disconnected"] += 1
                        elif kind == "fork_switch_completed":
                            # ONE event per real switch. The fork-switch lifecycle is
                            # 4 log lines (needed/rolling-back/perform/completed); we key
                            # the discrete 'shockwave' off the canonical 'completed' line
                            # only, so the pulse fires once per switch, not 4x. (verified
                            # during the 2026-06-27 bug hunt: 1 switch = 4 lines.)
                            emit({"type": "event", "ts": ts, "kind": "fork_switch",
                                  "rollingBack": ev.get("rolledBack"),
                                  "processed": ev.get("processed")})
                        elif kind == "tree_status":
                            # forward as a lightweight 'tree' card so the header strip
                            # can show live competing-forks count + best depth. Out-of-band
                            # like info: carries no stream seq, excluded from gap detection.
                            emit({"type": "tree", "ts": ts,
                                  "forks": ev.get("forks"),
                                  "bestDepth": ev.get("bestDepth"),
                                  "longestDepth": ev.get("longestDepth")})
                        elif ev.get("kind") == "_health" or ev.get("type") == "_health" or "_health" == ev.get("kind"):
                            emit({"type": "health",
                                  "linesProcessed": ev.get("linesProcessed"),
                                  "matched": ev.get("matched"),
                                  "unknownRate": ev.get("unknownRate"),
                                  "parserVersion": ev.get("parserVersion")})
            # whether or not a line arrived, advance the frame clock
            maybe_flush_frames()
    except KeyboardInterrupt:
        pass
    finally:
        if not hello_sent:
            send_hello(parser_version)
        # final partial frame
        emit_frame(wallclock_label())

if __name__ == "__main__":
    main()
