#!/usr/bin/env python3
"""
Matrix Pulse - collector (Pass 1 parser + 'processing' rule for arrivals)

Reads Ergo Matrix node log lines from stdin or --source FILE, parses the
input-block event vocabulary into typed JSON events (JSONL on stdout), and
tracks parser health: any "Matrix-looking" line that does NOT match a known
pattern is counted and surfaced, so a stale parser degrades VISIBLY instead
of silently rendering an empty stream.

Pass 1 scope: parse -> typed events to stdout. No SSE, no rate frames here
(the aggregator stage builds the four-card contract from this output).
"""
import argparse, json, re, sys
try:
    import signal
    signal.signal(signal.SIGPIPE, signal.SIG_DFL)  # exit silently when consumer closes pipe
except (ImportError, AttributeError):
    pass  # SIGPIPE not available (e.g. Windows) - BrokenPipeError guard in emit() handles it

PARSER_VERSION = "matrix-6.5.0-rc1"
HEX = r"[0-9a-f]{64}"

def _rules():
    R = []
    def rule(kind, pattern, extract):
        R.append((kind, re.compile(pattern), extract))
    rule("apply",
         rf"^Applying (\d+) input block transactions for ({HEX})$",
         lambda m: {"txCount": int(m.group(1)), "id": m.group(2)})
    rule("apply_completed",
         r"^Input block transaction processing completed: (\d+) forward, (\d+) rollback$",
         lambda m: {"forward": int(m.group(1)), "rollback": int(m.group(2))})
    rule("disconnected",
         rf"^Put input block to disconnected queue: ({HEX})$",
         lambda m: {"id": m.group(1)})
    # NEW (Pass 2): sub-block arrival. Feeds the frame 'arrivals' rate stream.
    rule("processing",
         rf"^Processing valid sub-block ({HEX}) with parent sub-block (Some\(({HEX})\)|None) and parent block ({HEX}), weak txs announced: Some\((\d+)\)$",
         lambda m: {"id": m.group(1),
                    "parentSub": (m.group(3) if m.group(3) else None),
                    "parentBlock": m.group(4),
                    "weakTxs": int(m.group(5))})
    rule("fork_detected",
         rf"^Fork detected: creating new fork from ({HEX}) at index (\d+) with input block ({HEX}) Original chain length: (\d+), forked chain length: (\d+)$",
         lambda m: {"fromId": m.group(1), "index": int(m.group(2)),
                    "inputBlockId": m.group(3),
                    "origLen": int(m.group(4)), "forkedLen": int(m.group(5))})
    rule("fork_switch_needed",
         r"^Fork switch needed: longest fork depth (\d+) > best fork depth (\d+)$",
         lambda m: {"longestDepth": int(m.group(1)), "bestDepth": int(m.group(2))})
    rule("fork_switch",
         r"^Fork switch: rolling back (\d+) input blocks from fork (\d+)$",
         lambda m: {"rollingBack": int(m.group(1)), "forkN": int(m.group(2))})
    rule("fork_switch_completed",
         r"^Fork switch completed: (\d+) blocks rolled back, new best fork has (\d+) processed blocks$",
         lambda m: {"rolledBack": int(m.group(1)), "processed": int(m.group(2))})
    rule("rolled_back",
         r"^Rolled back input blocks: (.+)$",
         lambda m: {"count": len([x for x in m.group(1).split(",") if x.strip()])})
    rule("tree_status",
         r"^InputBlocksTree has (\d+) competing forks\. Best depth: (\d+), Longest depth: (\d+)$",
         lambda m: {"forks": int(m.group(1)), "bestDepth": int(m.group(2)),
                    "longestDepth": int(m.group(3))})
    return R

RULES = _rules()
TS_RE = re.compile(r"(\d{2}:\d{2}:\d{2}\.\d{3})")

def extract_ts(line):
    m = TS_RE.search(line)
    return m.group(1) if m else None

def extract_message(line):
    parts = line.split(" - ", 1)
    return parts[1].strip() if len(parts) == 2 else line.strip()

def is_matrix_looking(msg):
    low = msg.lower()
    return ("input block" in low or "inputblockstree" in low
            or msg.startswith("Fork ") or "competing forks" in low
            or low.startswith("processing valid sub-block"))

def parse_message(msg):
    for kind, rx, extract in RULES:
        m = rx.match(msg)
        if m:
            return kind, extract(m)
    return None, None

def main():
    ap = argparse.ArgumentParser(description="Matrix Pulse collector (Pass 1 parser)")
    ap.add_argument("--source", help="read from FILE instead of stdin")
    ap.add_argument("--health-every", type=int, default=500)
    args = ap.parse_args()

    src = open(args.source, "r", errors="replace") if args.source else sys.stdin
    seq = lines = matched = unknown_matrix = 0
    per_kind = {}

    def emit(obj):
        try:
            sys.stdout.write(json.dumps(obj, separators=(",", ":")) + "\n")
            sys.stdout.flush()
        except BrokenPipeError:
            sys.exit(0)  # consumer closed the pipe (e.g. | head, SSE drop) - exit quietly

    def health():
        tot = matched + unknown_matrix
        rate = (unknown_matrix / tot) if tot else 0.0
        emit({"kind": "_health", "seq": seq, "linesProcessed": lines,
              "matched": matched, "unknownMatrix": unknown_matrix,
              "unknownRate": round(rate, 4), "perKind": per_kind,
              "parserVersion": PARSER_VERSION})

    try:
        for raw in src:
            line = raw.rstrip("\n")
            if not line:
                continue
            lines += 1
            msg = extract_message(line)
            kind, fields = parse_message(msg)
            if kind:
                seq += 1; matched += 1
                per_kind[kind] = per_kind.get(kind, 0) + 1
                ev = {"seq": seq, "ts": extract_ts(line), "kind": kind,
                      "confidence": "matched", "parserVersion": PARSER_VERSION}
                ev.update(fields)
                emit(ev)
            elif is_matrix_looking(msg):
                seq += 1; unknown_matrix += 1
                emit({"seq": seq, "ts": extract_ts(line), "kind": "unknown",
                      "confidence": "unparsed", "raw": msg[:160],
                      "parserVersion": PARSER_VERSION})
            if lines % args.health_every == 0:
                health()
    except KeyboardInterrupt:
        pass
    finally:
        health()
        if args.source:
            src.close()

if __name__ == "__main__":
    main()
