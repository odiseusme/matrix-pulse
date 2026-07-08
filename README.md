# Matrix Pulse

A lightweight, real-time monitor for **Ergo Matrix** input-block (sub-block)
activity. It tails an Ergo Matrix node's journal, parses the input-block
lifecycle, and streams a compact event contract to a browser over
Server-Sent Events (SSE) — so you can *watch* the input-block machinery work:
arrivals, applies, disconnected-queue churn, and fork-switches, alongside a
live node/Matrix status header.

Standard library only. No external Python dependencies.

> **Scope:** this is a focused read-only monitor: a terminal-style dashboard
> with in-place live heartbeat values, cumulative rollups, responsive
> diagnostics, bounded notices, and gap/stale detection. It observes and
> displays the node/journal stream; it does not provide consensus or
> confirmation guarantees.

## What it shows

**Node diagnostics** (polled from the node's `/info` REST endpoint every 2s):
node version, network, name, full processed height, best-known headers height,
processing lag, sync state, peers, mempool, and mining state, with a clear
unavailable state when `/info` cannot be read.

**Matrix diagnostics:** sub-blocks-per-block, current input-block tip, live
competing-forks count and best fork depth (from the input-block tree), and
difficulty.

**Parser health diagnostics:** unknown-line rate, lines processed, and the last
health update from the parser.

**Real-time heartbeat** (parsed from the journal, ~10 windows/sec): updates one
in-place terminal-style component with the latest frame sequence number,
`arrivals`, `applies`, `disconnected`, and emitted timestamp. Normal frames do
not append rows to the page.

**Cumulative rollups and notices:** running totals for arrivals, applies,
disconnected events, fork switches, frames, and gaps, plus a bounded
newest-first notices log for session start, fork switches, sequence gaps, and
meaningful parser-health changes. Gap detection and stale-frame detection remain
visible separately from the EventSource connection state.

## Architecture

```
journalctl -u <unit> -f
        │
        ▼
  collector_v2.py     parse the input-block log lines -> JSONL events
        │
        ▼
   aggregator.py      fold events into a windowed card contract
        │
        ▼
   sse_server.py      relay cards to browsers over SSE + poll /info
        │
        ▼
     browser          index.html renders dashboard + heartbeat + notices
```

The card contract (schema `matrix-pulse-1`):

| card     | meaning |
|----------|---------|
| `hello`  | sent once by the aggregator at stream open: schema, parser version, window size |
| `frame`  | one per time window, always emitted (zeros included, so *idle* is distinguishable from *dead*); carries arrivals/applies/disconnected counts |
| `event`  | a discrete fork-switch, with rollback + processed depth |
| `health` | parser health (lines processed, unknown-line rate) |
| `info`   | out-of-band node/Matrix status, polled from `/info` |
| `tree`   | sequenced competing-forks count + best depth |

In-band cards (`hello`/`frame`/`event`/`health`/`tree`) carry a monotonic
`seq` for gap detection. Out-of-band `info` cards carry their own `infoSeq`
and are excluded from gap detection. If a browser connects after the original
`hello` has already passed, the SSE server may replay an unsequenced
`hello` metadata snapshot with `snapshot: true`; because it has no numeric
`seq`, it restores parser/window metadata without participating in gap
detection.

## Requirements

- An Ergo Matrix node running as a systemd service, logging to the journal
- Python 3 (standard library only)
- A user that can read the node's journal (membership in the `adm` or
  `systemd-journal` group)

## Install

```bash
git clone https://github.com/odiseusme/matrix-pulse.git ~/matrix-pulse
cd ~/matrix-pulse
```

### Run directly (quick test)

```bash
python3 sse_server.py --unit matrix-devnet --port 8347 --node-port 9052
```

Then open `http://127.0.0.1:8347` on the same machine.

### Run as a service (persistent)

Edit `matrix-pulse.service` and replace every `<USER>` with your username,
then:

```bash
sudo cp matrix-pulse.service /etc/systemd/system/matrix-pulse.service
sudo systemctl daemon-reload
sudo systemctl enable --now matrix-pulse.service
systemctl status matrix-pulse.service
```

## Viewing from another machine

The server binds **127.0.0.1 only** — it is never exposed to the network.
To view from another machine, forward the port over SSH rather than opening it:

```bash
ssh -N -L 8347:127.0.0.1:8347 -o ExitOnForwardFailure=yes <node-host>
```

Leave that running, then open `http://localhost:8347` in your browser.

## Options

`sse_server.py`:

| flag           | default          | meaning |
|----------------|------------------|---------|
| `--unit`       | `matrix-devnet`  | systemd unit to tail |
| `--port`       | `8347`           | loopback port to serve on |
| `--node-port`  | `9052`           | node REST port for `/info` |
| `--info-every` | `2.0`            | seconds between `/info` polls |
| `--window-ms`  | `100`            | activity frame window |

## Security posture

- The SSE server binds **127.0.0.1 only** — never `0.0.0.0`.
- It serves exactly two routes: `GET /` (the page) and `GET /events` (the
  stream). Everything else returns 404. No arbitrary file serving, no path
  traversal.
- The pipeline is spawned with explicit argument lists, never a shell string.
- Per-client event queues are bounded (slow/dead clients drop oldest events
  rather than growing memory without limit).
- It is read-only: it reads the journal and the node's `/info`, and serves
  one static page. It cannot write to the node or anything else.
- The provided systemd unit runs as an unprivileged user with
  `NoNewPrivileges`, `ProtectSystem=strict`, `ProtectHome=read-only`, and
  read-only access to its own directory.

## License

MIT — see [LICENSE](LICENSE).
