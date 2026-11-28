# Green Corridor Pipeline (local prototype)

Simulated ambulance green-corridor pipeline, per `Green Corridor Pipeline
Project Design Document.pdf`. Every vehicle, signal and driver here is
simulated — nothing controls real infrastructure.

## What's implemented (local, no Docker/Kafka required)

- **Simulator** (`sim/`): 1 ambulance, 40 background cars, 12 fixed-time
  signals on a real ~3km road-following corridor (OSRM-routed Bengaluru
  streets, baked in as static reference data), with GPS jitter/drops/
  duplicates. Alerted cars visibly swerve a few metres toward the shoulder
  and slow down, matching the doc's "move left" alert.
- **Pipeline stages S1–S5** (`stages/`): clean/dedupe, route progress + ETA,
  signal decisions (hold/extend/request/cannot-clear), vehicle alert
  decisions, latency + outcome metrics. Logic is in plain, unit-tested
  functions with no transport code inside, per the design doc's "keep the
  maths in plain functions" rule — so porting to Kafka/Redpanda/Condense
  later is just a new `Bus` implementation, not a rewrite.
- **Gateway** (`gateway/app.py`): FastAPI + WebSocket, forwards every topic
  to the browser, plus REST controls (start/stop simulation, start
  ambulance, corridor on/off, cut feed, send off-route, toggle noise, run a
  baseline-vs-corridor comparison).
- **Dashboard** (`frontend/index.html`): live map (Leaflet, zoomed to the
  corridor), a legend explaining every colour, a status strip showing
  what's actually running, signal panel (including a distinct
  "cannot clear in time" state), decision/alert log, latency + outcome
  metrics, dark/light mode, and a real baseline-vs-corridor replay.
- **Baseline vs corridor replay**: one button runs the *same* route twice —
  identical background cars and identical signal offsets both times (the
  cars are reseeded and signals recreated from the same seeds) — once with
  the corridor off, once on, sped up 10x so it doesn't take two real
  4-minute ambulance runs back to back, and reports both travel times and
  stopped-at-red times side by side.
- **Tests** (`tests/`): geo/route projection, ETA computation, S1
  clean/dedupe (including a regression test for the sped-up-replay timing
  bug below), the signal-crossing fix, and S3 signal-decision/release/
  fail-safe logic (26 tests, `pytest`).

### Bugs found and fixed this pass

- **Signal detection could skip over a red light.** The "is a signal
  blocking me" check used a fixed ~17m position window, but a vehicle can
  cover ~14m in a single 1-second tick, so it could stride clean over that
  window and never register the signal as blocking — corridor or not. Fixed
  by checking whether a signal falls inside the distance about to be
  travelled, not a fixed band. This was silently making the corridor's
  effect disappear.
- **Sequence numbers reset to 0 on any reset** (ambulance start/reset, or a
  comparison leg), which made S1's dedupe logic treat every subsequent
  message as "out of order" and silently drop the entire feed forever.
  Fixed by carrying sequence numbers forward across resets.
- **GPS-jump filter used wall-clock time**, which broke completely once the
  comparison replay started compressing wall-clock time 10x relative to
  simulated time — every message looked like an impossible speed jump.
  Fixed by tagging messages with simulated time (`sim_ts_ms`) and keying the
  physical-plausibility check off that instead.

### Why no Docker/Kafka yet

This machine doesn't have Docker installed, and the design doc calls for
porting to Condense anyway once sandbox access opens, so paying for a local
Kafka/Redpanda broker now would be throwaway work. Instead there's an
in-memory async "topic bus" (`core/bus.py`) with the same
publish/subscribe shape Kafka would have (keyed messages, one topic → many
consumers). All five stages and the simulator only ever call `bus.publish`
/ `bus.consume` — never anything broker-specific — so swapping in a real
Kafka-backed `Bus` (or a Condense one) later is a contained change, not a
rewrite of the pipeline logic.

### Not yet implemented

- Two-ambulance conflict resolution, cab-SOS trigger, and stress mode
  (stretch goals) are not built.
- No real Docker Compose / Kafka / Condense wiring yet — see above.

## Run it

```bash
cd "Condense Hackathon"
python3 -m pip install -r green_corridor/requirements.txt
python3 -m green_corridor.main
```

Then open http://localhost:8000. Use the control buttons to start the
ambulance, toggle the corridor on/off, cut the ambulance feed (watch signals
release), or send it off-route.

Run tests:

```bash
python3 -m pytest green_corridor/tests -q
```

## What I need from you

1. **Confirm the demo corridor is fine as a synthetic polyline** (not a real
   street) — avoids map-tile usage limits during a live demo, per the doc.
   If you'd rather it trace a real street layout, send coordinates.
2. **Condense access**: once you have sandbox credentials/docs, send them —
   porting stages onto Condense (section 11 of the doc) is the next phase,
   and the stage logic here was deliberately kept broker-agnostic for it.
3. **Scope call for the next session**: do you want S4 polish and the
   baseline/corridor side-by-side replay next, or go straight at the
   Condense port (P7)? The doc's own build plan (section 13) suggests P6
   (vehicle alerts, done) then P7 (Condense) then P8 (polish/docs).
4. Any real deadline/kickoff dates for the hackathon (doc section 15, left
   blank) — worth filling in so the build plan phases above have actual
   target dates.
