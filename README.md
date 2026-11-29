# Green Corridor Pipeline

A simulated ambulance green-corridor pipeline. Every vehicle, signal and
driver here is simulated — nothing controls real infrastructure.

Two ways to run it:

1. **Local, zero infra** — an in-memory pub/sub bus, one process, no Kafka
   or Docker needed. Good for quick iteration and demos.
2. **On Condense** — the same decision logic (stages/, sim/) running
   against real Kafka, deployed as Condense Custom Transform + HTTPs
   Exposure apps.

The pipeline logic itself doesn't know which mode it's in: every stage only
ever calls `bus.publish` / `bus.consume`, never anything broker-specific, so
the local and Condense paths share the exact same decision code.

![System architecture](diagrams/architecture_overview.svg)

## What's implemented

- **Simulator** (`sim/`): 1 ambulance, up to 100 background cars (40 by
  default, 100 in stress mode), 12 fixed-time signals on a real ~3km
  road-following corridor (OSRM-routed Bengaluru streets, baked in as
  static reference data), with GPS jitter/drops/duplicates. Alerted cars
  visibly swerve a few metres toward the shoulder and slow down, matching
  the doc's "move left" alert.
- **Pipeline stages S1–S5** (`stages/`): clean/dedupe, route progress + ETA,
  signal decisions (hold/extend/request/cannot-clear), vehicle alert
  decisions, latency + outcome metrics. Logic is in plain, unit-tested
  functions with no transport code inside, per the design doc's "keep the
  maths in plain functions" rule.
- **Gateway** (`gateway/app.py`): FastAPI + WebSocket, forwards every topic
  to the browser, plus REST controls — start/stop simulation, start/reset
  ambulance, corridor on/off, cut/restore the feed, send off-route, toggle
  GPS noise, stress mode (100 cars), pick a custom source/destination route,
  and run a baseline-vs-corridor comparison.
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
- **Stress mode**: bumps background traffic from 40 to 100 cars on demand
  (`N_CARS_STRESS` in `sim/simulator.py`), to see how alert/signal behaviour
  holds up under heavier traffic.
- **Condense deployment** (`condense_bridge.py`, `kafka_producer.py`,
  `condense_frontend.py`): the same corridor and decision logic running
  against real Kafka on Condense instead of the in-memory bus — see
  "Running on Condense" below.
- **Tests** (`tests/`): geo/route projection, ETA computation, S1
  clean/dedupe, the signal-crossing fix, stress mode, and S3
  signal-decision/release/fail-safe logic, `pytest`.


## Run it locally

```bash
cd green_corridor
python3 -m pip install -r requirements.txt
python3 -m main
```

Then open http://localhost:8000. Use the control buttons to start the
ambulance, toggle the corridor on/off, cut the ambulance feed (watch signals
release), send it off-route, toggle stress mode, or run the
baseline-vs-corridor comparison.

**Picking a custom route:** `POST /api/route` with a `source` and
`destination` lat/lng writes them to `route_config.json` and restarts the
process, which re-fetches that route from OSRM on startup in place of the
default Bengaluru corridor. That file is gitignored on purpose — it's
generated local state, not source, so a fresh clone always starts from the
known default route rather than whatever was last picked on someone else's
machine. Picking a route still works for anyone running the app; it just
isn't persisted into git.


## Running on Condense

Three pieces, each a separate Condense Application, all from one Docker
image (`RUN_TARGET` env var picks which script runs):

![What runs on Condense](diagrams/condense_pipeline.svg)

| App | Script | What it does |
| --- | --- | --- |
| Producer | `kafka_producer.py` | Publishes simulated ambulance + car GPS (real road-following points) to Kafka. Replaces Condense's built-in Telematics Data Simulator, which teleports vehicles to random points worldwide instead of along our route. |
| Custom Transform | `condense_bridge.py` | Consumes ambulance/car topics, runs signal-preemption decisions and the real route-aware `decide_alert` from `stages/s4_vehicle.py`, ticks each signal's phase clock, republishes signal state/alerts/metrics. |
| HTTPs Exposure | `condense_frontend.py` | FastAPI + WebSocket gateway serving the live dashboard, bound to Condense's `portNumber`. |

Required env vars (shared across all three): `KAFKA_BOOTSTRAP_SERVERS`,
`KAFKA_USERNAME`, `KAFKA_PASSWORD`, `AMBULANCE_TOPIC`, `CARS_TOPIC`.
`condense_bridge.py` additionally needs `OUTPUT_TOPIC`
(optional: `METRICS_INTERVAL_S`, default 10). `condense_frontend.py` reads
`OUTPUT_TOPIC` too, plus Condense's own `portNumber` (or `PORT` locally).
`kafka_producer.py` optionally takes `N_CARS` (default 15) and `TICK_S`
(default 1.0).


## Project layout

```
.
├── README.md
├── LICENSE
├── Dockerfile                      one image, RUN_TARGET picks the Condense app
├── docker-entrypoint.sh            cd's into green_corridor/, execs RUN_TARGET
├── .dockerignore
├── .gitignore
├── .github/
│   └── workflows/
│       └── docker-build.yml        CI: builds + pushes the image to Docker Hub
├── diagrams/                       architecture SVGs used in this README + the deck
│   ├── architecture_overview.svg
│   ├── condense_pipeline.svg
│   ├── local_vs_condense.svg
│   └── signal_decision_flow.svg
└── green_corridor/
    ├── __init__.py
    ├── requirements.txt
    ├── main.py                     local single-process runner (sim + S1-S5 + gateway)
    ├── kafka_input_bridge.py       feeds main.py's pipeline from a real Kafka topic
    ├── kafka_producer.py           Condense app: publishes simulated vehicle GPS
    ├── condense_bridge.py          Condense app: signal + alert decisions over Kafka
    ├── condense_frontend.py        Condense app: dashboard gateway fed by real Kafka
    │
    ├── core/                       pure, transport-agnostic building blocks
    │   ├── __init__.py
    │   ├── bus.py                  in-memory pub/sub topic bus (local mode)
    │   ├── kafka_bus.py            real-Kafka Bus implementation — groundwork, untested, not wired in
    │   ├── geo.py                  haversine distance, polyline projection, heading math
    │   └── route_data.py           the Bengaluru corridor polyline + 12 signal positions
    │
    ├── stages/                     S1-S5 decision logic — plain functions, no transport code
    │   ├── __init__.py
    │   ├── s1_clean.py             dedupe, reorder/stale/GPS-jump filtering
    │   ├── s2_progress.py          ambulance route progress + ETA
    │   ├── s3_signal.py            signal decisions (hold/extend/request/cannot-clear) + fail-safe release
    │   ├── s4_vehicle.py           which nearby cars get a "move over" alert
    │   └── s5_metrics.py           latency + outcome counters
    │
    ├── sim/                        the simulated world (local mode only)
    │   ├── __init__.py
    │   ├── simulator.py            ambulance + background cars + 12 signals, GPS noise
    │   └── signal_controller.py    the signal's own "physics" — phase clock, can refuse a command
    │
    ├── gateway/                    FastAPI app for the local all-in-one dashboard
    │   ├── __init__.py
    │   └── app.py                  WebSocket fan-out of bus topics + REST controls
    │
    ├── frontend/
    │   └── index.html              the dashboard — Leaflet map, legend, alert/decision log
    │
    └── tests/                      pytest suite (45 tests)
        ├── __init__.py
        ├── test_geo.py             haversine + route projection math
        ├── test_eta.py             ETA computation
        ├── test_s1_clean.py        dedupe/reorder/GPS-jump filtering
        ├── test_release_logic.py   S3 signal decisions + release/fail-safe
        ├── test_signal_controller.py   signal phase clock behaviour
        ├── test_signal_crossing.py     regression: signal detection can't be strided over
        ├── test_car_following.py   background cars don't rear-end each other
        ├── test_lanes.py           lane/shoulder geometry
        ├── test_lateral_offset.py  the "move aside" visual nudge on an alerted car
        ├── test_side_streets.py    alerts don't fire for cars on a different road
        ├── test_false_alerts.py    S4's own false-alert self-check stays at zero
        ├── test_metrics_rejects.py S5 latency/outcome counters
        └── test_stress_mode.py     100-car stress mode swaps car count correctly
```
