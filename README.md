# Stream Data Processor

Events may arrive late, out of order or more than once. This streaming exercise shows how event-time windows, a watermark and deduplication affect accepted aggregates.

[![Tests](https://github.com/Ykpern/stream-data-processor/actions/workflows/tests.yml/badge.svg)](https://github.com/Ykpern/stream-data-processor/actions/workflows/tests.yml)

## Start with a reproducible request

**Runtime:** Python 3.12; no external Python packages required.

```sh
git clone https://github.com/Ykpern/stream-data-processor.git
cd stream-data-processor
python report_cli.py --input examples/scenario.json --output report.json
```

The report prints to stdout; `--output` also saves JSON.

## Event time differs from arrival order

The workflow groups event values into fixed event-time windows and tracks duplicate and late records. The independent watermark engine remembers seen IDs, maintains the largest accepted timestamp, rejects entries older than allowed lateness and groups accepted values by service and window start.

The watermark follows the largest accepted timestamp minus allowed lateness. Track IDs separately from timestamp windows because a duplicate may otherwise satisfy the clock policy and corrupt an aggregation.

### Event-time window and watermark replay

The watermark engine handles each event once by ID; accepted timestamps advance the high-water mark and contribute to service-specific windows.

```mermaid
flowchart TD
    A["Window size, allowed lateness and events"] --> B["Read next event ID and timestamp"]
    B --> C{"ID already seen?"}
    C -->|Yes| D["Increment duplicate count"]
    C -->|No| E["Remember event ID"]
    E --> F{"Timestamp older than current watermark?"}
    F -->|Yes| G["Increment late count"]
    F -->|No| H["Advance maximum accepted timestamp"]
    H --> I["Calculate window start from event time"]
    I --> J["Update service window count and sum"]
    D --> K{"Events remain?"}
    G --> K
    J --> K
    K -->|Yes| B
    K -->|No| L["Calculate means and final watermark"]
```

## A duplicate and a late event after progress

The example advances from timestamp one to twelve and accepts another event within the allowed lateness. A repeated ID and an older event do not become additional accepted records. Three records pass and the watermark ends at nine.

`window` is the bucket width and `allowed_lateness` controls the tolerance; `events` contains ID, timestamp, value and service.

Fixture: [`examples/scenario.json`](examples/scenario.json). Fields — `window`: integer; `allowed_lateness`: integer; `events`: array (5 items; object).

- Core accepted events: `3` (`accepted`)
- Duplicate IDs: `1` (`engineering_analysis.duplicates`)
- Current event-time watermark: `9` (`engineering_analysis.watermark`)

## Local service and batch requests

[`server.py`](server.py) and [`dashboard/`](dashboard/) provide the local editor:

```sh
python server.py --port 8000
```

Open <http://127.0.0.1:8000>; edit, run and export JSON.

In another terminal, run the [client](client.py) or [batch runner](batch_runner.py):

```sh
python client.py --port 8000 --input examples/scenario.json --output report.json
python batch_runner.py examples/batch.json --workers 2
```

- Read: `GET /api/info`, `GET /api/scenario`
- Execute: `POST /api/run`, `POST /api/batch` (body: `{"items": [...], "workers": 2}`)
- Batch: ID + scenario per entry; 16 items, 4 workers maximum. Ordered results, isolated failures, successful-input SHA-256 fingerprints.

Raw HTTP request in PowerShell:

```powershell
curl.exe -s -H "Content-Type: application/json" --data-binary "@examples/scenario.json" http://127.0.0.1:8000/api/run
```

These interfaces bind to loopback for local experimentation.

## Regression and integration checks

[`test_watermark_engine.py`](test_watermark_engine.py) checks the sample invariants, including:

```python
self.assertEqual(report['duplicates'], 1)
self.assertEqual(report['late_events'], 1)
```

Commands in [GitHub Actions](.github/workflows/tests.yml):

```sh
python test_event_aggregation.py
python test_stream_replay.py
python test_server.py
python test_watermark_engine.py
python test_client.py
python test_batch_runner.py
```

## Implementation entry points

- [`event_aggregation.py`](event_aggregation.py) — Aggregate event-time windows. Code: `aggregate`.
- [`stream_replay.py`](stream_replay.py) — Window and rejection report (scenario orchestration). Code: `base_run`, `run`.
- [`watermark_engine.py`](watermark_engine.py) — Track watermark and duplicate IDs. Code: `analyze`.

## Exercise another request sequence

Add an event arriving after a newer timestamp and then repeat its ID; compare the late and duplicate counters.

## Deployment boundaries

No durable checkpoint, distributed broker or exactly-once stream processing is implemented; the example is an in-memory replay.
