# Stream Data Processor

[![Tests](https://github.com/Ykpern/stream-data-processor/actions/workflows/tests.yml/badge.svg)](https://github.com/Ykpern/stream-data-processor/actions/workflows/tests.yml)

Events may arrive late, out of order or more than once. This streaming exercise shows how event-time windows, a watermark and deduplication affect accepted aggregates.

## How it works

The workflow groups event values into fixed event-time windows and tracks duplicate and late records. The independent watermark engine remembers seen IDs, maintains the largest accepted timestamp, rejects entries older than allowed lateness and groups accepted values by service and window start.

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

## Getting started

**Requirements:** Python 3.12 (CI version). The repository has no third-party package installation step.

```sh
git clone https://github.com/Ykpern/stream-data-processor.git
cd stream-data-processor
```

Run the complete example without starting a server:

```sh
python report_cli.py --input examples/scenario.json --output report.json
```

For the interactive workbench, start the local service:

```sh
python server.py --port 8000
```

Visit <http://127.0.0.1:8000>. The page loads a sample scenario, lets you edit its JSON, sends it to the local workflow and displays the returned report. Use the export feature to save a JSON result.

## Input and sample results

`window` is the bucket width and `allowed_lateness` controls the tolerance; `events` contains ID, timestamp, value and service.

| Field | Shape in the fixture |
| --- | --- |
| `window` | integer |
| `allowed_lateness` | integer |
| `events` | array (5 items; object) |

The shipped input in `examples/scenario.json` is reproduced below.

```json
{
  "window": 10,
  "allowed_lateness": 3,
  "events": [
    {
      "id": "a",
      "timestamp": 1,
      "value": 2,
      "service": "api"
    },
    {
      "id": "b",
      "timestamp": 12,
      "value": 4,
      "service": "api"
    },
    {
      "id": "c",
      "timestamp": 10,
      "value": 6,
      "service": "db"
    },
    {
      "id": "a",
      "timestamp": 1,
      "value": 2,
      "service": "api"
    },
    {
      "id": "d",
      "timestamp": 2,
      "value": 9,
      "service": "api"
    }
  ]
}
```

### What to look for in the report

The values below come from an actual local run of the shipped fixture. Arrays and long objects are summarized where necessary; the full command output contains every field. Timings, random IDs or platform-dependent measurements can vary.

| Result field | Meaning | Sample result |
| --- | --- | --- |
| `accepted` | Core accepted events | `3` |
| `engineering_analysis.duplicates` | Duplicate IDs | `1` |
| `engineering_analysis.watermark` | Current event-time watermark | `9` |

The `engineering_analysis` section comes from `watermark_engine.py`. It uses the assumptions described in the implementation notes above.

### Experiment

Add an event arriving after a newer timestamp and then repeat its ID; compare the late and duplicate counters.

## Repository map

| File or directory | Responsibility |
| --- | --- |
| [`event_aggregation.py`](event_aggregation.py) | Aggregate event-time windows. |
| [`stream_replay.py`](stream_replay.py) | Parse the current scenario and assemble the primary and independent reports. |
| [`watermark_engine.py`](watermark_engine.py) | Track watermark and duplicate IDs. |
| [`examples/scenario.json`](examples/scenario.json) | Reproducible input used by the report and tests. |
| `report_cli.py` | Offline JSON entry point, validation and optional atomic report output. |
| `server.py` | Loopback HTTP API and static workbench assets. |
| `client.py` | Local HTTP client with JSON responses and structured errors. |
| `batch_runner.py` / `examples/batch.json` | Bounded concurrent execution and its runnable input. |
| `dashboard/` | HTML, CSS and JavaScript for the scenario editor and report view. |
| `test_*` | Standalone core tests plus scenario, analysis and integration verification. |
| `.github/workflows/tests.yml` | CI commands for the repository. |

## Local API and batch execution

The service listens on loopback; it is for development rather than public deployment. While the server is running, the Python client can execute the same scenario through HTTP:

```sh
python client.py --port 8000 --input examples/scenario.json --output report.json
```

| Method | Endpoint | Behavior |
| --- | --- | --- |
| `GET` | `/api/info` | Project title and request-size metadata. |
| `GET` | `/api/scenario` | Complete sample scenario. |
| `POST` | `/api/run` | Accept one JSON scenario and return its report. |
| `POST` | `/api/batch` | Accept `{ "items": [...], "workers": 2 }` and return ordered per-scenario results. |

Example of an equivalent request in PowerShell (with the server running):

```powershell
curl.exe -s -H "Content-Type: application/json" --data-binary "@examples/scenario.json" http://127.0.0.1:8000/api/run
```

Run several scenarios locally without HTTP:

```sh
python batch_runner.py examples/batch.json --workers 2
```

Each batch entry includes a unique ID and a scenario object. The batch runner accepts up to sixteen scenarios and four workers, preserves input order, isolates invalid entries and includes a SHA-256 fingerprint of each successful input. No report is written unless an output path is explicitly requested.

## Tests

The scenario and `watermark_engine.py` tests check sample-specific behavior, the merged report and preservation of the input. Server and client tests make real loopback HTTP requests; the batch tests cover bounded execution, order and failure isolation.

A regression check from [`test_watermark_engine.py`](test_watermark_engine.py) pins the following sample expectations (excerpt):

```python
self.assertEqual(report['duplicates'], 1)
self.assertEqual(report['late_events'], 1)
```

Run the same standalone test scripts configured in GitHub Actions:

```sh
python test_event_aggregation.py
python test_stream_replay.py
python test_server.py
python test_watermark_engine.py
python test_client.py
python test_batch_runner.py
```

## Scope and trade-offs

No durable checkpoint, distributed broker or exactly-once stream processing is implemented; the example is an in-memory replay.
