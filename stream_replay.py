"""Aggregate an out-of-order event stream into time windows, de-duplicate by event ID, track late arrivals and compare service-level aggregates."""
from event_aggregation import aggregate
from collections import defaultdict

def base_run(data):
    seen = set()
    events = []
    duplicates = 0
    late = 0
    watermark = None
    for event in data['events']:
        if event['id'] in seen:
            duplicates += 1
            continue
        seen.add(event['id'])
        t = event['timestamp']
        if watermark is not None and t < watermark - data.get('allowed_lateness', 0):
            late += 1
            continue
        watermark = t if watermark is None else max(watermark, t)
        events.append(event)
    services = defaultdict(list)
    for e in events:
        services[e['service']].append(e)
    return {'windows': aggregate(events, data['window']), 'services': {k: aggregate(v, data['window']) for k, v in services.items()}, 'accepted': len(events), 'duplicates': duplicates, 'late': late}


from watermark_engine import analyze as engineering_analysis
from window_processor import replay as checkpoint_replay

def run(data):
    """Execute core and independent engineering analyses on a shared scenario."""
    report = base_run(data)
    report={**report, "engineering_analysis": engineering_analysis(data)}
    if 'checkpoint_after' in data or 'finalize' in data:
        report['checkpointed_stream']=checkpoint_replay(data)
    return report
