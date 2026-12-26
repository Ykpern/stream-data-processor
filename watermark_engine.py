"""Event-time window aggregation with bounded lateness and deduplication."""

from collections import defaultdict

def analyze(data):
    width=data["window"]; lateness=data["allowed_lateness"]
    if width<=0 or lateness<0: raise ValueError("Invalid window")
    peak=None; windows=defaultdict(lambda:[0,0]); seen=set(); duplicate=late=0
    for row in data["events"]:
        if row["id"] in seen: duplicate+=1; continue
        seen.add(row["id"])
        stamp=row["timestamp"]
        if peak is not None and stamp<peak-lateness: late+=1; continue
        peak=stamp if peak is None else max(peak,stamp)
        key=(row["service"],stamp//width*width)
        windows[key][0]+=1; windows[key][1]+=row["value"]
    rows=[{"service":name,"window_start":start,"count":count,"sum":value,"mean":value/count}
          for (name,start),(count,value) in sorted(windows.items())]
    return {"windows":rows,"duplicates":duplicate,"late_events":late,
            "watermark":peak-lateness if peak is not None else None}
