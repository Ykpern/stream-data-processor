from collections import defaultdict

def aggregate(events, window=60):
    if window <= 0:
        raise ValueError('Positive window')
    groups = defaultdict(lambda: [0, 0])
    for e in events:
        w = e['timestamp'] // window * window
        groups[w][0] += 1
        groups[w][1] += e['value']
    return [{'start': k, 'count': v[0], 'mean': v[1] / v[0]} for k, v in sorted(groups.items())]
if __name__ == '__main__':
    print(aggregate([{'timestamp': 1, 'value': 10}, {'timestamp': 5, 'value': 20}, {'timestamp': 70, 'value': 30}]))
