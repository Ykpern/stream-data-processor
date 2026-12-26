from event_aggregation import aggregate
assert aggregate([{'timestamp': 0, 'value': 2}, {'timestamp': 3, 'value': 4}, {'timestamp': 10, 'value': 8}], 10) == [{'start': 0, 'count': 2, 'mean': 3.0}, {'start': 10, 'count': 1, 'mean': 8.0}]
print('Window tests passed')
