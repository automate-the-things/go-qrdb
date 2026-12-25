Fixed:

- **Time-series queries, deletes and retention stay inside one metric (#2931).** With metrics `disk` and `disk:0`, deleting `disk` or expiring its points also removed points of `disk:0`, and queries and aggregates of `disk` could include them. A delete without an end time now removes every point up to the largest timestamp on every replica; it used each replica's own clock. In a cluster, deletes and retention change once every member supports the `timeseries-metric-bounds` feature. Points already deleted are not restored.
