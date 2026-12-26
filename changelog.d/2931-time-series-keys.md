Changed:

- **Time-series points are stored under new keys, and older points are not converted (#2931).** After the upgrade, queries and aggregates do not return points written before it, and deletes and retention do not remove them; they go when their database is dropped. To keep them, query them before the upgrade and write them again afterwards. In a cluster the change happens once every member supports the `timeseries-compound-keys` feature.
