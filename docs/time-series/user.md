# Time Series — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26
> Conflicts with this document are defects. Fix them here first.

Test reference: `make integration-test-time-series`; coverage row: `test/integration/COVERAGE.md` `[time-series](../../docs/time-series/)`.

Store metrics — a name, a value, a nanosecond timestamp, and some tags — and
query them back by time range, filtered by tag, raw or aggregated.

## Prerequisites

- A daemon built with time-series support: `make build WITH_QRDB_TS=1`.
  Check with `qrdb admin capabilities` — `timeSeries` must be listed.
- A reachable server, client certificates, an unsealed barrier, and the
  `timeseries:*` permissions for what you do.

**Everything is nanoseconds.** One second is `1000000000`; one hour is
`3600000000000`.

## First run

```bash
qrdb ts write --metric cpu.usage --value 0.42 --tag host=web-01

qrdb ts query --metric cpu.usage --start 0 --end 9223372036854775807 --desc --limit 10
```

You do not create a metric — writing to it creates it.

## Common tasks

**Tag your points so you can slice them later.** Tags are the dimensions.

```bash
qrdb ts write --metric http.latency --value 0.031 \
     --tag host=web-01 --tag route=/api/v1/users --tag status=200
```

**Use any characters in names.** `:` and `;` are ordinary characters in a
metric, a tag key and a tag value. `disk` and `disk:0` are two metrics:
querying, deleting or expiring one does not touch the other. Two points are the
same point only if the metric, the timestamp and every tag are equal; then the
later write replaces the earlier. A point whose metric and tags together are
longer than about 64 KiB is refused.

**Load a batch.**

```bash
cat > points.json <<'JSON'
[
  {"metric":"cpu.usage","value":0.42,"timestamp_ns":1755561600000000000,
   "tags":[{"key":"host","value":"web-01"}]},
  {"metric":"cpu.usage","value":0.51,"timestamp_ns":1755561660000000000,
   "tags":[{"key":"host","value":"web-01"}]}
]
JSON
qrdb ts write-batch --file points.json
```

**Query a window, filtered by tag.** The range includes both `--start` and
`--end`.

```bash
qrdb ts query --metric cpu.usage \
     --start 1755561600000000000 --end 1755565200000000000 \
     --tag host=web-01 --limit 1000 --output json
```

**Get hourly averages instead of raw points.** This is what you want for a
chart — it aggregates server side rather than shipping every point.

```bash
qrdb ts aggregate --metric cpu.usage \
     --start 1755561600000000000 --end 1755648000000000000 \
     --function avg --interval 3600000000000
```

Available functions: `avg`, `sum`, `min`, `max`, `count`, `percentile`.

**Compute a timestamp in your shell.**

```bash
NOW=$(date +%s%N)
HOUR_AGO=$(( NOW - 3600000000000 ))
qrdb ts query --metric cpu.usage --start "$HOUR_AGO" --end "$NOW"
```

## Things the CLI cannot do yet

Six capabilities exist on every API transport but have **no `qrdb ts` verb**:
grouping a query by tag (`TSRichQuery`), deleting a series
(`TSDeleteSeries`), reading and setting retention (`TSGetRetention`,
`TSSetRetention`), listing metrics (`TSListMetrics`), and the narrower-permission
single write (`TSWritePoint`).

Reach them through the SDK or the REST API. For example, listing metrics:

```bash
curl --cert client.pem --key client-key.pem --cacert ca.pem \
     https://db.example.com/ts/metrics
```

Setting a retention policy that keeps thirty days at hourly resolution:

```bash
curl --cert client.pem --key client-key.pem --cacert ca.pem \
     -X PUT https://db.example.com/ts/series/cpu.usage/retention \
     -d '{"duration_ns":2592000000000000,
          "resolution_ns":3600000000000,"aggregation":"avg"}'
```

`aggregation` is a name: `avg`, `sum`, `min`, `max`, `count` or `percentile`.

## Troubleshooting

**A query returns nothing and you are sure you wrote points.** Check the units.
`--start` and `--end` are nanoseconds; a second- or millisecond-based timestamp
lands so far in the past that nothing is in range. `date +%s%N` gives you
nanoseconds.

**Tag filtering returns nothing.** Tag matching is exact on both key and value.
`--tag host=web-01` does not match a point tagged `Host=web-01`.

**Queries got slow and storage is huge.** Almost always tag cardinality:
a tag whose values are unique per request (a request ID, a user ID, a
timestamp) creates a new series per point. Nothing stops you from doing this,
so it has to be a discipline. Keep tags to bounded dimensions.

**You want data older than N days deleted.** Set a retention policy's
`duration_ns`; there is no CLI verb yet, use the REST call above. A
leader-driven sweep deletes points older than `duration_ns` within about a
minute of them aging out. **Downsampling is not applied yet**: a policy's
`resolution_ns`/`aggregation` are saved and returned but nothing replaces
an expired point with a downsampled one, so a policy that wanted to keep a
year at hourly resolution instead loses that year outright once
`duration_ns` passes — plan storage as if retention only deletes.

**Time-series calls fail with "not configured".** Time series works on every
backend — memory, file, pebble and objstore — as long as the binary was built
with time-series support (`WITH_QRDB_TS=1`). Confirm with
`qrdb admin capabilities`.

**You deleted a series and more went than you expected.** `TSDeleteSeries` with
no time range deletes the whole series. Pass `start_ns`/`end_ns` to bound it.
Older versions also dropped a bound of 0 or below, so a delete of points before
1970 could remove the whole series. During a rolling upgrade, until
`timeseries-compound-keys` is active (see below), a delete needs an end and a
range on one side of 1970; any other is refused. Pass an `end_ns`, or wait.
Older versions also deleted points of metrics whose name continues after a `:`
(`disk:0` when you deleted `disk`), and so did retention. In a cluster this
stops once every node is upgraded and has logged `feature gate: feature
activated cluster-wide` or `feature gate: feature activation observed` for
`timeseries-compound-keys`. Points already deleted do not come back.

**Older points are gone after an upgrade.** A new version stores points under
new keys and does not convert the old ones. Points written before the change
are no longer returned by queries, and no delete or retention policy removes
them; they go when you drop their database. The change happens with the
first write, delete or retention run after the upgrade; in a cluster, with the
first one after `timeseries-compound-keys` is activated, as above. If you need the old
points, query them before you upgrade and write them again afterwards.

**Time-series keys do not show up in `kv list`.** By design — `ts:`,
`idx:metric:`, `idx:tag:` and `retention:` are reserved internal prefixes, and
unlike some other reserved namespaces they get no enumeration escape at all.

**`qrdb ts` is not a command.** The binary was built without
`WITH_QRDB_TS=1`. Confirm with `qrdb admin capabilities`.
