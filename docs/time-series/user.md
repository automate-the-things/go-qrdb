# Time Series — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Test reference: `make integration-test-time-series`; coverage row: `test/integration/COVERAGE.md` `[time-series](../../docs/time-series/)`.

Store metrics — a name, a value, a nanosecond timestamp, and some tags — and
query them back by time range, filtered by tag, raw or aggregated.

## Prerequisites

- A daemon built with time-series support. `make build` includes it by default
  (`WITH_QRDB_TS` defaults to `1`); `make build WITH_QRDB_TS=0` leaves it out.
  Check with `qrdb admin capabilities` — the `timeSeries` row must show as enabled.
- A reachable server, client certificates, an unsealed barrier, and the
  `timeseries:*` permissions for what you do.

By default `qrdb` talks to the local daemon over the Unix socket
(`--transport unix`). To reach a remote daemon over REST, pass the admin
address and your certificates:

```bash
qrdb --transport rest --server https://192.0.2.10:63002 \
     --ca-file ca.pem --cert-file client.pem --key-file client-key.pem \
     ts write --metric cpu.usage --value 0.42
```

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
Each `--tag` must look like `key=value`; an entry without `=` is ignored.

```bash
qrdb ts write --metric http.latency --value 0.031 \
     --tag host=web-01 --tag route=/api/v1/users --tag status=200
```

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
With `--interval 0` (or no `--interval`), all points fall into one bucket
stamped `0`. On `qrdb ts aggregate`, `percentile` is the 99th percentile.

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

Reach them through the SDK or the REST API on the admin port (`63002`). For
example, listing metrics:

```bash
curl --cert client.pem --key client-key.pem --cacert ca.pem \
     https://192.0.2.10:63002/ts/metrics
```

Setting a retention policy that keeps thirty days at hourly resolution:

```bash
curl --cert client.pem --key client-key.pem --cacert ca.pem \
     -X PUT https://192.0.2.10:63002/ts/series/cpu.usage/retention \
     -d '{"duration_ns":2592000000000000,
          "resolution_ns":3600000000000,"aggregation":"avg"}'
```

`aggregation` is a name: `avg`, `sum`, `min`, `max`, `count` or `percentile`.
`duration_ns` must be greater than zero.

Deleting a series, optionally bounded by a time range (`start_ns`, `end_ns`)
and tags (`tags=k=v,k=v`):

```bash
curl --cert client.pem --key client-key.pem --cacert ca.pem \
     -X DELETE "https://192.0.2.10:63002/ts/series/cpu.usage?tags=host=web-01"
```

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
leader-driven sweep runs once a minute and deletes points older than
`duration_ns`. **Downsampling is not applied yet**: a policy's
`resolution_ns`/`aggregation` are saved and returned but nothing replaces
an expired point with a downsampled one, so a policy that wanted to keep a
year at hourly resolution instead loses that year outright once
`duration_ns` passes — plan storage as if retention only deletes.

**A time-series REST call returns 501 "not implemented".** The daemon has no
time-series service registered. Confirm the build includes time series with
`qrdb admin capabilities`. Time series works on every backend — memory, file,
pebble and objstore.

**You deleted a series and more went than you expected.** `TSDeleteSeries` with
no time range deletes the whole series. Pass `start_ns`/`end_ns` to bound it.

**Time-series keys do not show up in `kv list`.** By design — `ts:`,
`idx:metric:`, `idx:tag:` and `retention:` are reserved internal prefixes, and
unlike some other reserved namespaces they get no enumeration escape at all.

**`qrdb ts` is not a command.** The binary was built with `WITH_QRDB_TS=0`.
Rebuild with `make build` and confirm with `qrdb admin capabilities`.
