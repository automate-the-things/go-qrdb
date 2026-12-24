//go:build !qrdb_ts

package server

// timeSeriesCompiled reports whether this build has the time-series engine;
// without it a home refuses every metric.
const timeSeriesCompiled = false
