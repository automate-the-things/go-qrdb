// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package timeseries

// This file carries NO build constraint, unlike storage.go and service.go,
// which are behind "qrdb_ts". The key layout is a contract two other packages
// name unconditionally -- pkg/service's internal-key guard and the database
// teardown that reclaims a dropped database's series -- and both compile in
// every tag combination. Declaring these beside the engine would delete them
// from the default build and take those callers with them, so the constants
// live here and storage.go references them (the build-constraint superset
// rule: move the shared symbol up, never push the constraint down).

// The time-series key prefixes are EXPORTED because two other packages must
// name the same byte ranges and neither can be allowed to drift from them:
// pkg/service's internal-key guard, which keeps them out of user
// enumerations, and the database teardown that reclaims a dropped database's
// series. Both reference these constants rather than repeating the literals,
// so the layout has exactly one declaration.
//
// Note which of the four carry the metric name, because that is what makes a
// key attributable to a database: points, the metric index and the retention
// record all embed the metric, while KeyPrefixTagIndex is keyed by tag
// key:value alone and is therefore shared by every metric in every database.
const (
	// KeyPrefixPoints is the namespace prefix for all time-series data point
	// keys. After it come the members of the compound encoder
	// (index.EncodeCompoundValue): the metric as a string, the timestamp as
	// a fixed-width value, then each tag in key order as two strings. The
	// metric is escaped only where it holds a zero byte, so
	// KeyPrefixPoints + "<tenant>/<db>/" still starts every point key of a
	// database.
	KeyPrefixPoints = "ts:"

	// KeyPrefixMetricIndex is the namespace prefix for the metric name index:
	// KeyPrefixMetricIndex + metric.
	KeyPrefixMetricIndex = "idx:metric:"

	// KeyPrefixTagIndex is the namespace prefix for tag key:value indexes:
	// KeyPrefixTagIndex, then the tag key and the tag value as two strings of
	// the compound encoder. It carries no metric, so no database owns it.
	KeyPrefixTagIndex = "idx:tag:"

	// KeyPrefixRetention is the namespace prefix for retention policy
	// storage: KeyPrefixRetention + metric.
	KeyPrefixRetention = "retention:"
)

// KeyLayoutRecord is the key whose presence says that the store has left the
// previous release's keys. It is stored with the first command that uses the
// compound keys. It lies in the 0x00 namespace the state machines reserve for
// their own records, so no client can write, read or delete it, and it is
// replicated: a snapshot carries it and the replica hash covers it.
const KeyLayoutRecord = "\x00qrdb.timeseries/layout"

// IsLayoutRecord reports whether k is KeyLayoutRecord.
func IsLayoutRecord(k []byte) bool { return string(k) == KeyLayoutRecord }
