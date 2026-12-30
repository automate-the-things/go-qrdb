//go:build qrdb_sql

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

package catalog

import (
	"math"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// formatVersionOf returns the row format version a table's rows, primary keys
// and index entries are written in. It is one version per table, never per
// row: a key carries no version byte, so a table holding keys of two versions
// could not be searched by date.
//
// Only service.TableLayoutNanoseconds selects the previous release's version.
// TableService hands out a definition of that layout only while the cluster
// feature featuregate.SQLDateMicroseconds is inactive.
func formatVersionOf(def *service.TableDef) byte {
	if def.Layout == service.TableLayoutNanoseconds {
		return rowFormatVersionNanoseconds
	}
	return rowFormatVersion
}

// The last whole second on each side of the epoch for which every fraction
// of a second fits a signed 64-bit count.
const (
	maxMicrosecondSeconds = math.MaxInt64/1_000_000 - 1
	maxNanosecondSeconds  = math.MaxInt64/1_000_000_000 - 1
)

// timeToStored returns the count a row, key or index entry of the given row
// format version stores for t: microseconds since the Unix epoch, or
// nanoseconds in the previous release's version. A fraction finer than a
// microsecond is cut toward the past, so a stored count never sorts after the
// value it was made from. A value the count cannot hold is refused.
func timeToStored(version byte, t time.Time) (int64, error) {
	limit := int64(maxMicrosecondSeconds)
	if version == rowFormatVersionNanoseconds {
		limit = maxNanosecondSeconds
	}
	if sec := t.Unix(); sec > limit || sec < -limit {
		return 0, &TimeOutOfRangeError{Value: t.UTC()}
	}
	if version == rowFormatVersionNanoseconds {
		return t.UnixNano(), nil
	}
	return t.UnixMicro(), nil
}

// timeFromStored reverses timeToStored.
func timeFromStored(version byte, n int64) time.Time {
	if version == rowFormatVersionNanoseconds {
		return time.Unix(0, n).UTC()
	}
	return time.UnixMicro(n).UTC()
}
