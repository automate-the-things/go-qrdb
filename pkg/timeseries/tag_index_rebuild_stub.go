//go:build !qrdb_ts

package timeseries

import (
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// RebuildTagIndex has nothing to rebuild when time-series support is not
// compiled in: no data point is ever written, so the tag index is empty.
func RebuildTagIndex(storage.Storage) error { return nil }
