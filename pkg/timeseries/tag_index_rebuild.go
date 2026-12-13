//go:build qrdb_ts

package timeseries

import (
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// RebuildTagIndex writes the tag index (KeyPrefixTagIndex + tagKey + ":" +
// tagValue) for every data point stored in stg, in one batch.
//
// The tag index carries no metric and no tenant prefix, so a backup unit
// cannot own it: a strict tenant's tag values would sit in whichever unit
// holds the index. A standalone backup therefore never carries the index,
// and a restore rebuilds it from the points it brought back, which each
// carry their own tags. Entries already present are rewritten unchanged.
func RebuildTagIndex(stg storage.Storage) (err error) {
	it := stg.NewIterator(&storage.IteratorOptions{
		LowerBound: []byte(KeyPrefixPoints),
		UpperBound: prefixEnd([]byte(KeyPrefixPoints)),
	})
	tags := make(map[string]struct{})
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		p, derr := decodeDataPoint(it.Value())
		if derr != nil {
			_ = it.Close()
			return derr
		}
		for k, v := range p.Tags {
			tags[k+":"+v] = struct{}{}
		}
	}
	if ierr := it.Error(); ierr != nil {
		_ = it.Close()
		return ierr
	}
	if cerr := it.Close(); cerr != nil {
		return cerr
	}
	if len(tags) == 0 {
		return nil
	}
	b := stg.Batch()
	defer func() {
		if cerr := b.Close(); err == nil {
			err = cerr
		}
	}()
	for kv := range tags {
		if serr := b.Set([]byte(KeyPrefixTagIndex+kv), []byte{1}); serr != nil {
			_ = b.Rollback()
			return &WriteError{Err: serr}
		}
	}
	return b.Commit()
}

// prefixEnd is the smallest key greater than every key carrying prefix.
func prefixEnd(prefix []byte) []byte {
	end := append([]byte(nil), prefix...)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}
