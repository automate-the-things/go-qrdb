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

package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// ScanAll passes on every record of a home, the internal ones a plain Scan
// leaves out included, and only those beneath the prefix.
func TestLocalHomeStore_ScanAllReadsInternalRecords(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	store := openHome(t, f.homes, f.addTenant(t, "acme")).Store().(*localHomeStore)

	want := map[string]string{"plain/1": "p", "__sys:databases/sales": "s", "__sys:databases0": "n"}
	var batch []kvstore.KV
	for i := range 1500 {
		key := fmt.Sprintf("user/%05d", i)
		want[key] = "u"
		batch = append(batch, kvstore.KV{Key: key, Value: []byte("u")})
	}
	for len(batch) > 0 {
		n := min(100, len(batch))
		if ok, err := store.PutAllIfAllUnchanged(ctx, nil, batch[:n]); err != nil || !ok {
			t.Fatalf("batch = %v, %v", ok, err)
		}
		batch = batch[n:]
	}
	for _, key := range []string{"plain/1", "__sys:databases/sales", "__sys:databases0"} {
		if err := store.Put(ctx, key, []byte(want[key])); err != nil {
			t.Fatal(err)
		}
	}

	scan := func(prefix string, all bool) map[string]string {
		t.Helper()
		got := map[string]string{}
		read := store.Scan
		if all {
			read = store.ScanAll
		}
		if err := read(ctx, prefix, func(key string, value []byte) error {
			got[key] = string(value)
			return nil
		}); err != nil {
			t.Fatalf("scan of %q: %v", prefix, err)
		}
		return got
	}
	if _, ok := scan("", false)["__sys:databases/sales"]; ok {
		t.Fatal("Scan passes on internal records: this test no longer shows what ScanAll adds")
	}
	got := scan("", true)
	if len(got) != len(want) {
		t.Fatalf("ScanAll read %d records; want %d", len(got), len(want))
	}
	for key, v := range want {
		if got[key] != v {
			t.Fatalf("ScanAll %s = %q; want %q", key, got[key], v)
		}
	}
	if got := scan("__sys:databases/", true); len(got) != 1 || got["__sys:databases/sales"] != "s" {
		t.Fatalf("ScanAll beneath __sys:databases/ = %v; want sales only", got)
	}
}

func TestLocalHomeStore_ScanAllReportsErrors(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	store := openHome(t, f.homes, f.addTenant(t, "acme")).Store().(*localHomeStore)
	for _, key := range []string{"a", "b"} {
		if err := store.Put(ctx, key, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	boom := errors.New("stop")
	calls := 0
	err := store.ScanAll(ctx, "", func(string, []byte) error { calls++; return boom })
	if !errors.Is(err, boom) || calls != 1 {
		t.Fatalf("ScanAll = %v after %d calls; want %v after 1", err, calls, boom)
	}
	if err := f.homes.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.ScanAll(ctx, "", func(string, []byte) error { return nil }); err == nil {
		t.Fatal("ScanAll of a closed home reported success")
	}
}
