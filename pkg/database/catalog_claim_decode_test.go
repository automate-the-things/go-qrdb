package database

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// TestScanRootClaims_RejectsUndecodableClaims covers the root-claim scan
// refusing a claim it cannot decode and a claim in a state it does not know,
// each surfacing as a *CatalogReadError naming the offending key.
func TestScanRootClaims_RejectsUndecodableClaims(t *testing.T) {
	cases := map[string][]byte{
		"malformed json": []byte("{not json"),
		"unknown field":  []byte(`{"bogus":1}`),
		"unknown state":  []byte(`{"state":"limbo"}`),
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			cat, system := newTestCatalog(t, &isolatedHomes{homes: map[string]kvstore.KVStore{"iso": kvstoretest.NewGuardedMemoryStore()}})
			key := rootClaimKey("iso", "db-1", "db")
			if err := system.Put(ctx, key, raw); err != nil {
				t.Fatalf("Put claim: %v", err)
			}
			metas, err := cat.scanRootClaims(ctx, RootClaimKeyPrefix)
			var readErr *CatalogReadError
			if !errors.As(err, &readErr) {
				t.Fatalf("scanRootClaims = %v, %v; want *CatalogReadError", metas, err)
			}
			if readErr.Key != key {
				t.Fatalf("CatalogReadError.Key = %q, want %q", readErr.Key, key)
			}
		})
	}
}
