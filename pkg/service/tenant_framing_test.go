package service

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// mustEncodeTenantBundle encodes b, failing the test on a framing refusal.
func mustEncodeTenantBundle(t *testing.T, b *TenantBundle) []byte {
	t.Helper()
	out, err := EncodeTenantBundle(b)
	if err != nil {
		t.Fatalf("EncodeTenantBundle: %v", err)
	}
	return out
}

// withFieldLimit lowers the length-prefix limit for one test, so the
// refusal is checked without a 4 GiB field.
func withFieldLimit(t *testing.T, limit uint64) {
	t.Helper()
	old := maxLenPrefixedField
	maxLenPrefixedField = limit
	t.Cleanup(func() { maxLenPrefixedField = old })
}

func TestEncodeTenantBundle_RefusesFieldOverTheLimit(t *testing.T) {
	withFieldLimit(t, 8)
	at := &TenantBundle{BundleID: "b", TenantID: "t", Databases: []tenantBundleEntry{{Name: "db", Stored: make([]byte, 8)}}}
	if _, err := EncodeTenantBundle(at); err != nil {
		t.Fatalf("EncodeTenantBundle at the limit: %v", err)
	}
	over := &TenantBundle{BundleID: "b", TenantID: "t", Databases: []tenantBundleEntry{{Name: "db", Stored: make([]byte, 9)}}}
	_, err := EncodeTenantBundle(over)
	var tooLarge *LenPrefixedFieldTooLargeError
	if !errors.As(err, &tooLarge) || tooLarge.Size != 9 {
		t.Fatalf("err = %v, want *LenPrefixedFieldTooLargeError(9)", err)
	}
	manifest := &TenantBundle{BundleID: "b", SealedManifest: make([]byte, 9)}
	if _, err := EncodeTenantBundle(manifest); !errors.As(err, &tooLarge) {
		t.Fatalf("err = %v, want *LenPrefixedFieldTooLargeError for the manifest", err)
	}
}

func TestEncodeTenantDatabaseSnapshot_RefusesFieldOverTheLimit(t *testing.T) {
	withFieldLimit(t, 64)
	if _, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{}, []database.KeyValue{{Key: []byte("k"), Value: make([]byte, 64)}}); err != nil {
		t.Fatalf("encode at the limit: %v", err)
	}
	_, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{}, []database.KeyValue{{Key: []byte("k"), Value: make([]byte, 65)}})
	var tooLarge *LenPrefixedFieldTooLargeError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("err = %v, want *LenPrefixedFieldTooLargeError", err)
	}
}

func TestDecodeTenantBundle_LengthAtTheBoundary(t *testing.T) {
	b := &TenantBundle{FormatVersion: tenantBundleFormatVersion, BundleID: "b", TenantID: "t", Databases: []tenantBundleEntry{{Name: "db", Stored: []byte("xyz")}}}
	enc := mustEncodeTenantBundle(t, b)
	// The last field's prefix claims one byte more than remains.
	cut := enc[:len(enc)-1]
	var malformed *TenantBundleMalformedError
	if _, err := DecodeTenantBundle(cut); !errors.As(err, &malformed) {
		t.Fatalf("err = %v, want *TenantBundleMalformedError", err)
	}
	// A prefix of 0xFFFFFFFF never wraps the slice bounds.
	huge := append(append([]byte(nil), enc[:len(enc)-7]...), 0xFF, 0xFF, 0xFF, 0xFF, 'x', 'y', 'z')
	if _, err := DecodeTenantBundle(huge); !errors.As(err, &malformed) {
		t.Fatalf("err = %v, want *TenantBundleMalformedError", err)
	}
	got, err := DecodeTenantBundle(enc)
	if err != nil || len(got.Databases) != 1 || string(got.Databases[0].Stored) != "xyz" {
		t.Fatalf("DecodeTenantBundle = %+v, %v", got, err)
	}
}
