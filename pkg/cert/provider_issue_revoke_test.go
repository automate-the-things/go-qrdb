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

package cert

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// ---------------------------------------------------------------------------
// mapProviderError — every cakey error
// ---------------------------------------------------------------------------

// TestMapProviderError_Translates verifies that every cakey package error
// mapProviderError understands is translated to its pkg/cert equivalent,
// which is what lets CertProvider's callers see only this package's error
// vocabulary regardless of which cakey.Provider signed (the built-in
// software one or an injected HSM/TPM/KMS adapter).
func TestMapProviderError_Translates(t *testing.T) {
	underlying := errors.New("injected")

	t.Run("barrier sealed", func(t *testing.T) {
		var want *BarrierSealedError
		if err := mapProviderError(&cakey.BarrierSealedError{}); !errors.As(err, &want) {
			t.Fatalf("mapProviderError(*cakey.BarrierSealedError) = %T, want *BarrierSealedError", err)
		}
	})
	t.Run("not initialized", func(t *testing.T) {
		var want *CAKeyNotAvailableError
		if err := mapProviderError(&cakey.NotInitializedError{}); !errors.As(err, &want) {
			t.Fatalf("mapProviderError(*cakey.NotInitializedError) = %T, want *CAKeyNotAvailableError", err)
		}
	})
	t.Run("store error", func(t *testing.T) {
		var want *StoreError
		err := mapProviderError(&cakey.StoreError{Op: "get", Detail: "d", Err: underlying})
		if !errors.As(err, &want) {
			t.Fatalf("mapProviderError(*cakey.StoreError) = %T, want *StoreError", err)
		}
		if want.Op != "get" || want.Detail != "d" || !errors.Is(want.Err, underlying) {
			t.Errorf("StoreError fields not preserved: %+v", want)
		}
	})
	t.Run("generate error", func(t *testing.T) {
		var want *CertGenerateError
		err := mapProviderError(&cakey.GenerateError{Err: underlying})
		if !errors.As(err, &want) {
			t.Fatalf("mapProviderError(*cakey.GenerateError) = %T, want *CertGenerateError", err)
		}
		if !errors.Is(want.Err, underlying) {
			t.Errorf("GenerateError.Err not preserved: %+v", want)
		}
	})
	t.Run("unrecognised error", func(t *testing.T) {
		var want *CertGenerateError
		if err := mapProviderError(underlying); !errors.As(err, &want) {
			t.Fatalf("mapProviderError(unrecognised) = %T, want *CertGenerateError", err)
		}
	})
}

// ---------------------------------------------------------------------------
// GenerateClientCert — store error persisting the cert record
// ---------------------------------------------------------------------------

// TestGenerateClientCert_PutRecordError exercises the branch where the
// Put call for the cert record fails after the certificate has been created.
func TestGenerateClientCert_PutRecordError(t *testing.T) {
	p, _, _ := initializeProvider(t)

	// Replace the KV store with one that fails on Put so the record cannot
	// be persisted.
	p.kvStore = &errorKVStore{err: errors.New("disk full")}

	req := &testRequest{Username: "record-fail-user", TenantID: "system"}
	_, err := generateForTest(context.Background(), p, req)
	if err == nil {
		t.Fatal("expected error when persisting cert record fails")
	}
	var se *StoreError
	if !errors.As(err, &se) {
		t.Fatalf("expected *StoreError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// RevokeCert — scan store error
// ---------------------------------------------------------------------------

// TestRevokeCert_ScanError exercises the branch where the Scan call
// during RevokeCert returns an error.
func TestRevokeCert_ScanError(t *testing.T) {
	p, _, _ := initializeProvider(t)
	ctx := context.Background()

	// Put a valid revocation marker so the Put call succeeds.
	// Then replace the KV store with one that fails on Scan.
	p.kvStore = &putSucceedsScanFailsKVStore{inner: p.kvStore, scanErr: errors.New("scan error")}

	_, err := p.RevokeCert(ctx, "some-serial")
	if err == nil {
		t.Fatal("expected error when Scan fails during RevokeCert")
	}
	var se *StoreError
	if !errors.As(err, &se) {
		t.Fatalf("expected *StoreError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// generateSerial — positive and distinct serials
// ---------------------------------------------------------------------------

// TestGenerateSerial_Success verifies that generateSerial returns a
// non-nil, positive integer each time it is called.
func TestGenerateSerial_Success(t *testing.T) {
	for i := 0; i < 5; i++ {
		serial, err := generateSerial()
		if err != nil {
			t.Fatalf("generateSerial #%d: %v", i, err)
		}
		if serial == nil {
			t.Fatal("generateSerial returned nil serial")
		}
		if serial.Sign() <= 0 {
			t.Errorf("expected positive serial, got %v", serial)
		}
	}
}

// TestGenerateSerial_Unique verifies that two successive calls produce
// different values (collision probability is negligible for 128-bit numbers).
func TestGenerateSerial_Unique(t *testing.T) {
	s1, err := generateSerial()
	if err != nil {
		t.Fatalf("first generateSerial: %v", err)
	}
	s2, err := generateSerial()
	if err != nil {
		t.Fatalf("second generateSerial: %v", err)
	}
	if s1.Cmp(s2) == 0 {
		t.Error("expected different serial numbers")
	}
}

// ---------------------------------------------------------------------------
// validateIssueRequest — nil request
// ---------------------------------------------------------------------------

// TestValidateIssueRequest_NilRequest checks that a nil request
// is refused with a ValidationError on the request field.
func TestValidateIssueRequest_NilRequest(t *testing.T) {
	err := validateIssueRequest(nil)
	if err == nil {
		t.Fatal("expected error for nil request")
	}
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T", err)
	}
	if ve.Field != "request" {
		t.Errorf("Field: got %q, want %q", ve.Field, "request")
	}
}

// ---------------------------------------------------------------------------
// Helper types
// ---------------------------------------------------------------------------

// putSucceedsScanFailsKVStore wraps a KV store, allowing Put but injecting
// Scan errors.
type putSucceedsScanFailsKVStore struct {
	inner   kvstore.MultiGuardedBatchKVStore
	scanErr error
}

func (s *putSucceedsScanFailsKVStore) Put(ctx context.Context, key string, value []byte) error {
	return s.inner.Put(ctx, key, value)
}

func (s *putSucceedsScanFailsKVStore) Get(ctx context.Context, key string) ([]byte, error) {
	return s.inner.Get(ctx, key)
}

func (s *putSucceedsScanFailsKVStore) Delete(ctx context.Context, key string) error {
	return s.inner.Delete(ctx, key)
}

func (s *putSucceedsScanFailsKVStore) Scan(_ context.Context, _ string, _ func(string, []byte) error) error {
	return s.scanErr
}

func (s *putSucceedsScanFailsKVStore) List(ctx context.Context, prefix string) ([]string, error) {
	return s.inner.List(ctx, prefix)
}

func (s *putSucceedsScanFailsKVStore) Exists(ctx context.Context, key string) (bool, error) {
	return s.inner.Exists(ctx, key)
}

func (s *putSucceedsScanFailsKVStore) RegisterEntityIndexes(_ string, _ []kvstore.EntityIndex) error {
	return nil
}

func (s *putSucceedsScanFailsKVStore) QueryIndex(_ context.Context, _ string, _ []byte) ([][]byte, error) {
	return nil, nil
}

func (s *putSucceedsScanFailsKVStore) ScanIndex(_ context.Context, _ string, _, _ []byte) (map[string][][]byte, error) {
	return nil, nil
}

func (s *putSucceedsScanFailsKVStore) QueryCompoundIndex(_ context.Context, _ string, _ [][]byte) ([][]byte, error) {
	return nil, nil
}

func (s *putSucceedsScanFailsKVStore) ScanCompoundIndex(_ context.Context, _ string, _ [][]byte, _, _ []byte) (map[string][][]byte, error) {
	return nil, nil
}

func (s *putSucceedsScanFailsKVStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return s.inner.PutAllIfUnchanged(ctx, guardKey, guardValue, writes)
}

func (s *putSucceedsScanFailsKVStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return s.inner.PutAllIfAllUnchanged(ctx, guards, writes)
}

var _ kvstore.MultiGuardedBatchKVStore = (*putSucceedsScanFailsKVStore)(nil)
