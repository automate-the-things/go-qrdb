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

// Internal tests for so_auth.go — runs in package auth so unexported
// symbols (verifyPIN, hashPIN, cryptoRandRead) are accessible.
package auth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// ---------------------------------------------------------------------------
// Minimal in-memory KV store (mirrors so_auth_test.go but in package auth)
// ---------------------------------------------------------------------------

type internalMemKV struct {
	mu     sync.RWMutex
	data   map[string][]byte
	getErr error // if non-nil, Get always returns this error
	putErr error // if non-nil, Put always returns this error
}

func newInternalMemKV() *internalMemKV {
	return &internalMemKV{data: make(map[string][]byte)}
}

func (m *internalMemKV) Put(_ context.Context, k string, v []byte) error {
	if m.putErr != nil {
		return m.putErr
	}
	m.mu.Lock()
	m.data[k] = append([]byte(nil), v...)
	m.mu.Unlock()
	return nil
}
func (m *internalMemKV) Get(_ context.Context, k string) ([]byte, error) {
	if m.getErr != nil {
		return nil, m.getErr
	}
	m.mu.RLock()
	v := m.data[k]
	m.mu.RUnlock()
	return v, nil
}
func (m *internalMemKV) PutIfAbsent(_ context.Context, k string, v []byte) (bool, error) {
	if m.putErr != nil {
		return false, m.putErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.data[k]; ok {
		return false, nil
	}
	m.data[k] = append([]byte(nil), v...)
	return true, nil
}
func (m *internalMemKV) CompareAndDelete(_ context.Context, k string, expected []byte) (bool, error) {
	if m.putErr != nil {
		return false, m.putErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.data[k]
	if !ok || !bytes.Equal(cur, expected) {
		return false, nil
	}
	delete(m.data, k)
	return true, nil
}
func (m *internalMemKV) CompareAndSwap(_ context.Context, k string, expected, next []byte) (bool, error) {
	if m.putErr != nil {
		return false, m.putErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.data[k]
	if !ok || !bytes.Equal(cur, expected) {
		return false, nil
	}
	m.data[k] = append([]byte(nil), next...)
	return true, nil
}
func (m *internalMemKV) Delete(_ context.Context, k string) error {
	m.mu.Lock()
	delete(m.data, k)
	m.mu.Unlock()
	return nil
}
func (m *internalMemKV) Scan(_ context.Context, prefix string, fn func(key string, value []byte) error) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for k, v := range m.data {
		if strings.HasPrefix(k, prefix) {
			if err := fn(k, v); err != nil {
				return err
			}
		}
	}
	return nil
}
func (m *internalMemKV) List(_ context.Context, prefix string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var keys []string
	for k := range m.data {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	return keys, nil
}
func (m *internalMemKV) Exists(_ context.Context, k string) (bool, error) {
	m.mu.RLock()
	_, ok := m.data[k]
	m.mu.RUnlock()
	return ok, nil
}
func (m *internalMemKV) RegisterEntityIndexes(_ string, _ []kvstore.EntityIndex) error { return nil }
func (m *internalMemKV) QueryIndex(_ context.Context, _ string, _ []byte) ([][]byte, error) {
	return nil, nil
}
func (m *internalMemKV) ScanIndex(_ context.Context, _ string, _, _ []byte) (map[string][][]byte, error) {
	return nil, nil
}
func (m *internalMemKV) QueryCompoundIndex(_ context.Context, _ string, _ [][]byte) ([][]byte, error) {
	return nil, nil
}
func (m *internalMemKV) ScanCompoundIndex(_ context.Context, _ string, _ [][]byte, _, _ []byte) (map[string][][]byte, error) {
	return nil, nil
}

// ---------------------------------------------------------------------------
// No-op audit logger (internal package variant)
// ---------------------------------------------------------------------------

type internalNoopAudit struct{}

func (n *internalNoopAudit) Emit(_ context.Context, _ audit.AuditEvent) error { return nil }
func (n *internalNoopAudit) Query(_ context.Context, _ audit.Filter) (*audit.Page, error) {
	return &audit.Page{}, nil
}
func (n *internalNoopAudit) Close() error { return nil }

// ---------------------------------------------------------------------------
// Helper
// ---------------------------------------------------------------------------

func newInternalSOAuth(t *testing.T, store *internalMemKV) *SOAuthenticator {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	a, err := NewSOAuthenticator(store, &internalNoopAudit{}, logger)
	if err != nil {
		t.Fatalf("NewSOAuthenticator: %v", err)
	}
	return a
}

// ---------------------------------------------------------------------------
// verifyPIN — internal function tests
// ---------------------------------------------------------------------------

func TestVerifyPIN_MalformedRecord(t *testing.T) {
	for _, record := range []string{"", "AB", "v1:argon2id", "v9:other:a=1:c2FsdA==:aGFzaA=="} {
		if err := verifyPIN([]byte("pin"), record); !errors.Is(err, ErrSOPINInvalid) {
			t.Errorf("verifyPIN(%q) = %v, want ErrSOPINInvalid", record, err)
		}
	}
}

func TestVerifyPIN_WrongPIN_PBKDF2(t *testing.T) {
	// Use FIPS mode to verify a PBKDF2 record.
	t.Setenv("GOFIPS140", "1")

	record, err := hashPIN([]byte("correct-pin"))
	if err != nil {
		t.Fatalf("hashPIN: %v", err)
	}
	// Wrong PIN against a PBKDF2 record.
	err = verifyPIN([]byte("wrong-pin"), record)
	if !errors.Is(err, ErrSOPINInvalid) {
		t.Fatalf("expected ErrSOPINInvalid for wrong PBKDF2 PIN, got %v", err)
	}
}

// A rotation without a tenant or a new PIN is refused, and a store that cannot
// be read is reported as that, not as a wrong PIN.
func TestSOPIN_RefusesEmptyRotationAndUnreadableStore(t *testing.T) {
	ctx := context.Background()
	store := newInternalMemKV()
	a := newInternalSOAuth(t, store)
	if err := a.RotateSOPIN(ctx, "", []byte("old"), []byte("new")); !errors.Is(err, ErrSOPINEmptyTenant) {
		t.Errorf("RotateSOPIN(no tenant) = %v, want ErrSOPINEmptyTenant", err)
	}
	if err := a.RotateSOPIN(ctx, "t1", []byte("old"), nil); !errors.Is(err, ErrSOPINEmptyPIN) {
		t.Errorf("RotateSOPIN(no new PIN) = %v, want ErrSOPINEmptyPIN", err)
	}
	store.getErr = errors.New("store down")
	for name, err := range map[string]error{
		"VerifySOPIN": a.VerifySOPIN(ctx, "t1", []byte("pin")),
		"RotateSOPIN": a.RotateSOPIN(ctx, "t1", []byte("old"), []byte("new")),
	} {
		if !errors.Is(err, store.getErr) || errors.Is(err, ErrSOPINInvalid) {
			t.Errorf("%s over an unreadable store = %v, want the store's error", name, err)
		}
	}
}

// ---------------------------------------------------------------------------
// hashPIN — cryptoRandRead failure branch
// ---------------------------------------------------------------------------

func TestHashPIN_RandReadError(t *testing.T) {
	origRead := cryptoRandRead
	defer func() { cryptoRandRead = origRead }()

	randErr := fmt.Errorf("injected random failure")
	cryptoRandRead = func(b []byte) (int, error) {
		return 0, randErr
	}

	_, err := hashPIN([]byte("any-pin"))
	if err == nil {
		t.Fatal("expected error when cryptoRandRead fails")
	}
	if !strings.Contains(err.Error(), "generate salt") {
		t.Errorf("expected 'generate salt' in error, got: %v", err)
	}
}

// ---------------------------------------------------------------------------
// SetSOPIN — store.Get error and store.Put error paths
// ---------------------------------------------------------------------------

func TestSetSOPIN_StoreGetError(t *testing.T) {
	store := newInternalMemKV()
	store.getErr = fmt.Errorf("injected get failure")
	a := newInternalSOAuth(t, store)

	err := a.SetSOPIN(context.Background(), "tenant-1", []byte("some-pin"))
	if err == nil {
		t.Fatal("expected error when store.Get fails")
	}
	if !strings.Contains(err.Error(), "store get") {
		t.Errorf("expected 'store get' in error, got: %v", err)
	}
}

func TestSetSOPIN_HashPINError(t *testing.T) {
	origRead := cryptoRandRead
	defer func() { cryptoRandRead = origRead }()

	cryptoRandRead = func(b []byte) (int, error) {
		return 0, fmt.Errorf("injected rand failure")
	}

	store := newInternalMemKV()
	a := newInternalSOAuth(t, store)

	err := a.SetSOPIN(context.Background(), "tenant-1", []byte("some-pin"))
	if err == nil {
		t.Fatal("expected error when hashPIN fails due to cryptoRandRead failure")
	}
}

func TestSetSOPIN_StorePutError(t *testing.T) {
	store := newInternalMemKV()
	a := newInternalSOAuth(t, store)

	// Pre-seed: we need Get to return nil (no existing PIN) but Put to fail.
	// We can't do both with a single flag, so use a custom approach:
	// Set putErr only — Get will return nil (no entry), then Put fails.
	store.putErr = fmt.Errorf("injected put failure")

	err := a.SetSOPIN(context.Background(), "tenant-1", []byte("some-pin"))
	if err == nil {
		t.Fatal("expected error when store.Put fails")
	}
	if !strings.Contains(err.Error(), "store put") {
		t.Errorf("expected 'store put' in error, got: %v", err)
	}
}

// ---------------------------------------------------------------------------
// RotateSOPIN — hashPIN error and store.Put error paths
// ---------------------------------------------------------------------------

func TestRotateSOPIN_HashPINError(t *testing.T) {
	store := newInternalMemKV()
	a := newInternalSOAuth(t, store)

	// First set the PIN normally.
	if err := a.SetSOPIN(context.Background(), "tenant-1", []byte("old-pin")); err != nil {
		t.Fatalf("SetSOPIN: %v", err)
	}

	// Now break the random source.
	origRead := cryptoRandRead
	defer func() { cryptoRandRead = origRead }()
	cryptoRandRead = func(b []byte) (int, error) {
		return 0, fmt.Errorf("injected rand failure")
	}

	err := a.RotateSOPIN(context.Background(), "tenant-1", []byte("old-pin"), []byte("new-pin"))
	if err == nil {
		t.Fatal("expected error when hashPIN fails during RotateSOPIN")
	}
}

func TestRotateSOPIN_StorePutError(t *testing.T) {
	store := newInternalMemKV()
	a := newInternalSOAuth(t, store)

	// Set PIN normally.
	if err := a.SetSOPIN(context.Background(), "tenant-1", []byte("old-pin")); err != nil {
		t.Fatalf("SetSOPIN: %v", err)
	}

	// Now inject Put failure — VerifySOPIN uses Get (ok), then RotateSOPIN calls Put.
	store.putErr = fmt.Errorf("injected put failure")

	err := a.RotateSOPIN(context.Background(), "tenant-1", []byte("old-pin"), []byte("new-pin"))
	if err == nil {
		t.Fatal("expected error when store.Put fails during RotateSOPIN")
	}
	if !strings.Contains(err.Error(), "store put") {
		t.Errorf("expected 'store put' in error, got: %v", err)
	}
}
