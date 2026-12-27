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

package seal

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
)

func TestWriteFormatSentinel_RejectsNilStore(t *testing.T) {
	if err := WriteFormatSentinel(context.Background(), nil); err == nil {
		t.Error("expected error for nil store")
	}
}

func TestReadFormatSentinel_RejectsNilStore(t *testing.T) {
	if err := ReadFormatSentinel(context.Background(), nil); err == nil {
		t.Error("expected error for nil store")
	}
}

func TestSentinel_RoundTripCurrentVersion(t *testing.T) {
	store := NewMemoryBackend()
	ctx := context.Background()
	if err := WriteFormatSentinel(ctx, store); err != nil {
		t.Fatalf("WriteFormatSentinel: %v", err)
	}
	if err := ReadFormatSentinel(ctx, store); err != nil {
		t.Errorf("ReadFormatSentinel after write: %v", err)
	}
}

func TestReadFormatSentinel_AbsentReturnsLegacy(t *testing.T) {
	store := NewMemoryBackend()
	err := ReadFormatSentinel(context.Background(), store)
	if !errors.Is(err, ErrLegacyDataDir) {
		t.Errorf("err = %v, want ErrLegacyDataDir", err)
	}
}

func TestReadFormatSentinel_FutureVersionReturnsTypedError(t *testing.T) {
	store := NewMemoryBackend()
	ctx := context.Background()
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], CurrentFormatVersion+1)
	if err := store.Put(ctx, SentinelKey, buf[:]); err != nil {
		t.Fatalf("Put: %v", err)
	}
	err := ReadFormatSentinel(ctx, store)
	var unsupported *UnsupportedFormatVersionError
	if !errors.As(err, &unsupported) {
		t.Fatalf("err = %v, want *UnsupportedFormatVersionError", err)
	}
	if unsupported.OnDisk != CurrentFormatVersion+1 {
		t.Errorf("OnDisk = %d, want %d", unsupported.OnDisk, CurrentFormatVersion+1)
	}
	if unsupported.Supported != CurrentFormatVersion {
		t.Errorf("Supported = %d, want %d", unsupported.Supported, CurrentFormatVersion)
	}
	if unsupported.Error() == "" {
		t.Error("Error() returned empty string")
	}
}

func TestReadFormatSentinel_MalformedLengthRejected(t *testing.T) {
	store := NewMemoryBackend()
	ctx := context.Background()
	if err := store.Put(ctx, SentinelKey, []byte{0x01}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	err := ReadFormatSentinel(ctx, store)
	if err == nil || errors.Is(err, ErrLegacyDataDir) {
		t.Errorf("err = %v, want non-legacy length error", err)
	}
}

func TestEnsureFormatSentinel_FirstBootEmptyWritesSentinel(t *testing.T) {
	store := NewMemoryBackend()
	ctx := context.Background()
	if err := EnsureFormatSentinel(ctx, store, true); err != nil {
		t.Fatalf("EnsureFormatSentinel first boot: %v", err)
	}
	if err := ReadFormatSentinel(ctx, store); err != nil {
		t.Errorf("ReadFormatSentinel after EnsureFormatSentinel: %v", err)
	}
}

func TestEnsureFormatSentinel_LegacyNonEmptyRefused(t *testing.T) {
	store := NewMemoryBackend()
	ctx := context.Background()
	// Pre-existing keys but no sentinel: simulates a pre-refactor data dir.
	if err := store.Put(ctx, "some-pre-existing-key", []byte("legacy")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	err := EnsureFormatSentinel(ctx, store, false)
	if !errors.Is(err, ErrLegacyDataDir) {
		t.Errorf("err = %v, want ErrLegacyDataDir", err)
	}
}

func TestEnsureFormatSentinel_PreviouslyInitializedSucceeds(t *testing.T) {
	store := NewMemoryBackend()
	ctx := context.Background()
	if err := WriteFormatSentinel(ctx, store); err != nil {
		t.Fatalf("WriteFormatSentinel: %v", err)
	}
	if err := EnsureFormatSentinel(ctx, store, false); err != nil {
		t.Errorf("EnsureFormatSentinel on initialized store: %v", err)
	}
}

func TestEnsureFormatSentinel_FutureVersionPropagates(t *testing.T) {
	store := NewMemoryBackend()
	ctx := context.Background()
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], CurrentFormatVersion+1)
	if err := store.Put(ctx, SentinelKey, buf[:]); err != nil {
		t.Fatalf("Put: %v", err)
	}
	err := EnsureFormatSentinel(ctx, store, false)
	var unsupported *UnsupportedFormatVersionError
	if !errors.As(err, &unsupported) {
		t.Errorf("err = %v, want *UnsupportedFormatVersionError", err)
	}
}

func TestErrLegacyDataDir_StaticMessage(t *testing.T) {
	if ErrLegacyDataDir.Error() == "" {
		t.Error("ErrLegacyDataDir has empty message")
	}
}
