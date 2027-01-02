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
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

const (
	rosterFormat             = "holder-roster"
	rosterVersionConst       = "seal.rosterVersion"
	wrappedRootFormat        = "wrapped-root-key"
	wrappedRootVersionConst  = "seal.wrappedRootKeyVersion"
	goldenWrappedRootKeyPath = "system/root-key"
)

func decodeRosterValue(raw []byte) (*HolderRoster, error) {
	r, _, err := decodeRoster(raw)
	return r, err
}

// goldenRoster is the holder roster the roster and wrapped-root-key golden
// tests encode. Its distribution id and holder thumbprints are random when
// first generated, so once written it is read back from the fixture.
func goldenRoster(t *testing.T) *HolderRoster {
	return formatgolden.Value(t, rosterFormat, rosterVersion, "json", decodeRosterValue,
		func() *HolderRoster { return fixtureRoster(t, DomainUnseal) })
}

// TestHolderRosterGolden_Current guards the bytes of the holder roster (the
// JSON whose digest binds a share set) at rosterVersion.
func TestHolderRosterGolden_Current(t *testing.T) {
	raw, _, err := encodeRoster(goldenRoster(t))
	if err != nil {
		t.Fatalf("encodeRoster: %v", err)
	}
	formatgolden.Current(t, rosterFormat, rosterVersionConst, rosterVersion, "json", raw)
}

// TestHolderRosterGolden_Fixtures reads every checked-in roster fixture with
// current code.
func TestHolderRosterGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, rosterFormat) {
		r, _, err := decodeRoster(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, rosterFormat, rosterVersionConst, f, err)
		}
		formatgolden.Field(t, rosterFormat, rosterVersionConst, f, "Version", r.Version, f.Version)
		formatgolden.Field(t, rosterFormat, rosterVersionConst, f, "Domain", r.Domain, DomainUnseal)
		formatgolden.Field(t, rosterFormat, rosterVersionConst, f, "Threshold", r.Threshold, 2)
		formatgolden.Field(t, rosterFormat, rosterVersionConst, f, "Total", r.Total, 3)
		formatgolden.Field(t, rosterFormat, rosterVersionConst, f, "holders", len(r.Holders), 3)
		for i, h := range r.Holders {
			formatgolden.Field(t, rosterFormat, rosterVersionConst, f, "holder share index", h.ShareIndex, i+1)
		}
	}
}

func decodeWrappedRootKey(raw []byte) (*wrappedRootKey, error) {
	var w wrappedRootKey
	if err := json.Unmarshal(raw, &w); err != nil {
		return nil, err
	}
	return &w, nil
}

func goldenWrappedRootKey(t *testing.T) *wrappedRootKey {
	return formatgolden.Value(t, wrappedRootFormat, wrappedRootKeyVersion, "json", decodeWrappedRootKey,
		func() *wrappedRootKey {
			raw, _, err := encodeRoster(goldenRoster(t))
			if err != nil {
				t.Fatalf("encodeRoster: %v", err)
			}
			return &wrappedRootKey{
				Version:    wrappedRootKeyVersion,
				Header:     mustHex(t, headerHex),
				Nonce:      bytes.Repeat([]byte{0x11}, AlgAES256GCM.NonceSize()),
				Ciphertext: bytes.Repeat([]byte{0x22}, 48),
				Roster:     raw,
			}
		})
}

// TestWrappedRootKeyGolden_Current guards the bytes of the persisted wrapped
// root key envelope at wrappedRootKeyVersion.
func TestWrappedRootKeyGolden_Current(t *testing.T) {
	blob, err := json.Marshal(goldenWrappedRootKey(t))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	formatgolden.Current(t, wrappedRootFormat, wrappedRootVersionConst, wrappedRootKeyVersion, "json", blob)
}

// TestWrappedRootKeyGolden_Fixtures loads the checked-in wrapped root key
// fixtures through the barrier's own reader. Version 2 has no algorithm header
// and is not read.
func TestWrappedRootKeyGolden_Fixtures(t *testing.T) {
	ctx := context.Background()
	for _, f := range formatgolden.Fixtures(t, wrappedRootFormat) {
		if f.Version == 2 {
			continue // refused: TestWrappedRootKey_Version2Refused
		}
		store := NewMemoryBackend()
		b, err := NewStorageBarrier(testLogger(), store, BarrierConfig{RootKeyPath: goldenWrappedRootKeyPath}, testSoftwareStrategy(t))
		if err != nil {
			t.Fatalf("NewStorageBarrier: %v", err)
		}
		if err := store.Put(ctx, WrappedRootKeyPath(goldenWrappedRootKeyPath), f.Data); err != nil {
			t.Fatalf("Put: %v", err)
		}
		w, roster, _, err := b.loadWrapped(ctx, DomainUnseal)
		if err != nil {
			formatgolden.DecodeFailed(t, wrappedRootFormat, wrappedRootVersionConst, f, err)
		}
		formatgolden.Field(t, wrappedRootFormat, wrappedRootVersionConst, f, "Version", w.Version, f.Version)
		formatgolden.Field(t, wrappedRootFormat, wrappedRootVersionConst, f, "Header", hex.EncodeToString(w.Header), headerHex)
		formatgolden.Field(t, wrappedRootFormat, wrappedRootVersionConst, f, "nonce length", len(w.Nonce), AlgAES256GCM.NonceSize())
		formatgolden.Field(t, wrappedRootFormat, wrappedRootVersionConst, f, "ciphertext length", len(w.Ciphertext), 48)
		formatgolden.Field(t, wrappedRootFormat, wrappedRootVersionConst, f, "roster domain", roster.Domain, DomainUnseal)
		formatgolden.Field(t, wrappedRootFormat, wrappedRootVersionConst, f, "roster holders", len(roster.Holders), 3)
	}
}

const (
	sentinelFormat       = "format-sentinel"
	sentinelVersionConst = "seal.CurrentFormatVersion"
)

// TestFormatSentinelGolden_Current guards the bytes of the data directory's
// format sentinel at CurrentFormatVersion.
func TestFormatSentinelGolden_Current(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBackend()
	if err := WriteFormatSentinel(ctx, store); err != nil {
		t.Fatalf("WriteFormatSentinel: %v", err)
	}
	got, err := store.Get(ctx, SentinelKey)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	formatgolden.Current(t, sentinelFormat, sentinelVersionConst, uint64(CurrentFormatVersion), "bin", got)
}

// TestFormatSentinelGolden_Fixtures reads every checked-in sentinel fixture
// with current code.
func TestFormatSentinelGolden_Fixtures(t *testing.T) {
	ctx := context.Background()
	for _, f := range formatgolden.Fixtures(t, sentinelFormat) {
		store := NewMemoryBackend()
		if err := store.Put(ctx, SentinelKey, f.Data); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if err := ReadFormatSentinel(ctx, store); err != nil {
			formatgolden.DecodeFailed(t, sentinelFormat, sentinelVersionConst, f, err)
		}
		formatgolden.Field(t, sentinelFormat, sentinelVersionConst, f, "version", binary.LittleEndian.Uint32(f.Data), f.Version)
	}
}
