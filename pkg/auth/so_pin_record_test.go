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

package auth_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"golang.org/x/crypto/argon2"
	"golang.org/x/crypto/pbkdf2"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/kdf"
)

func newRecordSOAuth(t *testing.T) *auth.SOAuthenticator {
	t.Helper()
	return recordSOAuthOver(t, kvstore.NewMemoryKVStore())
}

func recordSOAuthOver(t *testing.T, store kvstore.KVStore) *auth.SOAuthenticator {
	t.Helper()
	a, err := auth.NewSOAuthenticator(store, &soNoopAudit{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// recordWithParams returns record with its cost parameters replaced, by argon
// or pbkdf2 as its KDF needs.
func recordWithParams(record, argon, pbkdf2Params string) string {
	parts := strings.Split(record, ":")
	parts[2] = argon
	if parts[0]+":"+parts[1] == kdf.VersionPBKDF2SHA256 {
		parts[2] = pbkdf2Params
	}
	return strings.Join(parts, ":")
}

// A record derived with another KDF and other costs than this node's defaults
// verifies after a restart: both are read from the record.
func TestVerifySOPIN_NonDefaultKDFReadsBackAfterRestart(t *testing.T) {
	ctx := context.Background()
	const pin = "so-pin-1357" // VerifySOPIN wipes the slice it is given
	for name, h := range map[string]kdf.Hasher{
		"argon2id": kdf.NewArgon2idHasherWithParams(4, 96*1024, 5, 48),
		"pbkdf2":   kdf.NewPBKDF2SHA256HasherWithParams(600_001, 48),
	} {
		t.Run(name, func(t *testing.T) {
			record, err := h.Hash([]byte(pin))
			if err != nil {
				t.Fatalf("Hash: %v", err)
			}
			store := kvstore.NewMemoryKVStore()
			if err := recordSOAuthOver(t, store).CommitSOPINRecord(ctx, "t1", record); err != nil {
				t.Fatalf("CommitSOPINRecord: %v", err)
			}
			restarted := recordSOAuthOver(t, store)
			if err := restarted.VerifySOPIN(ctx, "t1", []byte(pin)); err != nil {
				t.Fatalf("VerifySOPIN after restart: %v", err)
			}
			if err := restarted.VerifySOPIN(ctx, "t1", []byte("wrong")); !errors.Is(err, auth.ErrSOPINInvalid) {
				t.Fatalf("VerifySOPIN(wrong PIN) = %v, want ErrSOPINInvalid", err)
			}
		})
	}
}

// firstFormRecords returns, for each KDF of the first record form, a record of
// pin that names the KDF and not its costs, derived at the costs that form
// always used.
func firstFormRecords(pin string) map[string]string {
	salt := []byte("0123456789abcdef0123456789abcdef")
	records := make(map[string]string)
	for tag, hash := range map[string][]byte{
		"A": argon2.IDKey([]byte(pin), salt, 3, 64*1024, 4, 32),
		"P": pbkdf2.Key([]byte(pin), salt, 600_000, 32, sha256.New),
	} {
		records[tag] = tag + ":" + hex.EncodeToString(salt) + ":" + hex.EncodeToString(hash)
	}
	return records
}

// A stored record of the first form is refused, even for the right PIN.
func TestVerifySOPIN_RefusesFirstFormRecord(t *testing.T) {
	ctx := context.Background()
	const pin = "so-pin-1357" // VerifySOPIN wipes the slice it is given
	for tag, record := range firstFormRecords(pin) {
		t.Run(tag, func(t *testing.T) {
			store := kvstore.NewMemoryKVStore()
			if err := store.Put(ctx, "__sys:so-pin-commit/t1", []byte(record)); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if err := recordSOAuthOver(t, store).VerifySOPIN(ctx, "t1", []byte(pin)); !errors.Is(err, auth.ErrSOPINInvalid) {
				t.Fatalf("VerifySOPIN = %v, want ErrSOPINInvalid", err)
			}
		})
	}
}

// A record of the first form is not committed.
func TestCommitSOPINRecord_RefusesFirstFormRecord(t *testing.T) {
	ctx := context.Background()
	for tag, record := range firstFormRecords("so-pin-1357") {
		t.Run(tag, func(t *testing.T) {
			a := newRecordSOAuth(t)
			if err := a.CommitSOPINRecord(ctx, "t1", record); !errors.Is(err, auth.ErrSOPINInvalid) {
				t.Fatalf("CommitSOPINRecord = %v, want ErrSOPINInvalid", err)
			}
			if committed, err := a.SOPINCommitted(ctx, "t1"); err != nil || committed {
				t.Fatalf("SOPINCommitted = %v, %v; want false", committed, err)
			}
		})
	}
}

// A PIN hashed on one node and committed as a record on another verifies
// exactly as one SetSOPIN committed.
func TestCommitSOPINRecord_VerifiesTheHashedPIN(t *testing.T) {
	ctx := context.Background()
	record, err := auth.HashSOPIN([]byte("so-pin-1357"))
	if err != nil {
		t.Fatalf("HashSOPIN: %v", err)
	}
	if strings.Contains(record, "so-pin-1357") {
		t.Fatal("the record carries the PIN")
	}
	a := newRecordSOAuth(t)
	if err := a.CommitSOPINRecord(ctx, "system", record); err != nil {
		t.Fatalf("CommitSOPINRecord: %v", err)
	}
	if err := a.VerifySOPIN(ctx, "system", []byte("so-pin-1357")); err != nil {
		t.Fatalf("VerifySOPIN(right PIN): %v", err)
	}
	if err := a.VerifySOPIN(ctx, "system", []byte("wrong")); err == nil {
		t.Fatal("VerifySOPIN(wrong PIN) = nil")
	}
	if err := a.CommitSOPINRecord(ctx, "system", record); !errors.Is(err, auth.ErrSOPINAlreadySet) {
		t.Fatalf("second commit = %v, want ErrSOPINAlreadySet", err)
	}
	if err := a.SetSOPIN(ctx, "system", []byte("other")); !errors.Is(err, auth.ErrSOPINAlreadySet) {
		t.Fatalf("SetSOPIN after a record commit = %v, want ErrSOPINAlreadySet", err)
	}
}

func TestCommitSOPINRecord_RefusesMalformedRecords(t *testing.T) {
	good, err := auth.HashSOPIN([]byte("pin"))
	if err != nil {
		t.Fatal(err)
	}
	for name, record := range map[string]string{
		"empty":       "",
		"plain PIN":   "so-pin-1357",
		"unknown KDF": strings.Replace(good, "v", "w", 1),
		"bad base64":  good[:len(good)-4] + "!!!!",
		"truncated":   good[:len(good)-1],
		"no colon":    strings.Replace(good, "k=32:", "k=32", 1),
		"zero cost":   recordWithParams(good, "t=0,m=65536,p=4,k=32", "i=0,k=32"),
		"weak cost":   recordWithParams(good, "t=1,m=8,p=1,k=32", "i=1,k=32"),
		"no cost":     recordWithParams(good, "", ""),
		"huge cost":   recordWithParams(good, "t=3,m=4294967295,p=4,k=32", "i=2000000000,k=32"),
	} {
		t.Run(name, func(t *testing.T) {
			if err := newRecordSOAuth(t).CommitSOPINRecord(context.Background(), "system", record); !errors.Is(err, auth.ErrSOPINInvalid) {
				t.Fatalf("CommitSOPINRecord(%s) = %v, want ErrSOPINInvalid", name, err)
			}
		})
	}
	if err := newRecordSOAuth(t).CommitSOPINRecord(context.Background(), "", good); !errors.Is(err, auth.ErrSOPINEmptyTenant) {
		t.Fatalf("empty tenant = %v", err)
	}
	if _, err := auth.HashSOPIN(nil); !errors.Is(err, auth.ErrSOPINEmptyPIN) {
		t.Fatalf("HashSOPIN(nil) = %v", err)
	}
}

func TestSOPINRecordMatches_ComparesTheCommittedRecord(t *testing.T) {
	ctx := context.Background()
	record, err := auth.HashSOPIN([]byte("so-pin-1357"))
	if err != nil {
		t.Fatalf("HashSOPIN: %v", err)
	}
	other, err := auth.HashSOPIN([]byte("so-pin-1357"))
	if err != nil {
		t.Fatalf("HashSOPIN: %v", err)
	}
	a := newRecordSOAuth(t)
	if ok, err := a.SOPINRecordMatches(ctx, "system", record); err != nil || ok {
		t.Fatalf("SOPINRecordMatches(nothing committed) = %v, %v; want false", ok, err)
	}
	if err := a.CommitSOPINRecord(ctx, "system", record); err != nil {
		t.Fatalf("CommitSOPINRecord: %v", err)
	}
	if ok, err := a.SOPINRecordMatches(ctx, "system", record); err != nil || !ok {
		t.Fatalf("SOPINRecordMatches(committed record) = %v, %v; want true", ok, err)
	}
	// The same PIN under a fresh salt is a different record: only the
	// record this enrolment committed matches.
	if ok, err := a.SOPINRecordMatches(ctx, "system", other); err != nil || ok {
		t.Fatalf("SOPINRecordMatches(another record) = %v, %v; want false", ok, err)
	}
	if _, err := a.SOPINRecordMatches(ctx, "", record); !errors.Is(err, auth.ErrSOPINEmptyTenant) {
		t.Fatalf("SOPINRecordMatches(empty tenant) = %v, want ErrSOPINEmptyTenant", err)
	}
}
