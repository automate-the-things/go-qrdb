// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package auth_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// TestSOAuthenticator_KnownGoodSurvivesARestart: a tenant SO that verified
// its PIN is persisted as known-good in the authenticator's store, so a new
// authenticator over the same store -- a restart -- lets it through even
// once wrong PINs from many other principals have held the aggregate cap.
func TestSOAuthenticator_KnownGoodSurvivesARestart(t *testing.T) {
	store := newSOMemKV()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	first, err := auth.NewSOAuthenticator(store, &soNoopAudit{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	so := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "so", TenantID: "acme"})
	if err := first.SetSOPIN(so, "acme", auth.SealTestPIN(t, []byte("correct-horse-battery-staple"))); err != nil {
		t.Fatal(err)
	}
	if err := first.VerifySOPIN(so, "acme", auth.SealTestPIN(t, []byte("correct-horse-battery-staple"))); err != nil {
		t.Fatalf("the SO's first verification: %v", err)
	}

	restarted, err := auth.NewSOAuthenticator(store, &soNoopAudit{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < auth.SOPINAggregateFailures; i++ {
		other := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "user-" + string(rune('a'+i/auth.SOPINFreeFailures)), TenantID: "acme"})
		_ = restarted.VerifySOPIN(other, "acme", auth.SealTestPIN(t, []byte("wrong-pin-0000")))
	}
	var locked *auth.SOPINLockedError
	stranger := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "stranger", TenantID: "acme"})
	if err := restarted.VerifySOPIN(stranger, "acme", auth.SealTestPIN(t, []byte("correct-horse-battery-staple"))); !errors.As(err, &locked) {
		t.Fatalf("a principal never known good under the held cap = %v, want locked", err)
	}
	if err := restarted.VerifySOPIN(so, "acme", auth.SealTestPIN(t, []byte("correct-horse-battery-staple"))); err != nil {
		t.Fatalf("the persisted known-good SO after a restart = %v, want admitted", err)
	}
}

// TestSOAuthenticator_KnownGoodRecordNamesNoPrincipal: the tenant's persisted
// known-good record -- replicated through Raft with the rest of the system
// keyspace -- holds digests only: neither the SO's subject nor its principal
// id appears in it.
func TestSOAuthenticator_KnownGoodRecordNamesNoPrincipal(t *testing.T) {
	store := newSOMemKV()
	a, err := auth.NewSOAuthenticator(store, &soNoopAudit{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	so := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "officer-jane", TenantID: "acme"})
	if err := a.SetSOPIN(so, "acme", auth.SealTestPIN(t, []byte("correct-horse-battery-staple"))); err != nil {
		t.Fatal(err)
	}
	if err := a.VerifySOPIN(so, "acme", auth.SealTestPIN(t, []byte("correct-horse-battery-staple"))); err != nil {
		t.Fatal(err)
	}
	raw, _ := store.Get(context.Background(), "__sys:so-pin-known-good/acme")
	var digests []string
	if err := json.Unmarshal(raw, &digests); err != nil || len(digests) != 1 || len(digests[0]) != 64 {
		t.Fatalf("record = %q (%v), want one 64-hex digest", raw, err)
	}
	if strings.Contains(string(raw), "officer-jane") || strings.Contains(string(raw), "id:") {
		t.Fatalf("record %q names the principal", raw)
	}
}
