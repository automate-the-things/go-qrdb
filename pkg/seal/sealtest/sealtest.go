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

// Package sealtest holds helpers for tests that exercise seal.Credentials and
// the storage barrier.
//
// A credential's secret is protected memory (an enclave.Sealed), and
// production code never materializes it as a []byte: the strategy that needs
// the passphrase opens the enclave itself for exactly as long as the KDF runs.
// A test asserting what a handler or service PASSED DOWN has no such path — it
// captured a credential in a double and wants to compare its content — and
// that is the one reading this package exists for.
//
// It also holds in-memory custody doubles (Distributor, Verifier, Custody) for
// tests that need a working Shamir share-holder quorum; see custody.go. It is
// imported by tests only; a production import of it is a defect.
package sealtest

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// Plaintext opens the credential's secret and returns a heap copy of the
// material, or nil for a credential with no secret. The opened enclave is
// destroyed before returning; the copy is the test's to compare and forget.
// The credential itself is untouched and remains its owner's to destroy.
func Plaintext(tb testing.TB, creds seal.Credentials) []byte {
	tb.Helper()
	if creds.Secret == nil {
		return nil
	}
	opened, err := creds.Secret.Open(tb.Context())
	if err != nil {
		tb.Fatalf("sealtest: open credential secret: %v", err)
	}
	defer func() {
		if derr := opened.Destroy(); derr != nil {
			tb.Logf("sealtest: releasing the opened credential enclave reported a non-fatal problem: %v", derr)
		}
	}()
	// A COPY, taken under the borrow: the memory enclave's WithBytes passes a view of
	// the locked pages, and the Destroy above unmaps them on return.
	var b []byte
	if err := opened.WithBytes(func(view []byte) error {
		b = append([]byte(nil), view...)
		return nil
	}); err != nil {
		tb.Fatalf("sealtest: read credential secret: %v", err)
	}
	return b
}

// Snapshot is Plaintext for a test double that has no testing.TB in hand — a
// fake service or migrator recording what it was passed. A double must take
// the snapshot DURING the call: the caller owns the credential and destroys it
// when the call returns, so a captured seal.Credentials read afterwards is a
// dead enclave. It panics if the secret cannot be opened, which in a test is
// the right answer.
func Snapshot(creds seal.Credentials) []byte {
	if creds.Secret == nil {
		return nil
	}
	opened, err := creds.Secret.Open(context.Background())
	if err != nil {
		panic("sealtest: open credential secret: " + err.Error())
	}
	defer func() {
		if derr := opened.Destroy(); derr != nil {
			slog.Warn("sealtest: releasing the opened credential enclave reported a non-fatal problem",
				slog.String("error", derr.Error()))
		}
	}()
	var b []byte
	if err := opened.WithBytes(func(view []byte) error {
		b = append([]byte(nil), view...)
		return nil
	}); err != nil {
		panic("sealtest: read credential secret: " + err.Error())
	}
	return b
}

// UnsealedBarrier returns an initialized, unsealed *seal.StorageBarrier over an
// in-memory backend with a software strategy: a working key-encryption key
// for a test that needs at-rest encryption actually engaged, as
// atrest.New(barrier).Enabled() reports it.
func UnsealedBarrier(tb testing.TB) *seal.StorageBarrier {
	tb.Helper()
	const passphrase = "sealtest-unsealed-barrier"
	ctx := tb.Context()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(passphrase))
	if err != nil {
		tb.Fatalf("NewSoftwareStrategy: %v", err)
	}
	barrier, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)),
		seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "sealtest-root-key", DeploymentID: 1}, strategy)
	if err != nil {
		tb.Fatalf("NewStorageBarrier: %v", err)
	}
	creds := seal.MustCredentials(ctx, []byte(passphrase))
	if err := barrier.Initialize(ctx, creds); err != nil {
		tb.Fatalf("barrier.Initialize: %v", err)
	}
	if barrier.IsSealed() {
		if err := barrier.Unseal(ctx, creds); err != nil {
			tb.Fatalf("barrier.Unseal: %v", err)
		}
	}
	return barrier
}
