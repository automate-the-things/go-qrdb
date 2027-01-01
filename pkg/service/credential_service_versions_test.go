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

package service

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
)

func newVersionedCredentialService(t *testing.T) CredentialServicer {
	t.Helper()
	cfg := &credentials.Config{Strategy: credentials.StrategyManual}
	inner, err := credentials.NewCredentialService(cfg, nil, testLogger())
	if err != nil {
		t.Fatalf("NewCredentialService: %v", err)
	}
	return NewCredentialService(inner)
}

func TestCredentialService_CredentialList_Empty(t *testing.T) {
	svc := newVersionedCredentialService(t)
	ctx := context.Background()

	names, err := svc.CredentialList(ctx)
	if err != nil {
		t.Fatalf("CredentialList returned unexpected error: %v", err)
	}
	if len(names) != 0 {
		t.Fatalf("expected 0 credentials, got %d", len(names))
	}
}

func TestCredentialService_CredentialList_AfterStore(t *testing.T) {
	svc := newVersionedCredentialService(t)
	ctx := context.Background()

	if err := svc.CredentialStore(ctx, "cred-a", []byte("val-a")); err != nil {
		t.Fatalf("CredentialStore: %v", err)
	}
	if err := svc.CredentialStore(ctx, "cred-b", []byte("val-b")); err != nil {
		t.Fatalf("CredentialStore: %v", err)
	}

	names, err := svc.CredentialList(ctx)
	if err != nil {
		t.Fatalf("CredentialList returned unexpected error: %v", err)
	}
	if len(names) != 2 {
		t.Fatalf("expected 2 credentials, got %d", len(names))
	}
}

func TestCredentialService_CredentialRotate_Success(t *testing.T) {
	svc := newVersionedCredentialService(t)
	ctx := context.Background()

	if err := svc.CredentialStore(ctx, "rot-cred", []byte("initial")); err != nil {
		t.Fatalf("CredentialStore: %v", err)
	}

	opts := credentials.RotateOptions{
		NewValue:    []byte("rotated"),
		GracePeriod: 0,
	}
	result, err := svc.CredentialRotate(ctx, "rot-cred", opts)
	if err != nil {
		t.Fatalf("CredentialRotate returned unexpected error: %v", err)
	}
	if result == nil {
		t.Fatal("expected non-nil RotateResult")
	}
	if result.NewVersion == 0 {
		t.Fatal("expected non-zero NewVersion after rotate")
	}
}

func TestCredentialService_CredentialRotate_NewCredential(t *testing.T) {
	// rotateManual creates version 1 outright when the credential does not exist.
	svc := newVersionedCredentialService(t)
	ctx := context.Background()

	opts := credentials.RotateOptions{NewValue: []byte("first")}
	result, err := svc.CredentialRotate(ctx, "brand-new", opts)
	if err != nil {
		t.Fatalf("CredentialRotate returned unexpected error: %v", err)
	}
	if result.NewVersion != 1 {
		t.Fatalf("expected NewVersion=1 for new credential, got %d", result.NewVersion)
	}
}

func TestCredentialService_CredentialRetrieveVersion_ExplicitVersion(t *testing.T) {
	svc := newVersionedCredentialService(t)
	ctx := context.Background()

	if err := svc.CredentialStore(ctx, "ver-cred", []byte("v1")); err != nil {
		t.Fatalf("CredentialStore: %v", err)
	}

	// Version 1 retrieves the credential stored above (legacy untracked path).
	val, err := retrieveVersionFrom(ctx, svc, "ver-cred", 1)
	if err != nil {
		t.Fatalf("CredentialRetrieveVersion returned unexpected error: %v", err)
	}
	if string(val) != "v1" {
		t.Fatalf("expected v1, got %s", string(val))
	}
}

func TestCredentialService_CredentialRetrieveVersion_VersionNotFound(t *testing.T) {
	svc := newVersionedCredentialService(t)
	ctx := context.Background()

	// Request version 99 for an existing credential — should return an error
	// because version 99 was never written.
	if err := svc.CredentialStore(ctx, "ghost", []byte("v1")); err != nil {
		t.Fatalf("CredentialStore: %v", err)
	}

	_, err := retrieveVersionFrom(ctx, svc, "ghost", 99)
	if err == nil {
		t.Fatal("expected error for non-existent version, got nil")
	}
}

func TestCredentialService_CredentialListVersions_Single(t *testing.T) {
	svc := newVersionedCredentialService(t)
	ctx := context.Background()

	if err := svc.CredentialStore(ctx, "history-cred", []byte("val1")); err != nil {
		t.Fatalf("CredentialStore: %v", err)
	}

	versions, err := svc.CredentialListVersions(ctx, "history-cred")
	if err != nil {
		t.Fatalf("CredentialListVersions returned unexpected error: %v", err)
	}
	if len(versions) == 0 {
		t.Fatal("expected at least one version")
	}
}

func TestCredentialService_CredentialListVersions_NotFound(t *testing.T) {
	svc := newVersionedCredentialService(t)
	ctx := context.Background()

	_, err := svc.CredentialListVersions(ctx, "phantom")
	if err == nil {
		t.Fatal("expected error for non-existent credential")
	}
}

func TestCredentialService_CredentialGCExpired_NothingToGC(t *testing.T) {
	svc := newVersionedCredentialService(t)
	ctx := context.Background()

	if err := svc.CredentialStore(ctx, "gc-cred", []byte("val")); err != nil {
		t.Fatalf("CredentialStore: %v", err)
	}

	// Nothing expired → count must be 0.
	n, err := svc.CredentialGCExpired(ctx, "gc-cred")
	if err != nil {
		t.Fatalf("CredentialGCExpired returned unexpected error: %v", err)
	}
	if n != 0 {
		t.Fatalf("expected 0 reaped, got %d", n)
	}
}

func TestCredentialService_CredentialGCExpired_MissingCredReturnsZero(t *testing.T) {
	// gcManual returns 0 (not an error) when no metadata exists for the
	// credential — it is safe to call GCExpired on any name.
	svc := newVersionedCredentialService(t)
	ctx := context.Background()

	n, err := svc.CredentialGCExpired(ctx, "ghost")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != 0 {
		t.Fatalf("expected 0 reaped for missing cred, got %d", n)
	}
}
