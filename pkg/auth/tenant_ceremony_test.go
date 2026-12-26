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

package auth

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestNewTenantServiceCeremony_IsMarkedServicePrincipal(t *testing.T) {
	id := NewTenantServiceCeremony("enroll", "acme", []string{"user:read"})

	if id.TenantID != "acme" || id.Subject != "qrdb-service:enroll" {
		t.Fatalf("identity = %+v, want subject qrdb-service:enroll in tenant acme", id)
	}
	if got := id.Metadata[PrincipalKindMetadataKey]; got != TenantServiceCeremonyKind {
		t.Fatalf("principal kind = %q, want %q", got, TenantServiceCeremonyKind)
	}
	if !IsTenantServiceCeremony(id) {
		t.Fatal("IsTenantServiceCeremony = false for a ceremony identity")
	}
}

func TestIsTenantServiceCeremony_RefusesUnmarkedIdentities(t *testing.T) {
	cases := map[string]*Identity{
		"nil identity":            nil,
		"no metadata":             {Subject: "alice", TenantID: "acme"},
		"plain service principal": NewServicePrincipal("xkms", "system", nil),
		"other kind":              {Metadata: map[string]string{PrincipalKindMetadataKey: "user"}},
	}
	for name, id := range cases {
		if IsTenantServiceCeremony(id) {
			t.Errorf("%s: IsTenantServiceCeremony = true, want false", name)
		}
	}
}

func TestCeremonyOperationRefusedError_NamesMethodAndWrapsSentinel(t *testing.T) {
	var err error = &CeremonyOperationRefusedError{Method: "DeleteUser"}

	if !errors.Is(err, ErrCeremonyOperationRefused) {
		t.Fatalf("errors.Is(%v, ErrCeremonyOperationRefused) = false", err)
	}
	if msg := err.Error(); !strings.Contains(msg, `"DeleteUser"`) {
		t.Fatalf("error %q does not name the refused method", msg)
	}
	var target *CeremonyOperationRefusedError
	if !errors.As(err, &target) || target.Method != "DeleteUser" {
		t.Fatalf("errors.As = %v, method %+v", err, target)
	}
}

func TestRunCeremonyCheck_RefusesContextWithoutCheck(t *testing.T) {
	if err := RunCeremonyCheck(context.Background()); !errors.Is(err, ErrCeremonyCheckMissing) {
		t.Fatalf("RunCeremonyCheck(no check) = %v, want ErrCeremonyCheckMissing", err)
	}
	ctx := WithCeremonyCheck(context.Background(), nil)
	if err := RunCeremonyCheck(ctx); !errors.Is(err, ErrCeremonyCheckMissing) {
		t.Fatalf("RunCeremonyCheck(nil check) = %v, want ErrCeremonyCheckMissing", err)
	}
}

func TestRunCeremonyCheck_RunsTheBoundCheck(t *testing.T) {
	type key struct{}
	refusal := errors.New("ceremony expired")
	var seen any
	check := func(ctx context.Context) error {
		seen = ctx.Value(key{})
		return refusal
	}
	ctx := WithCeremonyCheck(context.WithValue(context.Background(), key{}, "marker"), check)

	if err := RunCeremonyCheck(ctx); !errors.Is(err, refusal) {
		t.Fatalf("RunCeremonyCheck = %v, want the check's refusal", err)
	}
	if seen != "marker" {
		t.Fatalf("check saw context value %v, want the caller's context", seen)
	}

	ok := WithCeremonyCheck(context.Background(), func(context.Context) error { return nil })
	if err := RunCeremonyCheck(ok); err != nil {
		t.Fatalf("RunCeremonyCheck(passing check) = %v, want nil", err)
	}
}
