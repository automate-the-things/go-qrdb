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

package secret_test

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secret"
)

type dbCreds struct {
	Password string
}

func TestConfigProcessor_ResolvesStructInMap(t *testing.T) {
	reg := secret.NewResolverRegistry()
	reg.Register(&fakeResolver{scheme: "cred", prefix: "cred://", value: []byte("struct-map-secret")})

	type mapStructCfg struct {
		Backends map[string]dbCreds
	}
	cfg := &mapStructCfg{
		Backends: map[string]dbCreds{
			"primary": {Password: "cred://primary-pass"},
		},
	}
	proc := secret.NewConfigProcessor(reg)
	result, err := proc.Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if result.Resolved != 1 {
		t.Errorf("Resolved = %d, want 1", result.Resolved)
	}
	if cfg.Backends["primary"].Password != "struct-map-secret" {
		t.Errorf("Backends[primary].Password = %q, want struct-map-secret",
			cfg.Backends["primary"].Password)
	}
}

func TestConfigProcessor_SkipsNilPointerField(t *testing.T) {
	reg := secret.NewResolverRegistry()
	reg.Register(&fakeResolver{scheme: "cred", prefix: "cred://", value: []byte("v")})

	type ptrCfg struct {
		Inner *dbCreds // nil
		Name  string
	}
	cfg := &ptrCfg{Inner: nil, Name: "cred://name"}
	proc := secret.NewConfigProcessor(reg)
	result, err := proc.Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	// Only Name should be resolved; nil Inner must be safely skipped.
	if result.Resolved != 1 {
		t.Errorf("Resolved = %d, want 1 (nil pointer skipped)", result.Resolved)
	}
}

func TestConfigProcessor_SkipsUnsettableStringInInterface(t *testing.T) {
	reg := secret.NewResolverRegistry()
	reg.Register(&fakeResolver{scheme: "cred", prefix: "cred://", value: []byte("v")})

	// An interface{} field holding a plain string value is not settable via
	// reflection (the string lives inside the interface, not at an addressable
	// location), so processString's CanSet guard must protect it.
	type ifaceCfg struct {
		Metadata interface{}
		Name     string
	}
	cfg := &ifaceCfg{
		Metadata: "cred://metadata", // held by value inside interface{} — not settable
		Name:     "cred://name",
	}
	proc := secret.NewConfigProcessor(reg)
	result, err := proc.Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	// Name is resolved (settable), Metadata is NOT (inside interface → not settable).
	if result.Resolved != 1 {
		t.Errorf("Resolved = %d, want 1 (interface string is not settable)", result.Resolved)
	}
	// The Metadata field must remain unchanged (processString skipped it).
	if cfg.Metadata != "cred://metadata" {
		t.Error("Metadata inside interface{} must not be modified")
	}
}
