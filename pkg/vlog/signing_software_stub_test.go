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

//go:build !qrdb_vlog

package vlog

import (
	"context"
	"errors"
	"testing"
)

func TestStubSoftwareHeadSignerProvider_RefusesNotCompiled(t *testing.T) {
	p := NewSoftwareHeadSignerProvider(nil)
	var nce *NotCompiledError
	s, err := p.HeadSigner(context.Background(), HeadSignerRequest{KeyRef: KeyRef(FirstKeyVersion)})
	if s != nil || !errors.As(err, &nce) {
		t.Fatalf("HeadSigner = %v, %v; want *NotCompiledError", s, err)
	}
}

func TestStubSoftwareHeadSignerProvider_CreateKeyRefusesNotCompiled(t *testing.T) {
	var nce *NotCompiledError
	k, err := NewSoftwareHeadSignerProvider(nil).CreateKey(context.Background(),
		CreateKeyRequest{TenantID: testLog.TenantID, Database: testLog.Database, Log: testLog.Log, Type: SignatureEd25519, Version: FirstKeyVersion})
	if k.Record != nil || k.Public != nil || !errors.As(err, &nce) {
		t.Fatalf("CreateKey = %+v, %v; want *NotCompiledError", k, err)
	}
}

func TestStubSoftwareHeadSignerProvider_CreateKeyRefusesEveryType(t *testing.T) {
	for _, st := range signatureTypes {
		var nce *NotCompiledError
		if _, err := NewSoftwareHeadSignerProvider(nil).CreateKey(context.Background(), CreateKeyRequest{Type: st, Version: 2}); !errors.As(err, &nce) {
			t.Fatalf("CreateKey(%s) = %v; want *NotCompiledError", st, err)
		}
	}
}

func TestStubNewSoftwareHeadSigner_RefusesNotCompiled(t *testing.T) {
	var nce *NotCompiledError
	s, err := NewSoftwareHeadSigner("n", mustKey(t, SignatureEd25519))
	if s != nil || !errors.As(err, &nce) {
		t.Fatalf("NewSoftwareHeadSigner = %v, %v; want *NotCompiledError", s, err)
	}
}
