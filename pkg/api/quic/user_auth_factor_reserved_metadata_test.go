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

// QUIC half of the go-qrdb#234 cross-transport verification.
//
// The issue named only the REST and gRPC handlers. The native QUIC transport
// carries the same caller-supplied Metadata into the same service and was not
// listed, which is why this file exists: fixing at the service is what makes
// an unlisted transport inherit the rule, and this asserts that it did.
package quic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func realUserFactorService(t *testing.T) service.UserAuthFactorServicer {
	t.Helper()
	store := map[string][]byte{}
	kv := &mockKVService{
		putFn: func(_ context.Context, key string, value []byte) error {
			store[key] = append([]byte(nil), value...)
			return nil
		},
		// Add reserves the factor's primary record behind an absence guard,
		// so the conditional writes must land in the same map the reads see:
		// the double's default reports a write it never made.
		putIfAbsentFn: func(_ context.Context, key string, value []byte) (bool, error) {
			if _, exists := store[key]; exists {
				return false, nil
			}
			store[key] = append([]byte(nil), value...)
			return true, nil
		},
		compareAndSwapFn: func(_ context.Context, key string, expected, next []byte) (bool, error) {
			current, exists := store[key]
			if !exists || !bytes.Equal(current, expected) {
				return false, nil
			}
			store[key] = append([]byte(nil), next...)
			return true, nil
		},
		compareAndDeleteFn: func(_ context.Context, key string, expected []byte) (bool, error) {
			current, exists := store[key]
			if !exists || !bytes.Equal(current, expected) {
				return false, nil
			}
			delete(store, key)
			return true, nil
		},
		getFn: func(_ context.Context, key string) ([]byte, error) {
			return store[key], nil
		},
		listFn: func(_ context.Context, prefix string) ([]string, error) {
			var out []string
			for k := range store {
				if strings.HasPrefix(k, prefix) {
					out = append(out, k)
				}
			}
			return out, nil
		},
	}
	svc, err := service.NewUserAuthFactorService(service.UserAuthFactorServiceConfig{KV: kv})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	return svc
}

func assertReservedRejectedFrame(t *testing.T, err error, wantKey string) {
	t.Helper()
	if err == nil {
		t.Fatal("frame handler succeeded with a server-owned metadata key present")
	}
	var reserved *auth.ReservedMetadataKeyError
	if !errors.As(err, &reserved) {
		t.Fatalf("error = %v (%T), want *auth.ReservedMetadataKeyError", err, err)
	}
	if reserved.Key != wantKey {
		t.Errorf("error names key %q, want %q", reserved.Key, wantKey)
	}
	if reserved.Prefix != auth.ReservedMetadataPrefix {
		t.Errorf("error names prefix %q, want %q", reserved.Prefix, auth.ReservedMetadataPrefix)
	}
}

func TestQUIC_AddRefusesReservedMetadata(t *testing.T) {
	s := &Server{userAuthFactorSvc: realUserFactorService(t)}

	payload, _ := json.Marshal(quicUserFactorAddRequest{
		UserID:     42,
		Type:       "mtls",
		Credential: []byte("cred"),
		Metadata:   map[string]string{"attest_level": "hardware"},
	})
	_, err := s.handleUserAuthFactorAdd(context.Background(), payload)
	assertReservedRejectedFrame(t, err, "attest_level")
}

func TestQUIC_RotateRefusesReservedMetadata(t *testing.T) {
	svc := realUserFactorService(t)
	s := &Server{userAuthFactorSvc: svc}

	seed := &auth.AuthFactor{
		ID: "old", UserID: 42, Type: auth.AuthFactorMTLS, Credential: []byte("cred-old"),
	}
	if err := svc.Add(context.Background(), 42, seed); err != nil {
		t.Fatalf("seed Add: %v", err)
	}

	payload, _ := json.Marshal(quicUserFactorRotateRequest{
		OldFactorID: "old",
		NewFactor: quicUserFactorAddRequest{
			UserID:     42,
			Type:       "mtls",
			Credential: []byte("cred-new"),
			Metadata:   map[string]string{"attest_aaguid": "forged"},
		},
	})
	_, err := s.handleUserAuthFactorRotate(context.Background(), payload)
	assertReservedRejectedFrame(t, err, "attest_aaguid")
}

// TestQUIC_AddAllowsOrdinaryMetadata is the control: a namespace, not a ban.
func TestQUIC_AddAllowsOrdinaryMetadata(t *testing.T) {
	s := &Server{userAuthFactorSvc: realUserFactorService(t)}

	payload, _ := json.Marshal(quicUserFactorAddRequest{
		UserID:     42,
		Type:       "mtls",
		Credential: []byte("cred"),
		Metadata:   map[string]string{"vendor": "yubico"},
	})
	out, err := s.handleUserAuthFactorAdd(context.Background(), payload)
	if err != nil {
		t.Fatalf("Add with ordinary metadata: %v", err)
	}
	if !strings.Contains(string(out), "yubico") {
		t.Errorf("ordinary metadata not round-tripped: %s", out)
	}
}
