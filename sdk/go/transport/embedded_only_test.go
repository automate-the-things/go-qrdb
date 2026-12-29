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

package transport

import (
	"errors"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// TestEmbeddedOnlyOperations_MatchSealStoreClient pins the named exclusion
// to the SealStoreClient method set and the two steps of a redemption with a
// factor: a new seal-store verb cannot reach a remote transport without being
// listed.
func TestEmbeddedOnlyOperations_MatchSealStoreClient(t *testing.T) {
	iface := reflect.TypeOf((*SealStoreClient)(nil)).Elem()
	methods := make([]string, 0, iface.NumMethod()+2)
	for i := 0; i < iface.NumMethod(); i++ {
		methods = append(methods, iface.Method(i).Name)
	}
	methods = append(methods, "BeginRedeemInvitationWithFactor", "RedeemInvitationWithFactor")
	listed := append([]string(nil), EmbeddedOnlyOperations...)
	sort.Strings(methods)
	sort.Strings(listed)
	if !reflect.DeepEqual(methods, listed) {
		t.Fatalf("SealStoreClient methods and the factor redemption %v != EmbeddedOnlyOperations %v", methods, listed)
	}
	for _, op := range listed {
		if !IsEmbeddedOnly(op) {
			t.Errorf("IsEmbeddedOnly(%q) = false", op)
		}
	}
	for _, op := range []string{"BarrierSeal", "BarrierUnseal", "BarrierClusterUnseal", ""} {
		if IsEmbeddedOnly(op) {
			t.Errorf("IsEmbeddedOnly(%q) = true; seal and unseal stay on every transport", op)
		}
	}
}

// TestRefuseEmbeddedOnly_TypedError checks the refusal keeps both the
// sentinel and the typed error with the operation and transport.
func TestRefuseEmbeddedOnly_TypedError(t *testing.T) {
	err := RefuseEmbeddedOnly("grpc", OpSealStoreGet)
	if !errors.Is(err, ErrEmbeddedOnly) {
		t.Fatalf("errors.Is(%v, ErrEmbeddedOnly) = false", err)
	}
	var eo *EmbeddedOnlyError
	if !errors.As(err, &eo) {
		t.Fatalf("errors.As(%v, *EmbeddedOnlyError) = false", err)
	}
	if eo.Operation != OpSealStoreGet || eo.Transport != "grpc" {
		t.Fatalf("EmbeddedOnlyError = %+v", eo)
	}
	msg := err.Error()
	if !strings.Contains(msg, "embedded-only") || !strings.Contains(msg, OpSealStoreGet) || !strings.Contains(msg, "grpc") {
		t.Fatalf("Error() = %q; want it to name embedded-only, the operation and the transport", msg)
	}
}

// TestRefusalError_EmbeddedOnly rebuilds the typed refusal from the wire
// reason and metadata.
func TestRefusalError_EmbeddedOnly(t *testing.T) {
	err := RefusalError(ReasonEmbeddedOnly, map[string]string{"operation": OpSealStoreList, "transport": "rest"})
	var eo *EmbeddedOnlyError
	if !errors.As(err, &eo) || !errors.Is(err, ErrEmbeddedOnly) {
		t.Fatalf("RefusalError(EMBEDDED_ONLY) = %v; want *EmbeddedOnlyError", err)
	}
	if eo.Operation != OpSealStoreList || eo.Transport != "rest" {
		t.Fatalf("EmbeddedOnlyError = %+v", eo)
	}
	md := eo.Metadata()
	if md["operation"] != OpSealStoreList || md["transport"] != "rest" {
		t.Fatalf("Metadata() = %v", md)
	}
}
