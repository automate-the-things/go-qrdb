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

package server

import (
	"context"
	"crypto/x509"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// stubChainVerifier is a chain verifier no test consults.
type stubChainVerifier struct{}

func (stubChainVerifier) VerifyPeerChain(context.Context, *x509.Certificate, []*x509.Certificate) ([]*x509.Certificate, error) {
	return nil, errors.New("not reached")
}
func (stubChainVerifier) IsClusterCA(context.Context, *x509.Certificate) bool { return false }
func (stubChainVerifier) VerifyIssuer(context.Context, string, []*x509.Certificate) error {
	return errors.New("not reached")
}

var _ auth.IssuerVerifier = stubChainVerifier{}

// TestWithPeerChainVerifier_SetsTheVerifier: the option records the verifier
// every transport is handed, and a later nil clears it.
func TestWithPeerChainVerifier_SetsTheVerifier(t *testing.T) {
	var v auth.IssuerVerifier = stubChainVerifier{}
	o := &serverOptions{}
	WithPeerChainVerifier(v)(o)
	if o.peerChainVerifier != v {
		t.Fatalf("peerChainVerifier = %v, want the option's verifier", o.peerChainVerifier)
	}
	WithPeerChainVerifier(nil)(o)
	if o.peerChainVerifier != nil {
		t.Fatalf("peerChainVerifier = %v after a nil option, want nil", o.peerChainVerifier)
	}
}

// TestPeerChainOptions_ForwardsTheVerifier: a set verifier becomes exactly
// one transport option, built from that verifier.
func TestPeerChainOptions_ForwardsTheVerifier(t *testing.T) {
	var v auth.IssuerVerifier = stubChainVerifier{}
	var handed []auth.IssuerVerifier
	opts := peerChainOptions(v, func(got auth.IssuerVerifier) string {
		handed = append(handed, got)
		return "option"
	})
	if len(opts) != 1 || opts[0] != "option" {
		t.Fatalf("options = %v, want the one built from the verifier", opts)
	}
	if len(handed) != 1 || handed[0] != v {
		t.Fatalf("transport option handed %v, want the verifier once", handed)
	}
}

// TestPeerChainOptions_NilVerifierAddsNothing: with no verifier the transport
// gets no option, so it keeps its AuthMiddleware's issuer verifier rather
// than having it overridden by nil.
func TestPeerChainOptions_NilVerifierAddsNothing(t *testing.T) {
	opts := peerChainOptions(nil, func(auth.IssuerVerifier) string {
		t.Fatal("transport option built for a nil verifier")
		return ""
	})
	if len(opts) != 0 {
		t.Fatalf("options = %v, want none", opts)
	}
}
