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

package trustanchor

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"testing"
	"time"
)

// erroringSource is a Source whose CABundle always fails. It exists to
// drive tenantAnchors' propagated-error branch at each of its call sites
// (ChainContainsAnchor, VerifyClientCertificate) independently of
// KVRegistry, which never surfaces a bare store error from CABundle itself.
type erroringSource struct {
	err error
}

func (s erroringSource) CABundle(ctx context.Context, tenantID string) ([]byte, error) {
	return nil, s.err
}

func TestParseCertificates_SkipsNonCertificatePEMBlocks(t *testing.T) {
	root := newRoot(t, "r")
	bundle := append(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: make([]byte, 3)}), EncodePEM(root.cert)...)
	certs, err := ParseCertificates(bundle)
	if err != nil || len(certs) != 1 {
		t.Fatalf("ParseCertificates with a leading non-certificate block = %v, %v; want the certificate alone", certs, err)
	}
}

func TestParseCertificates_EmptyInputIsAnEmptyBundle(t *testing.T) {
	var empty *EmptyBundleError
	if _, err := ParseCertificates(nil); !errors.As(err, &empty) {
		t.Fatalf("ParseCertificates(nil) = %v, want *EmptyBundleError", err)
	}
}

func TestChainContainsAnchor_PropagatesASourceFailure(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("source boom")
	root := newRoot(t, "r")
	issuing := root.intermediate(t, "issuing")
	leaf := issuing.clientLeaf(t, "alice", "acme")
	chain := []*x509.Certificate{leaf, issuing.cert}

	if _, err := ChainContainsAnchor(ctx, erroringSource{err: boom}, "acme", chain); !errors.Is(err, boom) {
		t.Fatalf("ChainContainsAnchor over a failing Source = %v, want %v", err, boom)
	}
}

func TestVerifyClientCertificate_PropagatesASourceFailure(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("source boom")
	root := newRoot(t, "r")
	leaf := root.clientLeaf(t, "alice", "acme")

	if err := VerifyClientCertificate(ctx, erroringSource{err: boom}, "acme", leaf, nil, time.Now()); !errors.Is(err, boom) {
		t.Fatalf("VerifyClientCertificate over a failing Source = %v, want %v", err, boom)
	}
}
