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

package cert

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"time"
)

// testRequest and testBundle are this package's in-package twin of
// pkg/cert/certtest, which its own tests cannot import (certtest imports
// cert): a client that makes its own key and has the provider sign it.
type testRequest struct {
	Username string
	TenantID string
	TTL      time.Duration
}

type testBundle struct {
	CertPEM []byte
	KeyPEM  []byte
	Serial  string
}

func generateForTest(ctx context.Context, p CertProvider, req *testRequest) (*testBundle, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	var r *IssueRequest
	if req != nil {
		r = &IssueRequest{Username: req.Username, TenantID: req.TenantID, PublicKey: &key.PublicKey, TTL: req.TTL}
	}
	issued, err := p.IssueClientCert(ctx, r)
	if err != nil {
		return nil, err
	}
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, err
	}
	return &testBundle{
		CertPEM: issued.CertPEM,
		KeyPEM:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}),
		Serial:  issued.Serial,
	}, nil
}
