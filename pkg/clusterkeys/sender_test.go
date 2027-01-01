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

package clusterkeys

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
)

// TestCertificateOffer_KeyWithoutSuite verifies that a certificate key no
// registered suite takes is a delivery error that carries
// keydelivery.ErrUnsupportedKey and the reason.
func TestCertificateOffer_KeyWithoutSuite(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	offer, err := certificateOffer(&key.PublicKey)
	if offer != nil {
		t.Errorf("certificateOffer offered %d keys for a P-521 key", len(offer))
	}
	if !errors.Is(err, ErrDelivery) || !errors.Is(err, keydelivery.ErrUnsupportedKey) {
		t.Errorf("certificateOffer = %v, want ErrDelivery with keydelivery.ErrUnsupportedKey", err)
	}
	var reason *keydelivery.UnsupportedRecipientKeyError
	if !errors.As(err, &reason) {
		t.Errorf("certificateOffer = %v, want the reason of the refusal", err)
	}
}

// TestCertificateOffer_P256 verifies that a P-256 certificate key is offered
// under its own suite and under no other.
func TestCertificateOffer_P256(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	offer, err := certificateOffer(&key.PublicKey)
	if err != nil {
		t.Fatalf("certificateOffer: %v", err)
	}
	if len(offer) != 1 || offer[0].Suite != keydelivery.KEMP256 {
		t.Errorf("certificateOffer = %+v, want one key under %q", offer, keydelivery.KEMP256)
	}
}
