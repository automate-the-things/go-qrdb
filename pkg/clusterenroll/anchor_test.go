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

package clusterenroll

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
)

// anchorTestCA generates a fresh CA and returns its cert and key PEM.
func anchorTestCA(t *testing.T) (caCertPEM, caKeyPEM []byte) {
	t.Helper()
	caCertPEM, caKeyPEM, _, _, err := clustertls.GenerateCA(clustertls.CAValidity)
	if err != nil {
		t.Fatalf("GenerateCA: %v", err)
	}
	return caCertPEM, caKeyPEM
}

// ---------------------------------------------------------------------------
// ValidateAnchorBundle
// ---------------------------------------------------------------------------

func TestValidateAnchorBundle_CertOnly(t *testing.T) {
	caCertPEM, _ := anchorTestCA(t)
	if err := ValidateAnchorBundle(caCertPEM); err != nil {
		t.Fatalf("expected cert-only bundle to validate, got: %v", err)
	}
}

func TestValidateAnchorBundle_RejectsPrivateKey(t *testing.T) {
	caCertPEM, caKeyPEM := anchorTestCA(t)
	bundle := append(append([]byte{}, caCertPEM...), caKeyPEM...)

	err := ValidateAnchorBundle(bundle)
	if err == nil {
		t.Fatal("expected bundle with private key to be rejected")
	}
	var anchorErr *AnchorError
	if !errors.As(err, &anchorErr) {
		t.Fatalf("expected *AnchorError, got %T: %v", err, err)
	}
	if !strings.Contains(anchorErr.Error(), "private-key") {
		t.Errorf("unexpected error message: %v", anchorErr)
	}
}

func TestValidateAnchorBundle_RejectsNoCertificate(t *testing.T) {
	err := ValidateAnchorBundle([]byte("not pem at all"))
	if err == nil {
		t.Fatal("expected bundle without certificates to be rejected")
	}
	var anchorErr *AnchorError
	if !errors.As(err, &anchorErr) {
		t.Fatalf("expected *AnchorError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// StartAnchorAdvertiser
// ---------------------------------------------------------------------------

func TestStartAnchorAdvertiser_RejectsKeyBearingBundle(t *testing.T) {
	caCertPEM, caKeyPEM := anchorTestCA(t)
	bundle := append(append([]byte{}, caCertPEM...), caKeyPEM...)

	// 63106 is a literal on purpose: the bundle is rejected before any
	// listener opens, so this test never binds and cannot collide. Every
	// test in this file that DOES bind takes freePort(t) instead (#314).
	_, err := StartAnchorAdvertiser(bundle, AdvertiseOptions{NoisePort: 63106, NoiseHost: testBindHost}, t.TempDir(), discardLogger())
	if err == nil {
		t.Fatal("expected anchor advertiser to reject a key-bearing bundle")
	}
	var anchorErr *AnchorError
	if !errors.As(err, &anchorErr) {
		t.Fatalf("expected *AnchorError, got %T: %v", err, err)
	}
}

func TestStartAnchorAdvertiser_ServesAnchorRoundTrip(t *testing.T) {
	caCertPEM, _ := anchorTestCA(t)
	dir := t.TempDir()

	adv, err := StartAnchorAdvertiser(caCertPEM, AdvertiseOptions{NoisePort: freePort(t), NoiseHost: testBindHost}, dir, discardLogger())
	if err != nil {
		t.Fatalf("StartAnchorAdvertiser: %v", err)
	}
	defer adv.Stop()

	if !assertAdvertises(t, adv) {
		// FIPS 140-3: there is no Noise channel to round-trip over, and a
		// joiner configured with Noise alone is refused rather than left to
		// time out against a listener that was never opened.
		_, err := FetchAnchor(context.Background(), &Options{Bootstrap: BootstrapOptions{
			NoiseKey:  "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
			NoiseAddr: "192.0.2.10:63006",
		}}, discardLogger())
		var fipsErr *NoiseFIPSUnavailableError
		if !errors.As(err, &fipsErr) {
			t.Fatalf("FetchAnchor error = %v (%T), want *NoiseFIPSUnavailableError", err, err)
		}
		return
	}

	if adv.Addr() == "" {
		t.Fatal("expected a listen address")
	}
	if len(adv.NoisePublicKey()) == 0 {
		t.Fatal("expected a Noise public key")
	}

	// Joiner side: fetch the anchor over the Noise NK channel. Dial where the
	// advertiser actually bound rather than a second copy of the port number:
	// a literal here has to be kept in sync with the one above by hand, and
	// keeping it in sync is what stops being possible once the port is drawn
	// at run time.
	opts := &Options{
		Bootstrap: BootstrapOptions{
			NoiseKey:  hex.EncodeToString(adv.NoisePublicKey()),
			NoiseAddr: adv.Addr(),
		},
	}
	fetched, err := FetchAnchor(context.Background(), opts, discardLogger())
	if err != nil {
		t.Fatalf("FetchAnchor: %v", err)
	}
	if string(fetched) != string(caCertPEM) {
		t.Error("fetched anchor does not match the advertised anchor")
	}
}

// ---------------------------------------------------------------------------
// FetchAnchor
// ---------------------------------------------------------------------------

func TestFetchAnchor_NoBootstrapFlags(t *testing.T) {
	_, err := FetchAnchor(context.Background(), &Options{}, discardLogger())
	if err == nil {
		t.Fatal("expected error when no bootstrap method is configured")
	}
	var fetchErr *FetchError
	if !errors.As(err, &fetchErr) {
		t.Fatalf("expected *FetchError, got %T: %v", err, err)
	}
}

func TestFetchAnchor_SharedKeyModeServerYieldsCertOnly(t *testing.T) {
	// The truststrap Noise NK protocol transmits only CERTIFICATE blocks (the
	// server-side handler filters the bundle), so even an advertiser holding
	// the CA key (StartAdvertiser) can only ever deliver the certificate over
	// Noise. FetchAnchor therefore succeeds and yields a cert-only anchor.
	// ValidateAnchorBundle's private-key rejection guards the other transport
	// methods (SPKI/DANE/Direct HTTPS), which relay the provider bundle as-is.
	caCertPEM, caKeyPEM := anchorTestCA(t)
	mat := &clustertls.Material{CACertPEM: caCertPEM, CAKeyPEM: caKeyPEM}

	adv, err := StartAdvertiser(mat, AdvertiseOptions{NoisePort: freePort(t), NoiseHost: testBindHost}, t.TempDir(), discardLogger())
	if err != nil {
		t.Fatalf("StartAdvertiser: %v", err)
	}
	defer adv.Stop()

	if !assertAdvertises(t, adv) {
		// FIPS 140-3: the Noise transport whose filtering this test measures
		// is not served at all, so nothing can be delivered over it -- which
		// is a stronger statement than the cert-only one below, not a weaker.
		return
	}

	opts := &Options{
		Bootstrap: BootstrapOptions{
			NoiseKey:  hex.EncodeToString(adv.NoisePublicKey()),
			NoiseAddr: adv.Addr(),
		},
	}
	fetched, err := FetchAnchor(context.Background(), opts, discardLogger())
	if err != nil {
		t.Fatalf("FetchAnchor: %v", err)
	}
	if err := ValidateAnchorBundle(fetched); err != nil {
		t.Fatalf("fetched bundle failed anchor validation: %v", err)
	}
	if string(fetched) == string(append(append([]byte{}, caCertPEM...), caKeyPEM...)) {
		t.Fatal("fetched bundle must not contain the CA private key")
	}
}
