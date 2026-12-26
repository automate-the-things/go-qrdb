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

package rest

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sotest"
)

// ---------------------------------------------------------------------------
// The SO PIN travels only over TLS, and only to the configured host.
//
// Each server records every X-QRDB-SO-PIN header that reaches it, so a test
// can assert that one never did.
// ---------------------------------------------------------------------------

const soTLSTestPIN = "correct horse battery staple"

type pinRecorder struct {
	mu   sync.Mutex
	pins []string
	hits int
}

func (r *pinRecorder) record(req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hits++
	if pin := req.Header.Get(transport.SOPINHeader); pin != "" {
		r.pins = append(r.pins, pin)
	}
}

func (r *pinRecorder) sawPIN() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pins) > 0
}

// pinServer answers /health and records then serves /v1/barrier/rekey/start.
func pinServer(rec *pinRecorder) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/barrier/rekey/start", func(w http.ResponseWriter, r *http.Request) {
		rec.record(r)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"domain":"unseal","op":"rekey","required":2,"submitted":0}`))
	})
	return mux
}

// redirectingServer answers /health and redirects /v1/barrier/rekey/start to
// target.
func redirectingServer(rec *pinRecorder, target string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/barrier/rekey/start", func(w http.ResponseWriter, r *http.Request) {
		rec.record(r)
		http.Redirect(w, r, target+"/v1/barrier/rekey/start", http.StatusTemporaryRedirect)
	})
	return mux
}

func connectREST(t *testing.T, address string, tlsCfg *tls.Config) *Transport {
	t.Helper()
	opts := []transport.Option{transport.WithAddress(address), transport.WithTimeout(sotest.RequestTimeout)}
	if tlsCfg != nil {
		opts = append(opts, transport.WithTLSConfig(tlsCfg))
	}
	tr, err := New(opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func rekeyWithPIN(t *testing.T, tr *Transport) error {
	t.Helper()
	ctx, release := sotest.BindPIN(t, soTLSTestPIN)
	defer release()
	_, err := tr.BarrierRekeyStart(ctx, &transport.RekeyStartRequest{Domain: transport.DomainUnseal, Threshold: 2})
	return err
}

// trusting returns a client TLS config that trusts srv's certificate.
func trusting(srv *httptest.Server) *tls.Config {
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	return &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
}

func TestSOPIN_PlaintextConnectionNeverCarriesThePIN(t *testing.T) {
	rec := &pinRecorder{}
	srv := httptest.NewServer(pinServer(rec))
	defer srv.Close()

	err := rekeyWithPIN(t, connectREST(t, srv.URL, nil))
	if rec.sawPIN() {
		t.Fatal("the SO PIN crossed a plaintext connection")
	}
	var tlsErr *transport.SOPINRequiresTLSError
	if !errors.As(err, &tlsErr) {
		t.Fatalf("err = %v, want *transport.SOPINRequiresTLSError", err)
	}
}

func TestSOPIN_RedirectToAnotherHostNeverCarriesThePIN(t *testing.T) {
	foreignRec := &pinRecorder{}
	foreign := httptest.NewTLSServer(pinServer(foreignRec))
	defer foreign.Close()
	originRec := &pinRecorder{}
	origin := httptest.NewTLSServer(redirectingServer(originRec, foreign.URL))
	defer origin.Close()

	// One trust store for both: httptest servers share a certificate.
	err := rekeyWithPIN(t, connectREST(t, origin.URL, trusting(origin)))
	if foreignRec.sawPIN() {
		t.Fatal("the SO PIN followed a redirect to another host")
	}
	if !originRec.sawPIN() {
		t.Fatal("the configured host did not receive the PIN; the test proves nothing")
	}
	var hostErr *transport.SOPINForeignHostError
	if !errors.As(err, &hostErr) {
		t.Fatalf("err = %v, want *transport.SOPINForeignHostError", err)
	}
}

// TestSOPIN_SameHostRedirectNeverCarriesThePIN: a redirect to the configured
// host itself is refused too (#1639); the redirect target never sees a request.
func TestSOPIN_SameHostRedirectNeverCarriesThePIN(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			originRec, movedRec := &pinRecorder{}, &pinRecorder{}
			mux := http.NewServeMux()
			mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
			mux.HandleFunc("/v1/barrier/rekey/start", func(w http.ResponseWriter, r *http.Request) {
				originRec.record(r)
				http.Redirect(w, r, "/moved/v1/barrier/rekey/start", status)
			})
			mux.HandleFunc("/moved/", func(w http.ResponseWriter, r *http.Request) {
				movedRec.record(r)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"domain":"unseal","op":"rekey","required":2,"submitted":0}`))
			})
			srv := httptest.NewTLSServer(mux)
			defer srv.Close()

			err := rekeyWithPIN(t, connectREST(t, srv.URL, trusting(srv)))
			if !originRec.sawPIN() {
				t.Fatal("the configured host did not receive the PIN; the test proves nothing")
			}
			movedRec.mu.Lock()
			hits := movedRec.hits
			movedRec.mu.Unlock()
			if hits != 0 {
				t.Fatalf("the redirect target saw %d requests, want none", hits)
			}
			var redirErr *transport.SOPINRedirectError
			if !errors.As(err, &redirErr) {
				t.Fatalf("err = %v, want *transport.SOPINRedirectError", err)
			}
			if want := (transport.SOPINRedirectError{Transport: "rest", Status: status}); *redirErr != want {
				t.Fatalf("err = %+v, want %+v", *redirErr, want)
			}
		})
	}
}

func TestSOPIN_RedirectToHTTPNeverCarriesThePIN(t *testing.T) {
	plainRec := &pinRecorder{}
	plain := httptest.NewServer(pinServer(plainRec))
	defer plain.Close()
	originRec := &pinRecorder{}
	origin := httptest.NewTLSServer(redirectingServer(originRec, plain.URL))
	defer origin.Close()

	err := rekeyWithPIN(t, connectREST(t, origin.URL, trusting(origin)))
	if plainRec.sawPIN() {
		t.Fatal("the SO PIN followed a redirect to http")
	}
	var tlsErr *transport.SOPINRequiresTLSError
	var hostErr *transport.SOPINForeignHostError
	if !errors.As(err, &tlsErr) && !errors.As(err, &hostErr) {
		t.Fatalf("err = %v, want the redirect refused", err)
	}
}

func TestSOPIN_ConfiguredTLSHostCarriesThePIN(t *testing.T) {
	rec := &pinRecorder{}
	srv := httptest.NewTLSServer(pinServer(rec))
	defer srv.Close()
	if err := rekeyWithPIN(t, connectREST(t, srv.URL, trusting(srv))); err != nil {
		t.Fatalf("rekey over TLS: %v", err)
	}
	if !rec.sawPIN() {
		t.Fatal("the configured TLS host did not receive the PIN")
	}
}
