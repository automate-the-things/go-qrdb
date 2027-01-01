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

package main

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	// carriedServerName is a name the httptest certificate carries, besides
	// 127.0.0.1; foreignServerName is one it does not.
	carriedServerName = "example.com"
	foreignServerName = "acme.qrdb.test"
)

// startSNIProbe serves REST health over TLS. It returns the server's URL, a CA
// file that trusts it, and a function that returns the server names received
// since its last call. It presents certs, or the httptest certificate when
// none is given.
func startSNIProbe(t *testing.T, certs ...tls.Certificate) (server, caFile string, names func() []string) {
	t.Helper()
	var (
		mu       sync.Mutex
		received []string
	)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	srv.TLS = &tls.Config{
		Certificates: certs,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			mu.Lock()
			defer mu.Unlock()
			received = append(received, hello.ServerName)
			return nil, nil
		},
		MinVersion: tls.VersionTLS13,
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv.URL, writeCAFile(t, srv.Certificate().Raw), func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := received
		received = nil
		return out
	}
}

// assertOnlyServerName fails unless every ClientHello, and at least one,
// carried want.
func assertOnlyServerName(t *testing.T, got []string, want string) {
	t.Helper()
	if len(got) == 0 || slices.ContainsFunc(got, func(name string) bool { return name != want }) {
		t.Fatalf("the server received the names %q; want only %q", got, want)
	}
}

// TestConfig_TLSServerNameReachesTransport: --tls-server-name is the SNI the
// server receives and the name its certificate is checked against, on each of
// the ways qrdb dials a node.
func TestConfig_TLSServerNameReachesTransport(t *testing.T) {
	server, caFile, names := startSNIProbe(t)
	global := func(serverName string) []string {
		return []string{"--transport", "rest", "--server", server, "--ca-file", caFile, "--tls-server-name", serverName}
	}

	t.Run("a command", func(t *testing.T) {
		names()
		if out, err := executeCommand(newRootCmd(), append(global(carriedServerName), "barrier", "status")...); err != nil {
			t.Fatalf("barrier status: %v (output %q)", err, out)
		}
		assertOnlyServerName(t, names(), carriedServerName)

		if out, err := executeCommand(newRootCmd(), append(global(foreignServerName), "barrier", "status")...); err == nil {
			t.Fatalf("a certificate without the name was accepted; output %q", out)
		}
		assertOnlyServerName(t, names(), foreignServerName)
	})

	t.Run("an unauthenticated command", func(t *testing.T) {
		names()
		root := newRootCmd()
		if err := root.ParseFlags(global(foreignServerName)); err != nil {
			t.Fatalf("ParseFlags: %v", err)
		}
		invitations, closeFn, err := newInvitationClient(root)
		if err != nil {
			t.Fatalf("newInvitationClient: %v", err)
		}
		defer func() { _ = closeFn() }()
		_, err = invitations.RedeemInvitation(context.Background(), &transport.RedeemInvitationRequest{
			TenantID: "acme", Token: "token", CSRPEM: "csr",
		})
		if err == nil || !strings.Contains(err.Error(), "not "+foreignServerName) {
			t.Fatalf("err = %v; want the certificate refused for the name", err)
		}
		assertOnlyServerName(t, names(), foreignServerName)
	})

	t.Run("a command that dials every node", func(t *testing.T) {
		// A node is dialled only when its certificate carries its identity,
		// so this probe presents one a cluster CA issued for n1.
		const node = "n1:7000"
		pki := newNodePKI(t)
		server, _, names := startSNIProbe(t, pki.leaf(t, node, carriedServerName))
		dial := func(serverName string) error {
			root := newRootCmd()
			if err := root.ParseFlags([]string{"--ca-file", pki.caFile, "--tls-server-name", serverName}); err != nil {
				t.Fatalf("ParseFlags: %v", err)
			}
			dialer, err := newNodeDialer(root)
			if err != nil {
				t.Fatalf("newNodeDialer: %v", err)
			}
			defer dialer.close()
			_, err = dialer.dial(context.Background(), "rest", node, server)
			return err
		}
		if err := dial(carriedServerName); err != nil {
			t.Fatalf("dial: %v", err)
		}
		assertOnlyServerName(t, names(), carriedServerName)
		if err := dial(foreignServerName); err == nil {
			t.Fatal("a node certificate without the name was accepted")
		}
		assertOnlyServerName(t, names(), foreignServerName)
	})

	t.Run("gRPC and QUIC", func(t *testing.T) {
		cert, caFile := plaintextTargetCert(t)
		grpcAddr, _ := startGRPCProbe(t, cert)
		quicAddr, _ := startQUICProbe(t, cert)
		for transportName, addr := range map[string]string{"grpc": grpcAddr, "quic": quicAddr} {
			status := func(serverName string) error {
				_, err := executeCommand(newRootCmd(), "--transport", transportName, "--server", addr, "--ca-file", caFile,
					"--timeout", "5s", "--tls-server-name", serverName, "barrier", "status")
				return err
			}
			if err := status(carriedServerName); err != nil {
				t.Errorf("%s with a name the certificate carries: %v", transportName, err)
			}
			if err := status(foreignServerName); err == nil {
				t.Errorf("%s accepted a certificate without the name", transportName)
			}
		}
	})

	t.Run("a name without a CA file is refused", func(t *testing.T) {
		names()
		_, err := executeCommand(newRootCmd(), "--transport", "rest", "--server", server,
			"--tls-server-name", carriedServerName, "barrier", "status")
		var cfgErr *transport.ConfigError
		if !errors.As(err, &cfgErr) || cfgErr.Field != "TLSCAFile" {
			t.Fatalf("err = %v; want a ConfigError on TLSCAFile", err)
		}
		if got := names(); len(got) != 0 {
			t.Fatalf("the server received %q; want no connection", got)
		}
	})
}
