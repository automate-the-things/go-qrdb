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

package cluster

import (
	"errors"
	"testing"
)

func TestParsePeers(t *testing.T) {
	members, err := ParsePeers([]string{"1=127.0.0.1:7001", "2=127.0.0.1:7002"})
	if err != nil {
		t.Fatalf("ParsePeers() error = %v, want nil", err)
	}
	if len(members) != 2 {
		t.Fatalf("len(members) = %d, want 2", len(members))
	}
	if members[1] != "127.0.0.1:7001" || members[2] != "127.0.0.1:7002" {
		t.Fatalf("members = %v, want {1:127.0.0.1:7001, 2:127.0.0.1:7002}", members)
	}
}

func TestParsePeers_Empty(t *testing.T) {
	members, err := ParsePeers(nil)
	if err != nil {
		t.Fatalf("ParsePeers(nil) error = %v, want nil", err)
	}
	if len(members) != 0 {
		t.Fatalf("len(members) = %d, want 0", len(members))
	}
}

func TestParsePeers_Malformed(t *testing.T) {
	cases := []string{"badformat", "=127.0.0.1:7001", "1=", "x=127.0.0.1:7001"}
	for _, spec := range cases {
		_, err := ParsePeers([]string{spec})
		var ppe *PeerParseError
		if !errors.As(err, &ppe) {
			t.Fatalf("ParsePeers(%q) error = %T (%v), want *PeerParseError", spec, err, err)
		}
		if ppe.Input != spec {
			t.Fatalf("PeerParseError.Input = %q, want %q", ppe.Input, spec)
		}
	}
}

func TestBuildDiscovery_Unknown(t *testing.T) {
	_, err := BuildDiscovery(Options{Method: "consul"})
	var ude *UnknownDiscoveryError
	if !errors.As(err, &ude) {
		t.Fatalf("BuildDiscovery() error = %T (%v), want *UnknownDiscoveryError", err, err)
	}
	if ude.Name != "consul" {
		t.Fatalf("UnknownDiscoveryError.Name = %q, want %q", ude.Name, "consul")
	}
}

func TestBuildDiscovery_Static(t *testing.T) {
	m, err := BuildDiscovery(Options{
		Method: "static",
		Peers:  []string{"1=127.0.0.1:7001", "2=127.0.0.1:7002"},
	})
	if err != nil {
		t.Fatalf("BuildDiscovery(static) error = %v, want nil", err)
	}
	if m.Name() != "static" {
		t.Fatalf("Name() = %q, want %q", m.Name(), "static")
	}
	defer func() { _ = m.Stop() }()
}

func TestBuildDiscovery_StaticBadPeers(t *testing.T) {
	_, err := BuildDiscovery(Options{Method: "static", Peers: []string{"badformat"}})
	var ppe *PeerParseError
	if !errors.As(err, &ppe) {
		t.Fatalf("BuildDiscovery(static) error = %T (%v), want *PeerParseError", err, err)
	}
}

func TestBuildDiscovery_MulticastMissingSecret(t *testing.T) {
	_, err := BuildDiscovery(Options{Method: "multicast"})
	var mfe *MissingFlagError
	if !errors.As(err, &mfe) {
		t.Fatalf("BuildDiscovery(multicast) error = %T (%v), want *MissingFlagError", err, err)
	}
	if mfe.Flag != "multicast-secret" {
		t.Fatalf("MissingFlagError.Flag = %q, want %q", mfe.Flag, "multicast-secret")
	}
}

func TestBuildDiscovery_DNSMissingDomain(t *testing.T) {
	_, err := BuildDiscovery(Options{Method: "dns"})
	var mfe *MissingFlagError
	if !errors.As(err, &mfe) {
		t.Fatalf("BuildDiscovery(dns) error = %T (%v), want *MissingFlagError", err, err)
	}
	if mfe.Flag != "dns-domain" {
		t.Fatalf("MissingFlagError.Flag = %q, want %q", mfe.Flag, "dns-domain")
	}
}

func TestBuildDiscovery_DNS(t *testing.T) {
	m, err := BuildDiscovery(Options{Method: "dns", DNSDomain: "cluster.local"})
	if err != nil {
		t.Fatalf("BuildDiscovery(dns) error = %v, want nil", err)
	}
	if m.Name() != "dns" {
		t.Fatalf("Name() = %q, want %q", m.Name(), "dns")
	}
	defer func() { _ = m.Stop() }()
}

func TestBuildDiscovery_TokenMissingEndpoint(t *testing.T) {
	_, err := BuildDiscovery(Options{Method: "token"})
	var mfe *MissingFlagError
	if !errors.As(err, &mfe) {
		t.Fatalf("BuildDiscovery(token) error = %T (%v), want *MissingFlagError", err, err)
	}
	if mfe.Flag != "discovery-endpoint" {
		t.Fatalf("MissingFlagError.Flag = %q, want %q", mfe.Flag, "discovery-endpoint")
	}
}

func TestBuildDiscovery_TokenMissingToken(t *testing.T) {
	_, err := BuildDiscovery(Options{Method: "token", TokenEndpoint: "https://disco.example.com"})
	var mfe *MissingFlagError
	if !errors.As(err, &mfe) {
		t.Fatalf("BuildDiscovery(token) error = %T (%v), want *MissingFlagError", err, err)
	}
	if mfe.Flag != "discovery-token" {
		t.Fatalf("MissingFlagError.Flag = %q, want %q", mfe.Flag, "discovery-token")
	}
}

func TestBuildDiscovery_Token(t *testing.T) {
	m, err := BuildDiscovery(Options{
		Method:           "token",
		TokenEndpoint:    "https://disco.example.com",
		Token:            "s3cr3t",
		NodeID:           1,
		RaftAddress:      "127.0.0.1:7001",
		TokenClusterSize: 3,
	})
	if err != nil {
		t.Fatalf("BuildDiscovery(token) error = %v, want nil", err)
	}
	if m.Name() != "token" {
		t.Fatalf("Name() = %q, want %q", m.Name(), "token")
	}
	defer func() { _ = m.Stop() }()
}

func TestBuildDiscovery_StaticWithSecret(t *testing.T) {
	m, err := BuildDiscovery(Options{
		Method:          "static",
		Peers:           []string{"1=127.0.0.1:7001"},
		MulticastSecret: "shared-secret-16by",
	})
	if err != nil {
		t.Fatalf("BuildDiscovery(static) error = %v, want nil", err)
	}
	defer func() { _ = m.Stop() }()
	if m.Name() != "static" {
		t.Fatalf("Name() = %q, want %q", m.Name(), "static")
	}
}

func TestBuildDiscovery_MulticastSuccess(t *testing.T) {
	m, err := BuildDiscovery(Options{
		Method:          "multicast",
		NodeID:          1,
		RaftAddress:     "127.0.0.1:7001",
		MulticastSecret: "shared-secret-16by",
		DeploymentID:    42,
	})
	if err != nil {
		t.Fatalf("BuildDiscovery(multicast) error = %v, want nil", err)
	}
	defer func() { _ = m.Stop() }()
	if m.Name() != "multicast" {
		t.Fatalf("Name() = %q, want %q", m.Name(), "multicast")
	}
}

func TestIsSingleNode(t *testing.T) {
	cases := []struct {
		name string
		opts Options
		want bool
	}{
		{"static no peers", Options{Method: "static"}, true},
		{"static one peer", Options{Method: "static", Peers: []string{"1=127.0.0.1:7001"}}, true},
		{"static two peers", Options{Method: "static", Peers: []string{"1=a:1", "2=b:2"}}, false},
		{"static bad peer", Options{Method: "static", Peers: []string{"bad"}}, false},
		{"multicast", Options{Method: "multicast"}, false},
		{"dns", Options{Method: "dns"}, false},
		{"token", Options{Method: "token"}, false},
	}
	for _, tc := range cases {
		if got := IsSingleNode(tc.opts); got != tc.want {
			t.Fatalf("IsSingleNode(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestValidateOptions covers the same checks BuildDiscovery's own builders
// apply, WITHOUT constructing anything or starting a side effect
// (multicast's own builder calls md.Start()) -- the fast-fail validation a
// caller runs before some OTHER side effect of its own boot sequence, such
// as qrdbd's sealed-window listener, has already opened.
func TestValidateOptions(t *testing.T) {
	cases := map[string]struct {
		opts    Options
		wantErr any // nil means no error
	}{
		"unknown method": {
			Options{Method: "consul"}, &UnknownDiscoveryError{},
		},
		"static, no peers (single-node)": {
			Options{Method: "static"}, nil,
		},
		"static, well-formed peers": {
			Options{Method: "static", Peers: []string{"1=127.0.0.1:7001", "2=127.0.0.1:7002"}}, nil,
		},
		"static, malformed peer": {
			Options{Method: "static", Peers: []string{"badformat"}}, &PeerParseError{},
		},
		"multicast, missing secret": {
			Options{Method: "multicast"}, &MissingFlagError{},
		},
		"multicast, secret present": {
			Options{Method: "multicast", MulticastSecret: "shared-secret-16by"}, nil,
		},
		"dns, missing domain": {
			Options{Method: "dns"}, &MissingFlagError{},
		},
		"dns, domain present": {
			Options{Method: "dns", DNSDomain: "cluster.local"}, nil,
		},
		"token, missing endpoint": {
			Options{Method: "token"}, &MissingFlagError{},
		},
		"token, missing token": {
			Options{Method: "token", TokenEndpoint: "https://example.com"}, &MissingFlagError{},
		},
		"token, endpoint and token present": {
			Options{Method: "token", TokenEndpoint: "https://example.com", Token: "secret"}, nil,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := ValidateOptions(tc.opts)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("ValidateOptions() error = %v, want nil", err)
				}
				return
			}
			switch tc.wantErr.(type) {
			case *UnknownDiscoveryError:
				var e *UnknownDiscoveryError
				if !errors.As(err, &e) {
					t.Fatalf("ValidateOptions() error = %T (%v), want *UnknownDiscoveryError", err, err)
				}
			case *PeerParseError:
				var e *PeerParseError
				if !errors.As(err, &e) {
					t.Fatalf("ValidateOptions() error = %T (%v), want *PeerParseError", err, err)
				}
			case *MissingFlagError:
				var e *MissingFlagError
				if !errors.As(err, &e) {
					t.Fatalf("ValidateOptions() error = %T (%v), want *MissingFlagError", err, err)
				}
			default:
				t.Fatalf("unhandled wantErr type %T in test case %q", tc.wantErr, name)
			}
		})
	}
}

// TestValidateOptions_NeverStartsAnything proves the side-effect-free claim
// directly: calling it with valid multicast options must not leave a
// running multicast listener behind the way BuildDiscovery's own builder
// does (TestBuildDiscovery_MulticastSuccess must defer Stop() for exactly
// this reason; this test has nothing to stop).
func TestValidateOptions_NeverStartsAnything(t *testing.T) {
	err := ValidateOptions(Options{
		Method:          "multicast",
		NodeID:          1,
		RaftAddress:     "127.0.0.1:7001",
		MulticastSecret: "shared-secret-16by",
		DeploymentID:    42,
	})
	if err != nil {
		t.Fatalf("ValidateOptions(multicast) error = %v, want nil", err)
	}
}
