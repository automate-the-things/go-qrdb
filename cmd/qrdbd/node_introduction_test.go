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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/nodeintro"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// leaderless is the Raft host of a node that waits to be added.
type leaderless struct{}

func (leaderless) LeaderID(uint64) (uint64, bool, error) { return 0, false, nil }

// A daemon started with --join introduces itself to a peer it was given, by its
// own number and address, over mutual TLS with its own certificate. Any other
// daemon asks nobody.
func TestIntroduceWaitingNode_OnlyAJoiningNodeAsks(t *testing.T) {
	const selfAddr, peerAddr = "two.example:1", "one.example:1"
	dir := t.TempDir()
	ca, err := qrdbdharness.NewCA(dir)
	if err != nil {
		t.Fatalf("NewCA: %v", err)
	}
	caPEM, err := os.ReadFile(ca.CertPath)
	if err != nil {
		t.Fatalf("read the CA: %v", err)
	}
	issue := func(name, addr string) *qrdbdharness.KeyPair {
		kp, err := ca.Issue(filepath.Join(dir, name), qrdbdharness.WithSubject(name, "raft"), qrdbdharness.WithServerAuth(),
			qrdbdharness.WithURISAN(spiffe.NodeURI("qrdb.cluster", addr)))
		if err != nil {
			t.Fatalf("Issue(%s): %v", name, err)
		}
		return kp
	}
	memberKP, waitingKP := issue("member", peerAddr), issue("waiting", selfAddr)
	memberCert, err := memberKP.TLSCertificate()
	if err != nil {
		t.Fatalf("TLSCertificate: %v", err)
	}
	want, err := cluster.MemberIdentityFromPEM(waitingKP.CertPEM)
	if err != nil {
		t.Fatalf("MemberIdentityFromPEM: %v", err)
	}

	type heard struct {
		path, identity string
		says           nodeintro.Introduction
	}
	asked := make(chan heard, 8)
	member := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := heard{path: r.URL.Path, identity: cluster.MemberIdentityFromCertificate(r.TLS.PeerCertificates[0])}
		if err := json.NewDecoder(r.Body).Decode(&h.says); err != nil {
			t.Errorf("introduction body: %v", err)
		}
		asked <- h
		_ = json.NewEncoder(w).Encode(nodeintro.IntroductionAnswer{})
	}))
	// A member's listener selects the wire version of the node-to-node calls in
	// the handshake, and a waiting node asks no server that does not.
	keydelivery.ServeHTTP1Protocols(member.Config, nodeintro.Protocols...)
	member.TLS = &tls.Config{Certificates: []tls.Certificate{memberCert}, ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs: ca.Pool, NextProtos: nodeintro.Protocols, MinVersion: tls.VersionTLS13}
	member.StartTLS()
	t.Cleanup(member.Close)

	joining := func() *startFlags {
		return &startFlags{join: true, replicaID: 2, raftAddress: selfAddr, adminPort: 1, discoveryMethod: "static",
			peers:         []string{"1=" + peerAddr, "2=" + selfAddr},
			peerAdminURLs: map[string]string{peerAddr: member.URL}}
	}
	bundle := &TLSBundle{CACertPEM: caPEM, CertPEM: waitingKP.CertPEM, KeyPEM: waitingKP.KeyPEM, CACertPool: ca.Pool}

	founder, alone, unparsable := joining(), joining(), joining()
	founder.join = false
	alone.peers = nil
	unparsable.peers = []string{"no peer", "2=" + selfAddr}
	for name, tc := range map[string]struct {
		flags  *startFlags
		bundle *TLSBundle
	}{
		"a founder":              {founder, bundle},
		"a single node":          {alone, bundle},
		"no certificate":         {joining(), nil},
		"unparsable peers":       {unparsable, bundle},
		"an unusable identity":   {joining(), &TLSBundle{CACertPEM: caPEM, CertPEM: []byte("no PEM"), CACertPool: ca.Pool}},
		"no authority to verify": {joining(), &TLSBundle{CACertPEM: caPEM, CertPEM: waitingKP.CertPEM, KeyPEM: waitingKP.KeyPEM}},
	} {
		introduceWaitingNode(t.Context(), tc.flags, leaderless{}, tc.bundle)()
		select {
		case h := <-asked:
			t.Errorf("%s introduced itself: %+v", name, h)
		default:
		}
	}

	stop := introduceWaitingNode(t.Context(), joining(), leaderless{}, bundle)
	defer stop()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	select {
	case h := <-asked:
		if h.path != nodeintro.IntroductionPath || h.identity != want || h.says.ReplicaID != 2 || h.says.Address != selfAddr {
			t.Fatalf("the member heard %+v, want node 2 at %s with identity %s on %s", h, selfAddr, want, nodeintro.IntroductionPath)
		}
	case <-ctx.Done():
		t.Fatal("the joining node did not introduce itself")
	}
}
