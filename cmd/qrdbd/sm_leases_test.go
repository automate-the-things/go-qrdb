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
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestBuildSMCreateFunc_RegistryTypesKeepTheNodesLeases: every registry
// sm_type is built with the node's lessor, so the leader's expiry sweeper,
// which watches that lessor, sees their leases; a type that cannot keep
// leases is refused at start with SMLeasesUnsupportedError, naming the
// remedy, rather than run without the lease-backed membership a cluster needs.
func TestBuildSMCreateFunc_RegistryTypesKeepTheNodesLeases(t *testing.T) {
	for _, smType := range []string{"memory", "standard", "concurrent", "highperf"} {
		t.Run(smType, func(t *testing.T) {
			lr := lease.NewLessor()
			f := &startFlags{Config: qrdbconfig.Config{Raft: qrdbconfig.RaftConfig{SMType: smType, DataDir: t.TempDir()}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}}
			createFn, err := buildSMCreateFunc(f, atrest.New(nil), lr, watch.NewHub())
			if err != nil {
				t.Fatalf("buildSMCreateFunc(%s): %v", smType, err)
			}
			machine := createFn(1, 1)
			reader, ok := machine.(interface {
				Lookup(context.Context, interface{}) (interface{}, error)
			})
			if !ok {
				t.Fatalf("%T exposes no Lookup", machine)
			}
			if _, err := lr.Grant(nopLeaseWriter{}, 30); err != nil {
				t.Fatal(err)
			}
			leases, err := reader.Lookup(context.Background(), lease.LeasesQuery{})
			if err != nil || len(leases.([]*lease.Lease)) != 1 {
				t.Fatalf("the state machine does not read the node's lessor: %v, %v", leases, err)
			}
		})
	}

	f := &startFlags{Config: qrdbconfig.Config{Raft: qrdbconfig.RaftConfig{SMType: "regular", DataDir: t.TempDir()}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}}
	_, err := buildSMCreateFunc(f, atrest.New(nil), lease.NewLessor(), watch.NewHub())
	var unsupported *SMLeasesUnsupportedError
	if !errors.As(err, &unsupported) || unsupported.SMType != "regular" {
		t.Fatalf("buildSMCreateFunc(regular) = %v; want *SMLeasesUnsupportedError", err)
	}
	var notKV *statemachine.KVOptionsNotApplicableError
	if !errors.As(err, &notKV) || !strings.Contains(err.Error(), "--raft-sm-type standard") {
		t.Fatalf("the refusal %q does not carry the registry's cause and the remedy", err)
	}
}

// nopLeaseWriter discards lease-table writes: the test grants straight into
// the lessor to see whether the state machine reads the same one.
type nopLeaseWriter struct{}

func (nopLeaseWriter) Set(_, _ []byte) error { return nil }
func (nopLeaseWriter) Delete(_ []byte) error { return nil }

var _ lease.Writer = nopLeaseWriter{}
