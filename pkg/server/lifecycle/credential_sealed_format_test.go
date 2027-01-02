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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestCredentialSealedFormatRequired_ActiveWithoutACluster(t *testing.T) {
	if required := CredentialSealedFormatRequired(nil); required != nil {
		t.Fatalf("CredentialSealedFormatRequired(nil) = %v, want nil (active)", required())
	}
	if required := CredentialSealedFormatRequired(newStandaloneHost()); required != nil {
		t.Fatalf("CredentialSealedFormatRequired(standalone) = %v, want nil (active)", required())
	}
}

func TestCredentialSealedFormatRequired_PlaintextOnAnUngatedCluster(t *testing.T) {
	if CredentialSealedFormatRequired(&membershipHost{})() {
		t.Fatal("sealed format active on a cluster that gates no features, want plaintext")
	}
}

func TestCredentialSealedFormatRequired_FollowsTheGate(t *testing.T) {
	for _, enabled := range [][]feature.Feature{
		{featuregate.TenantUndo},
		{featuregate.CredentialSealedValues},
		{featuregate.CredentialAlgorithmHeader},
	} {
		if CredentialSealedFormatRequired(gatedHostWith(enabled...))() {
			t.Fatalf("sealed format active with only %v, want plaintext", enabled)
		}
	}
	if !CredentialSealedFormatRequired(gatedHostWith(featuregate.CredentialSealedValues, featuregate.CredentialAlgorithmHeader))() {
		t.Fatalf("sealed format inactive after %s and %s activated", featuregate.CredentialSealedValues, featuregate.CredentialAlgorithmHeader)
	}
}

func gatedHostWith(enabled ...feature.Feature) gatedHost {
	h := gatedHost{enabled: make(map[feature.Feature]bool, len(enabled))}
	for _, f := range enabled {
		h.enabled[f] = true
	}
	return h
}

// credentialFormatHost is a host in one state of the two credential features.
type credentialFormatHost struct {
	name string
	host service.Host
	// sealing is set once values have to be sealed and the lifecycle is
	// admitted, writable once the sealed form may be written.
	sealing, writable bool
}

func credentialFormatHosts() []credentialFormatHost {
	return []credentialFormatHost{
		{"neither feature", gatedHostWith(), false, false},
		{"algorithm header alone", gatedHostWith(featuregate.CredentialAlgorithmHeader), false, false},
		{"sealed values alone", gatedHostWith(featuregate.CredentialSealedValues), true, false},
		{"both features", gatedHostWith(featuregate.CredentialSealedValues, featuregate.CredentialAlgorithmHeader), true, true},
		{"no feature gates", &membershipHost{}, false, false},
		{"standalone", newStandaloneHost(), true, true},
	}
}

// credentialServiceOn returns a service gated as host's lifecycle gates it, and
// the store under it. The store holds "db" with the plaintext versions v1 and
// v2, written before any feature was active.
func credentialServiceOn(t *testing.T, host service.Host) (*credentials.CredentialService, *seal.MemoryBackend) {
	t.Helper()
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	svc, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, mem, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewCredentialService: %v", err)
	}
	gateCredentialFormats(svc, gatedHostWith())
	if err := svc.StoreCredential(ctx, "db", []byte("v1")); err != nil {
		t.Fatalf("store before activation: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "db", credentials.RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour}); err != nil {
		t.Fatalf("rotate before activation: %v", err)
	}
	gateCredentialFormats(svc, host)
	return svc, mem
}

// storedRecords returns every record of mem.
func storedRecords(t *testing.T, mem *seal.MemoryBackend) map[string]string {
	t.Helper()
	keys, err := mem.List(context.Background(), "")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	out := make(map[string]string, len(keys))
	for _, key := range keys {
		value, err := mem.Get(context.Background(), key)
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		out[key] = string(value)
	}
	return out
}

// requireNoSealedRecord fails when records hold a sealed value or a key record.
func requireNoSealedRecord(t *testing.T, records map[string]string) {
	t.Helper()
	for key, value := range records {
		if strings.HasPrefix(value, "QCK") || strings.HasPrefix(key, credentials.KeyringKeyPrefix) {
			t.Fatalf("%s is a sealed value or a key record, want neither", key)
		}
	}
}

// The credential lifecycle waits for credential-sealed-values alone.
func TestGateCredentialFormats_LifecycleOperations(t *testing.T) {
	ctx := context.Background()
	for _, tc := range credentialFormatHosts() {
		t.Run(tc.name, func(t *testing.T) {
			svc, mem := credentialServiceOn(t, tc.host)
			for _, op := range []struct {
				name string
				call func() error
			}{
				{"metadata", func() error { return svc.SetCredentialMetadata(ctx, "db", map[string]string{"k": "v"}) }},
				{"destroy", func() error { return svc.DestroyCredentialVersions(ctx, "db", 1) }},
				{"soft delete", func() error { return svc.SoftDeleteCredential(ctx, "db") }},
				{"undelete", func() error { return svc.UndeleteCredential(ctx, "db") }},
			} {
				err := op.call()
				if tc.sealing && err != nil {
					t.Fatalf("%s: %v, want it applied", op.name, err)
				}
				if !tc.sealing && !errors.Is(err, credentials.ErrLifecycleInactive) {
					t.Fatalf("%s: %v, want ErrLifecycleInactive", op.name, err)
				}
			}
			requireNoSealedRecord(t, storedRecords(t, mem))
		})
	}
}

// A write is stored in plaintext until credential-sealed-values is active. From
// then on it is stored sealed, or refused with nothing stored while
// credential-algorithm-header is not active.
func TestGateCredentialFormats_StoredBytesOfAWrite(t *testing.T) {
	ctx := context.Background()
	for _, tc := range credentialFormatHosts() {
		t.Run(tc.name, func(t *testing.T) {
			svc, mem := credentialServiceOn(t, tc.host)
			before := storedRecords(t, mem)
			err := svc.StoreCredential(ctx, "new", []byte("value"))
			after := storedRecords(t, mem)

			if tc.sealing && !tc.writable {
				var inactive *credentials.LifecycleInactiveError
				if !errors.As(err, &inactive) {
					t.Fatalf("store: %v, want *LifecycleInactiveError", err)
				}
				if !maps.Equal(before, after) {
					t.Fatal("a refused write changed the store")
				}
				return
			}
			if err != nil {
				t.Fatalf("store: %v", err)
			}
			if !tc.sealing {
				requireNoSealedRecord(t, after)
			}
			var stored string
			for key, value := range after {
				if _, old := before[key]; !old && strings.HasSuffix(key, "/new") && !strings.HasPrefix(key, credentials.MetaKeyPrefix) {
					stored = value
				}
			}
			if tc.sealing && !strings.HasPrefix(stored, "QCK2") {
				t.Fatal("the stored value is not in the sealed form with an algorithm header")
			}
			if !tc.sealing && stored != "value" {
				t.Fatalf("stored value = %q, want the plaintext form", stored)
			}
		})
	}
}
