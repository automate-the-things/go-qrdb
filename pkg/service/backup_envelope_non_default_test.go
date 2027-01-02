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

package service

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// storedBackups is a BackupSink that holds one backup, its envelope in the
// stored form. The methods it does not define are not called.
type storedBackups struct {
	BackupSink
	info     BackupInfo
	shards   map[uint64][]byte
	envelope []byte
}

func (s *storedBackups) Write(_ context.Context, info BackupInfo, shards map[uint64][]byte, envelope *BackupEnvelope) error {
	stored, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	s.info, s.shards, s.envelope = info, maps.Clone(shards), stored
	return nil
}

func (s *storedBackups) ReadInfo(context.Context, string) (*BackupInfo, error) {
	info := s.info
	return &info, nil
}

func (s *storedBackups) ReadShards(context.Context, string) (map[uint64][]byte, error) {
	return maps.Clone(s.shards), nil
}

func (s *storedBackups) ReadEnvelope(context.Context, string) (*BackupEnvelope, error) {
	envelope := new(BackupEnvelope)
	return envelope, json.Unmarshal(s.envelope, envelope)
}

// TestBackupEnvelope_NonDefaultRoundTripsAfterReopen: a backup taken under an
// AEAD that is not the default is opened and restored by a service started
// later over the same sink, which takes backups with the default. In FIPS mode
// no such backup is taken.
func TestBackupEnvelope_NonDefaultRoundTripsAfterReopen(t *testing.T) {
	ctx := context.Background()
	sink := &storedBackups{}
	open := func(shards *mockSnapshotProvider) *BackupService {
		t.Helper()
		return mustNewBackupService(t, shards, WithBackupSink(sink),
			WithKeyWrapProvider(&fakeKeyWrapProvider{id: "counting"})).(*BackupService)
	}
	shards := newMockSnapshotProvider()
	svc := open(shards)
	svc.algorithms = algparams.Selection{AEAD: algparams.ChaCha20Poly1305}
	created, err := svc.CreateBackup(ctx, BackupOptions{
		Destination:   "/backups/non-default",
		KeyProviderID: "counting",
		KeyRef:        "kek",
	})
	if quicraftseal.FIPSEnabled() {
		var unsupported *algparams.UnsupportedAlgorithmError
		if !errors.As(err, &unsupported) || !unsupported.FIPS {
			t.Fatalf("CreateBackup in FIPS mode: %v, want the FIPS refusal", err)
		}
		if sink.envelope != nil {
			t.Fatal("a refused backup was stored")
		}
		return
	}
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	restored := newMockSnapshotProvider()
	reopened := open(restored)
	entry, err := reopened.loadEntry(ctx, created.ID)
	if err != nil {
		t.Fatalf("loadEntry: %v", err)
	}
	h, err := envelopeAlgorithms(entry)
	if want := (algparams.Header{AEAD: algparams.ChaCha20Poly1305}); err != nil || h != want {
		t.Fatalf("header = %+v, %v; want %+v", h, err, want)
	}
	for id, want := range shards.shards {
		got, err := reopened.DecryptBackupShard(ctx, created.ID, id, "", false)
		if err != nil || string(got) != string(want) {
			t.Errorf("DecryptBackupShard(%d) = %q, %v; want %q", id, got, err, want)
		}
	}
	if _, err := reopened.RestoreBackup(ctx, RestoreOptions{BackupID: created.ID}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if n := int(restored.restoreCalls.Load()); n != len(shards.shards) {
		t.Errorf("%d shards restored, want %d", n, len(shards.shards))
	}
}

// TestStandaloneBackup_NonDefaultAEADOpensByItsHeader: every unit of a
// standalone backup taken under an AEAD that is not the default, a tenant's
// under its own key included, opens with the AEAD the envelope names. In FIPS
// mode no such backup is taken.
func TestStandaloneBackup_NonDefaultAEADOpensByItsHeader(t *testing.T) {
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/k", "v", src.system, src.tenants["acme"])
	svc := newStandaloneService(t, src.provider())
	svc.algorithms = algparams.Selection{AEAD: algparams.ChaCha20Poly1305}
	info, err := svc.CreateBackup(t.Context(), standaloneOpts(t))
	if quicraftseal.FIPSEnabled() {
		var unsupported *algparams.UnsupportedAlgorithmError
		if !errors.As(err, &unsupported) || !unsupported.FIPS {
			t.Fatalf("CreateBackup in FIPS mode: %v, want the FIPS refusal", err)
		}
		return
	}
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	svc.algorithms = algparams.Selection{}

	entry, err := svc.loadEntry(t.Context(), info.ID)
	if err != nil {
		t.Fatalf("loadEntry: %v", err)
	}
	h, err := envelopeAlgorithms(entry)
	if want := (algparams.Header{AEAD: algparams.ChaCha20Poly1305}); err != nil || h != want {
		t.Fatalf("header = %+v, %v; want %+v", h, err, want)
	}
	_, units := openStandaloneBackup(t, svc, info.ID)
	for _, name := range []string{"system", "tenant/acme"} {
		if got := unitRecords(t, units[name])["default/k"]; got != "v" {
			t.Errorf("unit %s holds %q, want %q", name, got, "v")
		}
	}
}

// TestTenantExportImport_SelectionLeavesTheBundleAEAD: a tenant bundle has no
// algorithm header, so a service that takes its backups under another AEAD
// still exports one that every importer reads.
func TestTenantExportImport_SelectionLeavesTheBundleAEAD(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC9)
	signer := newTestTenantBundleSigner(t)
	exporter := newTenantExportService(t, signer)
	exporter.algorithms = algparams.Selection{AEAD: algparams.ChaCha20Poly1305}
	res := exportAcme(t, exporter, keyRef)

	dst := &memTenantTarget{}
	if _, err := newTenantExportService(t, signer).ImportTenant(t.Context(), dst, ImportTenantOptions{
		Bundle: res.Bundle, Isolation: tenant.IsolationPrefix,
	}); err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	assertAcmeContent(t, dst)
}
