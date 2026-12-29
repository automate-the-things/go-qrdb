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
	"os"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// unwrapCounter is a key-wrap provider that counts how often it is asked for a
// key.
type unwrapCounter struct {
	fakeKeyWrapProvider
	unwraps atomic.Int32
}

func (p *unwrapCounter) Unwrap(ctx context.Context, keyRef string, wrapped []byte) ([]byte, error) {
	p.unwraps.Add(1)
	return p.fakeKeyWrapProvider.Unwrap(ctx, keyRef, wrapped)
}

// headerBackup is one encrypted backup held in memory, with what a test needs
// to change its envelope and to see how far a restore of it got.
type headerBackup struct {
	id       string
	svc      *BackupService
	keys     *unwrapCounter
	shards   *mockSnapshotProvider
	envelope *BackupEnvelope
}

func newHeaderBackup(t *testing.T) *headerBackup {
	t.Helper()
	b := &headerBackup{
		keys:   &unwrapCounter{fakeKeyWrapProvider: fakeKeyWrapProvider{id: "counting"}},
		shards: newMockSnapshotProvider(),
	}
	b.svc = mustNewBackupService(t, b.shards, WithKeyWrapProvider(b.keys)).(*BackupService)
	created, err := b.svc.CreateBackup(context.Background(), BackupOptions{
		Destination:   "/backups/algorithm-header",
		KeyProviderID: "counting",
		KeyRef:        "kek",
	})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	b.id = created.ID
	b.envelope = b.svc.backups[created.ID].envelope
	return b
}

// open reads the backup on each path that needs its key and returns the errors.
func (b *headerBackup) open() map[string]error {
	ctx := context.Background()
	_, restoreErr := b.svc.RestoreBackup(ctx, RestoreOptions{BackupID: b.id})
	_, shardErr := b.svc.DecryptBackupShard(ctx, b.id, 1, "", false)
	return map[string]error{"RestoreBackup": restoreErr, "DecryptBackupShard": shardErr}
}

// storedHeader returns the stored form of h.
func storedHeader(t *testing.T, h algparams.Header) []byte {
	t.Helper()
	stored, err := h.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return stored
}

// TestBackupEnvelope_HeaderReadBeforeManifestOpens: the envelope names its
// AEAD where it can be read with no key, and the manifest names none. What the
// header says is judged before the manifest is opened and before a key is
// asked for.
func TestBackupEnvelope_HeaderReadBeforeManifestOpens(t *testing.T) {
	b := newHeaderBackup(t)
	h, err := envelopeAlgorithms(b.svc.backups[b.id])
	if err != nil {
		t.Fatalf("envelopeAlgorithms: %v", err)
	}
	if want := (algparams.Header{AEAD: algparams.AES256GCM}); h != want {
		t.Fatalf("header = %+v, want %+v", h, want)
	}
	if n := b.keys.unwraps.Load(); n != 0 {
		t.Fatalf("reading the header asked for the key %d times", n)
	}

	_, manifest, err := b.svc.resolveManifest(context.Background(), b.svc.backups[b.id], "")
	if err != nil {
		t.Fatalf("resolveManifest: %v", err)
	}
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if _, ok := fields["algorithm"]; ok {
		t.Error("the manifest still names an algorithm")
	}

	// Both the header and the manifest are bad: the header's error is the one
	// returned, and no key was asked for.
	b.keys.unwraps.Store(0)
	b.envelope.AlgorithmHeader = []byte("\x01\x07unknown\x00\x00\x00\x00")
	b.envelope.SealedManifest = nil
	for path, err := range b.open() {
		var unsupported *algparams.UnsupportedAlgorithmError
		if !errors.As(err, &unsupported) || unsupported.Name != "unknown" {
			t.Errorf("%s = %v, want *algparams.UnsupportedAlgorithmError", path, err)
		}
	}
	if n := b.keys.unwraps.Load(); n != 0 {
		t.Errorf("an algorithm this build does not have still asked for the key %d times", n)
	}
}

// TestBackupEnvelope_Version1Refused: the envelope of an earlier build is
// refused by its version, before a key is asked for and with nothing imported.
func TestBackupEnvelope_Version1Refused(t *testing.T) {
	data, err := os.ReadFile(formatgolden.Path(backupEnvelopeFormat, 1, "json"))
	if err != nil {
		t.Fatalf("read the version 1 envelope: %v", err)
	}
	b := newHeaderBackup(t)
	*b.envelope = BackupEnvelope{}
	if err := json.Unmarshal(data, b.envelope); err != nil {
		t.Fatalf("unmarshal the version 1 envelope: %v", err)
	}
	for path, err := range b.open() {
		var refused *BackupEnvelopeVersionError
		if !errors.As(err, &refused) {
			t.Errorf("%s = %v (%T), want *BackupEnvelopeVersionError", path, err, err)
			continue
		}
		if refused.FormatVersion != 1 || refused.BackupID != b.id {
			t.Errorf("%s refused %+v, want version 1 of %s", path, refused, b.id)
		}
	}
	if n := b.keys.unwraps.Load(); n != 0 {
		t.Errorf("a version 1 envelope asked for the key %d times", n)
	}
	if n := b.shards.restoreCalls.Load(); n != 0 {
		t.Errorf("a version 1 envelope imported %d shards", n)
	}
}

// TestBackupRestore_TamperedHeaderRefused: a header that is not the one the
// backup was sealed under restores nothing. One that cannot be read never
// reaches the key; one that can, and names the same AEAD, fails the
// authentication of the manifest and of every shard.
func TestBackupRestore_TamperedHeaderRefused(t *testing.T) {
	good := storedHeader(t, algparams.Header{AEAD: algparams.AES256GCM})
	as := func(target any) func(error) bool {
		return func(err error) bool { return errors.As(err, target) }
	}
	for name, tc := range map[string]struct {
		header   []byte
		want     func(error) bool
		wantsKey bool
	}{
		"missing":        {nil, as(new(*algparams.MissingHeaderError)), false},
		"cut short":      {good[:len(good)-1], as(new(*algparams.MalformedHeaderError)), false},
		"trailing bytes": {append(slices.Clone(good), 0), as(new(*algparams.MalformedHeaderError)), false},
		"unknown name": {
			append([]byte("\x01\x0bAES-256-GCX"), 0, 0, 0, 0),
			as(new(*algparams.UnsupportedAlgorithmError)), false,
		},
		"no AEAD": {
			storedHeader(t, algparams.Header{MAC: algparams.HMACSHA256}),
			as(new(*algparams.UnsupportedAlgorithmError)), false,
		},
		"valid but changed": {
			storedHeader(t, algparams.Header{AEAD: algparams.AES256GCM, MAC: algparams.HMACSHA256}),
			as(new(*BackupManifestInvalidError)), true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			b := newHeaderBackup(t)
			b.envelope.AlgorithmHeader = tc.header
			for path, err := range b.open() {
				if !tc.want(err) {
					t.Errorf("%s = %v (%T), want the refusal of a header that is %s", path, err, err, name)
				}
			}
			if asked := b.keys.unwraps.Load() != 0; asked != tc.wantsKey {
				t.Errorf("asked for the key = %v, want %v", asked, tc.wantsKey)
			}
			if n := b.shards.restoreCalls.Load(); n != 0 {
				t.Errorf("%d shards were imported", n)
			}
		})
	}

	// The shards are bound to the header by themselves, not only through the
	// manifest that lists them.
	b := newHeaderBackup(t)
	entry := b.svc.backups[b.id]
	aead, manifest, err := b.svc.resolveManifest(context.Background(), entry, "")
	if err != nil {
		t.Fatalf("resolveManifest: %v", err)
	}
	b.envelope.AlgorithmHeader = storedHeader(t, algparams.Header{AEAD: algparams.AES256GCM, MAC: algparams.HMACSHA256})
	var integrity *BackupShardIntegrityError
	if _, err := b.svc.verifyAndDecryptShard(entry, manifestDigests(manifest), aead, 1); !errors.As(err, &integrity) {
		t.Errorf("a shard under a changed header = %v, want *BackupShardIntegrityError", err)
	}
}
