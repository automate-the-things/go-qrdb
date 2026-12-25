// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"crypto/cipher"
	"crypto/sha256"
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// The backup envelope golden fixtures, all at envelopeFormatVersion, are
// what CreateBackup writes for an encrypted backup under a fixed test DEK:
//
//   - backup-shard: one shard's stored bytes (nonce ‖ AES-256-GCM
//     ciphertext, AAD buildShardAAD);
//   - backup-manifest: the manifest plaintext (JSON), which records the
//     shard's digest, before sealManifest seals it;
//   - backup-envelope: the JSON-encoded BackupEnvelope a sink stores, its
//     SealedManifest sealed under buildManifestAAD.
//
// AES-GCM draws a random nonce, so the sealed bytes come from the fixtures;
// the guard re-encodes them byte for byte and opens every fixture with the
// fixed DEK, which proves both AAD shapes are unchanged.
const (
	backupShardFormat     = "backup-shard"
	backupManifestFormat  = "backup-manifest"
	backupEnvelopeFormat  = "backup-envelope"
	backupVersionConst    = "service.envelopeFormatVersion"
	goldenBackupID        = "backup-golden-0001"
	goldenBackupDest      = "s3://backups/golden"
	goldenBackupShardID   = uint64(7)
	goldenBackupShardData = "shard-7-snapshot-bytes"
	goldenBackupProvider  = "software"
	goldenBackupKeyRef    = "backup-kek-golden"
	goldenBackupWrapped   = "opaque-provider-wrapped-dek"
)

func goldenBackupGCM(t *testing.T) cipher.AEAD {
	t.Helper()
	dek := sha256.Sum256([]byte("qrdb backup-envelope golden fixture DEK"))
	gcm, err := newShardGCM(dek[:])
	if err != nil {
		t.Fatalf("newShardGCM: %v", err)
	}
	return gcm
}

func goldenBackupManifest(storedShard []byte) *backupManifest {
	return &backupManifest{
		FormatVersion: envelopeFormatVersion,
		Algorithm:     manifestAlgorithm,
		ProviderID:    goldenBackupProvider,
		KeyRef:        goldenBackupKeyRef,
		BackupID:      goldenBackupID,
		Destination:   goldenBackupDest,
		Shards:        buildManifestShards([]uint64{goldenBackupShardID}, map[uint64][]byte{goldenBackupShardID: storedShard}),
	}
}

func goldenShardAAD(version uint32) []byte {
	return buildShardAAD(goldenBackupID, goldenBackupDest, goldenBackupShardID, version)
}

func backupAdvice() string {
	return formatgolden.Advice(backupEnvelopeFormat, backupVersionConst)
}

// TestBackupEnvelopeGolden_Current guards the shard, manifest and envelope
// bytes an encrypted backup is written with at envelopeFormatVersion.
func TestBackupEnvelopeGolden_Current(t *testing.T) {
	gcm := goldenBackupGCM(t)
	v := uint64(envelopeFormatVersion)

	shard := formatgolden.Value(t, backupShardFormat, v, "bin",
		func(b []byte) ([]byte, error) { return decryptShardThenKeep(gcm, b) },
		func() []byte {
			ct, err := encryptShard(gcm, goldenShardAAD(envelopeFormatVersion), []byte(goldenBackupShardData))
			if err != nil {
				t.Fatalf("encryptShard: %v", err)
			}
			return ct
		})
	formatgolden.Current(t, backupShardFormat, backupVersionConst, v, "bin", shard)

	manifest := goldenBackupManifest(shard)
	plain, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	formatgolden.Current(t, backupManifestFormat, backupVersionConst, v, "json", plain)

	env := formatgolden.Value(t, backupEnvelopeFormat, v, "json",
		func(b []byte) (*BackupEnvelope, error) {
			var e BackupEnvelope
			return &e, json.Unmarshal(b, &e)
		},
		func() *BackupEnvelope {
			sealed, err := sealManifest(gcm, manifest, buildManifestAAD(goldenBackupID, goldenBackupDest, envelopeFormatVersion))
			if err != nil {
				t.Fatalf("sealManifest: %v", err)
			}
			return &BackupEnvelope{
				FormatVersion:  envelopeFormatVersion,
				ProviderID:     goldenBackupProvider,
				KeyRef:         goldenBackupKeyRef,
				WrappedDEK:     []byte(goldenBackupWrapped),
				SealedManifest: sealed,
			}
		})
	encoded, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	formatgolden.Current(t, backupEnvelopeFormat, backupVersionConst, v, "json", encoded)

	// The sealed sizes the current encoder produces match the fixtures'.
	fresh, err := sealManifest(gcm, manifest, buildManifestAAD(goldenBackupID, goldenBackupDest, envelopeFormatVersion))
	if err != nil {
		t.Fatalf("sealManifest: %v", err)
	}
	if len(fresh) != len(env.SealedManifest) {
		t.Fatalf("sealed manifest length %d, golden fixture length %d.\n%s", len(fresh), len(env.SealedManifest), backupAdvice())
	}
}

// decryptShardThenKeep checks a stored shard opens under the golden AAD and
// returns the stored bytes unchanged.
func decryptShardThenKeep(gcm cipher.AEAD, stored []byte) ([]byte, error) {
	if _, err := decryptShard(gcm, goldenShardAAD(envelopeFormatVersion), stored); err != nil {
		return nil, err
	}
	return stored, nil
}

// TestBackupEnvelopeGolden_Fixtures reads every checked-in backup
// envelope, manifest and shard fixture with current code.
func TestBackupEnvelopeGolden_Fixtures(t *testing.T) {
	gcm := goldenBackupGCM(t)
	shards := map[uint64][]byte{}
	for _, f := range formatgolden.Fixtures(t, backupShardFormat) {
		pt, err := decryptShard(gcm, goldenShardAAD(uint32(f.Version)), f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, backupShardFormat, backupVersionConst, f, err)
		}
		formatgolden.Field(t, backupShardFormat, backupVersionConst, f, "shard plaintext", string(pt), goldenBackupShardData)
		shards[f.Version] = f.Data
	}

	checkManifest := func(f formatgolden.Fixture, m *backupManifest) {
		t.Helper()
		field := func(name string, got, want any) {
			t.Helper()
			formatgolden.Field(t, backupManifestFormat, backupVersionConst, f, name, got, want)
		}
		field("format_version", m.FormatVersion, f.Version)
		field("algorithm", m.Algorithm, manifestAlgorithm)
		field("provider_id", m.ProviderID, goldenBackupProvider)
		field("key_ref", m.KeyRef, goldenBackupKeyRef)
		field("backup_id", m.BackupID, goldenBackupID)
		field("destination", m.Destination, goldenBackupDest)
		field("shards", len(m.Shards), 1)
		field("shard_id", m.Shards[0].ShardID, goldenBackupShardID)
		field("shard digest", m.Shards[0].Digest, shardDigest(shards[f.Version]))
	}

	for _, f := range formatgolden.Fixtures(t, backupManifestFormat) {
		var m backupManifest
		if err := json.Unmarshal(f.Data, &m); err != nil {
			formatgolden.DecodeFailed(t, backupManifestFormat, backupVersionConst, f, err)
		}
		checkManifest(f, &m)
	}

	for _, f := range formatgolden.Fixtures(t, backupEnvelopeFormat) {
		var env BackupEnvelope
		if err := json.Unmarshal(f.Data, &env); err != nil {
			formatgolden.DecodeFailed(t, backupEnvelopeFormat, backupVersionConst, f, err)
		}
		field := func(name string, got, want any) {
			t.Helper()
			formatgolden.Field(t, backupEnvelopeFormat, backupVersionConst, f, name, got, want)
		}
		field("FormatVersion", env.FormatVersion, f.Version)
		field("ProviderID", env.ProviderID, goldenBackupProvider)
		field("KeyRef", env.KeyRef, goldenBackupKeyRef)
		field("WrappedDEK", string(env.WrappedDEK), goldenBackupWrapped)
		m, err := openManifest(gcm, env.SealedManifest, buildManifestAAD(goldenBackupID, goldenBackupDest, env.FormatVersion), goldenBackupID)
		if err != nil {
			formatgolden.DecodeFailed(t, backupEnvelopeFormat, backupVersionConst, f, err)
		}
		checkManifest(f, m)
	}
}
