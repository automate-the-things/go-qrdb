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

import "testing"

// A format-version-1 manifest written before run_mode existed came from a
// raft node: opening it must read it as a raft backup, or every raft
// restore of an older backup fails with a run-mode mismatch.
func TestOpenManifest_LegacyManifestWithoutRunModeIsRaft(t *testing.T) {
	gcm := goldenBackupGCM(t)
	aad := buildManifestAAD(goldenBackupID, goldenBackupDest, envelopeFormatVersion)
	legacy := goldenBackupManifest([]byte("shard"))
	if legacy.RunMode != "" {
		t.Fatalf("fixture manifest carries run_mode %q; want none", legacy.RunMode)
	}
	sealed, err := sealManifest(gcm, legacy, aad)
	if err != nil {
		t.Fatalf("sealManifest: %v", err)
	}
	opened, err := openManifest(gcm, sealed, aad, goldenBackupID)
	if err != nil {
		t.Fatalf("openManifest: %v", err)
	}
	if opened.RunMode != BackupRunModeRaft {
		t.Fatalf("legacy manifest run mode = %q, want %q", opened.RunMode, BackupRunModeRaft)
	}
}
