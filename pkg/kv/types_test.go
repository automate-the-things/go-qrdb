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

package kv

import "testing"

func TestKeyValueCloneDeepCopy(t *testing.T) {
	original := &KeyValue{
		Key:            []byte("test-key"),
		Value:          []byte("test-value"),
		CreateRevision: 1,
		ModRevision:    5,
		Version:        3,
		LeaseID:        42,
	}

	clone := original.Clone()

	if clone == original {
		t.Fatal("Clone() should return a different pointer")
	}
	if string(clone.Key) != string(original.Key) {
		t.Errorf("Key = %q, want %q", clone.Key, original.Key)
	}
	if string(clone.Value) != string(original.Value) {
		t.Errorf("Value = %q, want %q", clone.Value, original.Value)
	}
	if clone.CreateRevision != original.CreateRevision {
		t.Errorf("CreateRevision = %d, want %d", clone.CreateRevision, original.CreateRevision)
	}
	if clone.ModRevision != original.ModRevision {
		t.Errorf("ModRevision = %d, want %d", clone.ModRevision, original.ModRevision)
	}
	if clone.Version != original.Version {
		t.Errorf("Version = %d, want %d", clone.Version, original.Version)
	}
	if clone.LeaseID != original.LeaseID {
		t.Errorf("LeaseID = %d, want %d", clone.LeaseID, original.LeaseID)
	}

	// Mutate original to verify deep copy.
	original.Key[0] = 'X'
	original.Value[0] = 'X'
	if clone.Key[0] == 'X' {
		t.Error("Clone Key was mutated when original was modified")
	}
	if clone.Value[0] == 'X' {
		t.Error("Clone Value was mutated when original was modified")
	}
}

func TestKeyValueCloneNil(t *testing.T) {
	var kv *KeyValue
	clone := kv.Clone()
	if clone != nil {
		t.Errorf("Clone() of nil = %v, want nil", clone)
	}
}

func TestKeyValueCloneEmptySlices(t *testing.T) {
	original := &KeyValue{
		CreateRevision: 10,
		ModRevision:    20,
		Version:        1,
	}

	clone := original.Clone()

	if clone.Key != nil {
		t.Errorf("Key = %v, want nil", clone.Key)
	}
	if clone.Value != nil {
		t.Errorf("Value = %v, want nil", clone.Value)
	}
	if clone.CreateRevision != 10 {
		t.Errorf("CreateRevision = %d, want 10", clone.CreateRevision)
	}
}
