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

package embedded

import (
	"maps"
	"testing"
	"time"
)

func TestEnrollSessionStore_SingleUseAndExpiry(t *testing.T) {
	s := newEnrollSessionStore()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	s.put(enrollSession{id: "a", userID: 7, expiresAt: now.Add(time.Minute)}, now)

	if _, ok := s.take("unknown"); ok {
		t.Fatal("take returned a session that was never put")
	}
	if got, ok := s.take("a"); !ok || got.userID != 7 {
		t.Fatalf("take = %+v, %v; want the session", got, ok)
	}
	if _, ok := s.take("a"); ok {
		t.Fatal("take returned a session twice")
	}

	s.put(enrollSession{id: "ends", expiresAt: now.Add(time.Minute)}, now)
	s.put(enrollSession{id: "open", expiresAt: now.Add(time.Minute + time.Nanosecond)}, now)
	s.put(enrollSession{id: "new", expiresAt: now.Add(time.Hour)}, now.Add(time.Minute))
	if _, ok := s.take("ends"); ok {
		t.Error("put kept a session at its expiry")
	}
	for _, id := range []string{"open", "new"} {
		if _, ok := s.take(id); !ok {
			t.Errorf("put dropped the open session %q", id)
		}
	}
}

func TestEnrollSessionStore_SnapshotIsImmutable(t *testing.T) {
	s := newEnrollSessionStore()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	challenge, metadata := []byte("first"), map[string]string{"ceremony": "first"}
	put := func(id string) {
		s.put(enrollSession{id: id, challenge: challenge, metadata: metadata, expiresAt: now.Add(time.Minute)}, now)
	}
	put("a")
	copy(challenge, "other")
	metadata["ceremony"], metadata["added"] = "other", "x"
	put("b")
	clear(challenge)
	clear(metadata)

	for id, want := range map[string]struct {
		challenge string
		metadata  map[string]string
	}{
		"a": {"first", map[string]string{"ceremony": "first"}},
		"b": {"other", map[string]string{"ceremony": "other", "added": "x"}},
	} {
		got, ok := s.take(id)
		if !ok || string(got.challenge) != want.challenge || !maps.Equal(got.metadata, want.metadata) {
			t.Errorf("take(%q) = %q, %v, %v; want %q, %v", id, got.challenge, got.metadata, ok, want.challenge, want.metadata)
		}
	}
}
