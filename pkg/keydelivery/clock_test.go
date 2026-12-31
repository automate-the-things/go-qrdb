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

package keydelivery

import (
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
)

// TestWithClock_DecidesFreshness: the composer's clock, not the wall clock,
// decides whether an envelope is inside its freshness window.
func TestWithClock_DecidesFreshness(t *testing.T) {
	recip := mustP256(t)
	meta := goodMeta()
	env, err := Seal(offerOf(t, &recip.PublicKey), meta, []byte("secret-key-material-bytes-32byte"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	fake := clocktest.NewAt(env.IssuedAt)
	r, err := NewReceiver([]Decrypter{softwareDecrypter(t, recip)}, meta.TargetNodeID, WithClock(fake))
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}

	fake.Advance(DefaultTTL + time.Minute)
	if _, err := r.Open(env); !errors.Is(err, ErrExpired) {
		t.Fatalf("an envelope past the fake clock's window: err = %v, want ErrExpired", err)
	}
}

// TestWithClock_DefaultGuardFollowsTheClock: the replay guard the Receiver owns
// is driven by the same clock, so a replay is still refused inside the window
// and the nonce is forgotten only once the fake clock moves past it.
func TestWithClock_DefaultGuardFollowsTheClock(t *testing.T) {
	recip := mustP256(t)
	meta := goodMeta()
	env, err := Seal(offerOf(t, &recip.PublicKey), meta, []byte("secret-key-material-bytes-32byte"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	fake := clocktest.NewAt(env.IssuedAt)
	r, err := NewReceiver([]Decrypter{softwareDecrypter(t, recip)}, meta.TargetNodeID, WithClock(fake))
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	if _, err := r.Open(env); err != nil {
		t.Fatalf("first Open: %v", err)
	}
	fake.Advance(time.Minute)
	if _, err := r.Open(env); !errors.Is(err, ErrReplay) {
		t.Fatalf("replay inside the window: err = %v, want ErrReplay", err)
	}
}

func TestWithClock_NilKeepsTheWallClock(t *testing.T) {
	recip := mustP256(t)
	meta := goodMeta()
	env, err := Seal(offerOf(t, &recip.PublicKey), meta, []byte("secret-key-material-bytes-32byte"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	r, err := NewReceiver([]Decrypter{softwareDecrypter(t, recip)}, meta.TargetNodeID, WithClock(nil))
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	if _, err := r.Open(env); err != nil {
		t.Fatalf("a fresh envelope under the wall clock: %v", err)
	}
}
