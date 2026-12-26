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

package sdk

import (
	"context"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// electionRegistrationError is the error a registration proposed into a
// system-shard election reached the boot with (go-qrdb CI run 55243): the
// embedded transport's wrapper over a propose a leader stepping down had
// already accepted.
func electionRegistrationError() error {
	return &transport.RequestError{Method: "embedded", Err: &service.ProposeError{
		Err: &quicraft.MaybeAppliedError{Err: &quicraft.NotLeaderError{ShardID: 1}},
	}}
}

func TestSettleRegistration_WaitsOutElection(t *testing.T) {
	calls := 0
	err := settleRegistration(context.Background(), func(context.Context) error {
		calls++
		if calls <= 2 {
			return electionRegistrationError()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("settleRegistration = %v, want nil", err)
	}
	if calls != 3 {
		t.Fatalf("calls = %d, want 2 elections and the write", calls)
	}
}

func TestSettleRegistration_RefusalIsFinal(t *testing.T) {
	refusal := &transport.CapabilityUnsupportedError{Message: "statemachine: lease not configured"}
	calls := 0
	err := settleRegistration(context.Background(), func(context.Context) error {
		calls++
		return refusal
	})
	if !errors.Is(err, refusal) || calls != 1 {
		t.Fatalf("settleRegistration = %v after %d calls, want %v after 1", err, calls, refusal)
	}
}

func TestSettleRegistration_EndsWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	err := settleRegistration(ctx, func(context.Context) error {
		calls++
		cancel()
		return electionRegistrationError()
	})
	if !quicraft.MaybeApplied(err) || calls != 1 {
		t.Fatalf("settleRegistration = %v after %d calls, want the election's error after 1", err, calls)
	}
}

func TestRevokeOutcome(t *testing.T) {
	refusal := errors.New("permission denied")
	for name, tc := range map[string]struct {
		err      error
		wantKeep bool
		want     error
	}{
		"revoked":         {err: nil, wantKeep: false, want: nil},
		"already revoked": {err: &service.LeaseNotFoundError{LeaseID: 7}, wantKeep: false, want: nil},
		"electing":        {err: quicraft.ErrNotLeader, wantKeep: true, want: quicraft.ErrNotLeader},
		"timed out":       {err: quicraft.ErrTimeout, wantKeep: true, want: quicraft.ErrTimeout},
		"refused":         {err: refusal, wantKeep: false, want: refusal},
	} {
		t.Run(name, func(t *testing.T) {
			keep, err := revokeOutcome(tc.err)
			if keep != tc.wantKeep {
				t.Fatalf("keep = %v, want %v", keep, tc.wantKeep)
			}
			if !errors.Is(err, tc.want) || (tc.want == nil && err != nil) {
				t.Fatalf("result = %v, want %v", err, tc.want)
			}
		})
	}
}
