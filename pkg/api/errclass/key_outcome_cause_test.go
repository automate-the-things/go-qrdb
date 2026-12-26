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

package errclass_test

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/barrierkeywire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// TestClassify_OutageBeforeAClassifiedCause answers an outage whose cause
// has a class of its own (a credential refusal) as Unavailable, and sends
// none of the cause's diagnostic text.
func TestClassify_OutageBeforeAClassifiedCause(t *testing.T) {
	const diag = "hsm pin rejected at slot 3"
	err := fmt.Errorf("unseal: %w", &seal.BarrierKeyUnavailableError{
		Barrier: "tenant/t",
		Err:     fmt.Errorf("%s: %w", diag, seal.ErrInvalidCredentials),
	})
	if got := errclass.Classify(err); got != errclass.Unavailable {
		t.Fatalf("Classify = %v, want Unavailable", got)
	}
	msg := errclass.Message(err)
	if strings.Contains(msg, diag) || !strings.Contains(msg, "tenant/t") {
		t.Fatalf("Message = %q, want the outage naming only its barrier", msg)
	}
}

// TestMessage_RedactsAProviderErrorWhateverItsClass keeps a refusal's reason
// off the wire even when an outer error decides the class.
func TestMessage_RedactsAProviderErrorWhateverItsClass(t *testing.T) {
	const reason = "policy 42 denies node-b"
	err := fmt.Errorf("init: %w", &seal.BarrierKeyRefusedError{Barrier: "tenant/t", Reason: reason})
	if msg := errclass.Message(err); strings.Contains(msg, reason) {
		t.Fatalf("Message = %q carries the refusal's reason", msg)
	}
}

// joinedErrors is a caller's own multi-error: unlike errors.Join it keeps a
// nil member, which errors.Is and errors.As step over.
type joinedErrors []error

func (j joinedErrors) Error() string { return fmt.Sprint([]error(j)) }

func (j joinedErrors) Unwrap() []error { return j }

// TestClassify_OutageJoinedAfterAnotherError answers an outage that is one
// member of a joined error, after a member with no outcome, as Unavailable
// even though its cause (a credential refusal) has a class of its own, and
// sends none of the cause's diagnostic text. A nil member of a caller's own
// multi-error is stepped over the same way.
func TestClassify_OutageJoinedAfterAnotherError(t *testing.T) {
	const diag = "hsm pin rejected at slot 3"
	outage := func() error {
		return &seal.BarrierKeyUnavailableError{
			Barrier: "tenant/t",
			Err:     fmt.Errorf("%s: %w", diag, seal.ErrInvalidCredentials),
		}
	}
	tests := []struct {
		name string
		err  error
	}{
		{name: "errors.Join", err: errors.Join(errors.New("flush wal"), outage())},
		{name: "nil member", err: joinedErrors{nil, errors.New("flush wal"), outage()}},
		{name: "wrapped join", err: fmt.Errorf("unseal: %w", errors.Join(errors.New("flush wal"), outage()))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := errclass.Classify(tt.err); got != errclass.Unavailable {
				t.Fatalf("Classify = %v, want Unavailable", got)
			}
			msg := errclass.Message(tt.err)
			if strings.Contains(msg, diag) || !strings.Contains(msg, "tenant/t") {
				t.Fatalf("Message = %q, want the outage naming only its barrier", msg)
			}
		})
	}
}

// TestClassify_JoinedCauseWithoutAnOutcomeKeepsItsClass answers a joined
// error whose members carry no key provider outcome by the class of the
// member that has one: the outcome rule does not take over.
func TestClassify_JoinedCauseWithoutAnOutcomeKeepsItsClass(t *testing.T) {
	plain := errors.Join(errors.New("flush wal"), fmt.Errorf("login: %w", seal.ErrInvalidCredentials))
	want := errclass.Classify(seal.ErrInvalidCredentials)
	if want == errclass.Unclassified {
		t.Fatal("seal.ErrInvalidCredentials has no class")
	}
	for _, err := range []error{plain, joinedErrors{nil, plain}} {
		if got := errclass.Classify(err); got != want {
			t.Fatalf("Classify(%v) = %v, want %v", err, got, want)
		}
	}
}

// TestRefusal_KeyOutcomeEncodesNothingOfItsCause sends, for an outage whose
// cause is a not-leader answer and a throttle, the outage's own reason and
// barrier metadata and no retry delay: neither the leader address nor the
// cause's reason or delay leaves the node.
func TestRefusal_KeyOutcomeEncodesNothingOfItsCause(t *testing.T) {
	const leader = "10.0.0.9:7000"
	err := fmt.Errorf("unseal: %w", &seal.BarrierKeyUnavailableError{
		Barrier: "tenant/t",
		Err: errors.Join(
			&service.NotLeaderError{ShardID: 7, LeaderID: 2, LeaderAddress: leader},
			&ceremony.QuorumRateLimitedError{RetryAfter: 3 * time.Second}),
	})
	reason, md, ok := errclass.Refusal(err)
	if !ok || reason != barrierkeywire.ReasonUnavailable {
		t.Fatalf("Refusal reason = %q, %v; want %q", reason, ok, barrierkeywire.ReasonUnavailable)
	}
	if want := barrierkeywire.Metadata("tenant/t"); !reflect.DeepEqual(md, want) {
		t.Fatalf("Refusal metadata = %v, want %v", md, want)
	}
	if d, ok := errclass.RetryAfter(err); ok {
		t.Fatalf("RetryAfter = %v, true; want none from the outage's cause", d)
	}
	if msg := errclass.Message(err); strings.Contains(msg, leader) {
		t.Fatalf("Message = %q carries the cause's leader address", msg)
	}
}

// TestRefusal_KeyOutcomeFoundOnlyAsItsSentinel encodes an outcome found only
// as its sentinel as that sentinel: no reason, and nothing of a cause.
func TestRefusal_KeyOutcomeFoundOnlyAsItsSentinel(t *testing.T) {
	const leader = "10.0.0.9:7000"
	for _, sentinel := range []error{seal.ErrBarrierKeyRefused, seal.ErrBarrierKeyUnavailable} {
		err := errors.Join(sentinel, &service.NotLeaderError{ShardID: 7, LeaderID: 2, LeaderAddress: leader})
		if reason, md, ok := errclass.Refusal(err); ok {
			t.Fatalf("Refusal(%v) = %q, %v; want none", err, reason, md)
		}
		if msg := errclass.Message(err); msg != sentinel.Error() {
			t.Fatalf("Message = %q, want %q", msg, sentinel.Error())
		}
	}
}

// TestRetryAfter_KeyOutcomeUnderAnotherClassNamesNoDelay names no delay for
// an outage wrapped by an error of another class: the outer class decides,
// and the throttle inside the outage stays on the node.
func TestRetryAfter_KeyOutcomeUnderAnotherClassNamesNoDelay(t *testing.T) {
	err := &user.IndexCompensationError{Op: "update", Cause: &seal.BarrierKeyUnavailableError{
		Barrier: "tenant/t",
		Err:     &ceremony.QuorumRateLimitedError{RetryAfter: 3 * time.Second},
	}}
	if d, ok := errclass.RetryAfter(err); ok {
		t.Fatalf("RetryAfter = %v, true; want none", d)
	}
}

// TestClassify_KeyRefNotHonoredIsInvalidArgument answers a key reference the
// node cannot honor as InvalidArgument (plan 2574 slice 1): a configuration
// the request names, not a provider's release decision.
func TestClassify_KeyRefNotHonoredIsInvalidArgument(t *testing.T) {
	err := fmt.Errorf("init: %w", &seal.KeyRefNotHonoredError{Barrier: "tenant/t", Strategy: "device"})
	if got := errclass.Classify(err); got != errclass.InvalidArgument {
		t.Fatalf("Classify = %v, want InvalidArgument", got)
	}
}
