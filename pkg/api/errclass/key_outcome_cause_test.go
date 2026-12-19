package errclass_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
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
