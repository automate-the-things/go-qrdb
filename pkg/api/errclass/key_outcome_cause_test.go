package errclass_test

import (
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
