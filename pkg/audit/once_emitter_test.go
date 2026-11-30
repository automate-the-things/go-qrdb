package audit

import (
	"context"
	"testing"
)

// EmitOnce appends a keyed event once per key on every trail that can
// dedupe, and still appends events with a different key.
func TestEmitOnce(t *testing.T) {
	file, err := NewFileLogger(t.TempDir() + "/audit.log")
	if err != nil {
		t.Fatalf("NewFileLogger: %v", err)
	}
	t.Cleanup(func() { _ = file.Close() })
	trails := map[string]interface {
		OnceEmitter
		AuditLogger
	}{"ring": NewRingBuffer(8), "file": file}
	ctx := context.Background()
	ev := func(id string) AuditEvent {
		return AuditEvent{TenantID: "acme", Resource: "tenant", Action: "tenant_deleted", Outcome: OutcomeSuccess,
			Attributes: map[string]any{"deletion_id": id}}
	}
	for name, trail := range trails {
		t.Run(name, func(t *testing.T) {
			for i, c := range []struct {
				id   string
				want bool
			}{{"d-1", true}, {"d-1", false}, {"d-2", true}} {
				got, err := trail.EmitOnce(ctx, ev(c.id), "deletion_id")
				if err != nil || got != c.want {
					t.Fatalf("EmitOnce #%d(%s) = %v, %v; want %v", i, c.id, got, err, c.want)
				}
			}
			page, err := trail.Query(ctx, Filter{TenantID: "acme", Action: "tenant_deleted"})
			if err != nil || len(page.Events) != 2 {
				t.Fatalf("Query = %v, %v; want two events", page, err)
			}
		})
	}
}
