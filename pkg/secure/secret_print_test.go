// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package secure

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// secretPrintHolder is a request-like struct carrying a *Secret in an
// exported field, so fmt reaches the field's print methods.
type secretPrintHolder struct {
	Name   string
	Secret *Secret
}

// TestSecretPointer_PrintsRedacted drives real Secrets (live, destroyed,
// empty, nil) through every fmt verb the plan names and checks each prints
// only the redaction marker: no pointer, no field name, no PIN text.
func TestSecretPointer_PrintsRedacted(t *testing.T) {
	const pin = "pin-4711-do-not-print"

	live, err := NewSecret(context.Background(), []byte(pin))
	if err != nil {
		t.Fatalf("NewSecret: %v", err)
	}
	t.Cleanup(live.Destroy)

	destroyed, err := NewSecret(context.Background(), []byte(pin))
	if err != nil {
		t.Fatalf("NewSecret: %v", err)
	}
	destroyed.Destroy()

	empty := NewEmptySecret()
	t.Cleanup(empty.Destroy)

	var nilSecret *Secret

	secrets := []struct {
		name string
		s    *Secret
	}{
		{"live", live},
		{"destroyed", destroyed},
		{"empty", empty},
		{"nil", nilSecret},
	}
	verbs := []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%c", "%U"}

	assertClean := func(t *testing.T, label, got string) {
		t.Helper()
		for _, bad := range []string{"0x", "enclave", "Sealed", "empty:", pin} {
			if strings.Contains(got, bad) {
				t.Errorf("%s printed %q, which contains %q", label, got, bad)
			}
		}
	}

	for _, tc := range secrets {
		t.Run(tc.name, func(t *testing.T) {
			for _, verb := range verbs {
				got := fmt.Sprintf(verb, tc.s)
				if got != secretRedacted {
					t.Errorf("Sprintf(%s) = %q, want %q", verb, got, secretRedacted)
				}
				assertClean(t, verb, got)

				// Flags, width and precision are ignored.
				letter := verb[len(verb)-1:]
				padded := fmt.Sprintf("%-40.3"+letter, tc.s)
				if padded != secretRedacted {
					t.Errorf("Sprintf(%%-40.3%s) = %q, want %q", letter, padded, secretRedacted)
				}
			}

			if got := fmt.Sprint(tc.s); got != secretRedacted {
				t.Errorf("Sprint = %q, want %q", got, secretRedacted)
			}
			if got := fmt.Sprintln(tc.s); got != secretRedacted+"\n" {
				t.Errorf("Sprintln = %q, want %q", got, secretRedacted+"\n")
			}
			if got := tc.s.String(); got != secretRedacted {
				t.Errorf("String = %q, want %q", got, secretRedacted)
			}
			if got := tc.s.GoString(); got != secretRedacted {
				t.Errorf("GoString = %q, want %q", got, secretRedacted)
			}

			holder := secretPrintHolder{Name: "so", Secret: tc.s}
			for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
				got := fmt.Sprintf(verb, holder)
				if !strings.Contains(got, secretRedacted) {
					t.Errorf("Sprintf(%s, struct) = %q, want it to contain %q", verb, got, secretRedacted)
				}
				assertClean(t, verb+" struct", got)
			}
			for _, got := range []string{fmt.Sprint(holder), fmt.Sprintln(holder), fmt.Sprintf("%v", &holder)} {
				if !strings.Contains(got, secretRedacted) {
					t.Errorf("struct print = %q, want it to contain %q", got, secretRedacted)
				}
				assertClean(t, "struct print", got)
			}
		})
	}

	// Printing never destroys or opens the live secret: it still opens to the PIN.
	if !live.IsAlive() {
		t.Fatal("live secret is no longer alive after printing")
	}
	if err := live.WithBytes(context.Background(), func(b []byte) error {
		if string(b) != pin {
			return fmt.Errorf("secret holds %d bytes, not the PIN", len(b))
		}
		return nil
	}); err != nil {
		t.Fatalf("WithBytes after printing: %v", err)
	}
}
