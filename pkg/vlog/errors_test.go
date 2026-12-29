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

package vlog

import (
	"errors"
	"strconv"
	"strings"
	"testing"
)

func TestTableWriteError_ErrorAndUnwrap(t *testing.T) {
	cause := errors.New("disk full")
	e := &TableWriteError{Err: cause}
	if !strings.Contains(e.Error(), "disk full") {
		t.Fatalf("Error() = %q, want it to mention the cause", e.Error())
	}
	if e.Unwrap() != cause {
		t.Fatal("Unwrap() did not return the wrapped cause")
	}
}

func TestTableReadError_ErrorAndUnwrap(t *testing.T) {
	cause := errors.New("corrupt page")
	e := &TableReadError{Err: cause}
	if !strings.Contains(e.Error(), "corrupt page") {
		t.Fatalf("Error() = %q, want it to mention the cause", e.Error())
	}
	if e.Unwrap() != cause {
		t.Fatal("Unwrap() did not return the wrapped cause")
	}
}

func TestCorruptTableError_Error(t *testing.T) {
	e := &CorruptTableError{Key: "\x00qrdb.audit/h/acme", Reason: "malformed head record"}
	msg := e.Error()
	if !strings.Contains(msg, "malformed head record") {
		t.Fatalf("Error() = %q, want it to mention the reason", msg)
	}
}

func TestInvalidTenantIDError_Error(t *testing.T) {
	e := &InvalidTenantIDError{TenantID: "acme/evil"}
	if !strings.Contains(e.Error(), "acme/evil") {
		t.Fatalf("Error() = %q, want it to mention the offending tenant id", e.Error())
	}
}

// TestNamedLogErrors_Error covers every named-log error's message carrying
// the detail a caller needs to act on it.
func TestNamedLogErrors_Error(t *testing.T) {
	id := LogID{TenantID: "acme", Database: "ledger", Log: "certs"}
	for name, tc := range map[string]struct {
		err  error
		want []string
	}{
		"invalid name":       {err: &InvalidLogNameError{Field: "log", Name: "a/b"}, want: []string{"log", `"a/b"`}},
		"invalid desc":       {err: &InvalidDescriptorError{Reason: "empty origin"}, want: []string{"empty origin"}},
		"exists":             {err: &LogExistsError{ID: id}, want: []string{"acme/ledger/certs", "exists"}},
		"not found":          {err: &LogNotFoundError{ID: id}, want: []string{"acme/ledger/certs", "not found"}},
		"append batch":       {err: &AppendBatchError{Count: 0}, want: []string{"0 entries", strconv.Itoa(MaxAppendPerCommand)}},
		"size out of range":  {err: &SizeOutOfRangeError{Size: 9, Limit: 8}, want: []string{"9", "8"}},
		"index out of range": {err: &IndexOutOfRangeError{Index: 5, Size: 5}, want: []string{"index 5", "size 5"}},
		"root mismatch":      {err: &CheckpointRootMismatchError{Size: 7}, want: []string{"root", "7"}},
		"checkpoint exists":  {err: &CheckpointExistsError{Size: 4}, want: []string{"4", "already exists"}},
		"empty checkpoint":   {err: &EmptyCheckpointError{Size: 3}, want: []string{"empty", "3"}},
		"expire not allowed": {err: &ExpireNotAllowedError{ID: id}, want: []string{"acme/ledger/certs", "expiring"}},
		"not audit log":      {err: &NotAuditLogError{ID: id}, want: []string{"acme/ledger/certs", "audit"}},
		"cosignature":        {err: &CosignatureError{Cosigner: "witness.example.com", Reason: "does not verify"}, want: []string{"cosignature", "witness.example.com", "does not verify"}},
		"invalid cosigner":   {err: &InvalidCosignerError{Reason: "empty name"}, want: []string{"cosigner", "empty name"}},
		"not extending":      {err: &CheckpointNotExtendingError{LastSize: 9, Size: 7, Reason: "smaller tree"}, want: []string{"size 7", "size 9", "smaller tree"}},
		"no checkpoint":      {err: &CheckpointNotFoundError{Size: 6}, want: []string{"no checkpoint", "6"}},
		"other text":         {err: &CheckpointTextMismatchError{Size: 6}, want: []string{"text", "6"}},
		"unknown cosigner":   {err: &UnknownCosignerError{Cosigner: "w.example.com"}, want: []string{`"w.example.com"`, "not a cosigner"}},
		"stale checkpoint":   {err: &StaleCheckpointError{Size: 6}, want: []string{"last cosigned", "6"}},
		"untrusted":          {err: &UntrustedCheckpointError{Origin: "log.example.com", Reason: "no signature"}, want: []string{`"log.example.com"`, "untrusted", "no signature"}},
		"cosign request":     {err: &InvalidCosignRequestError{Reason: "64 hashes"}, want: []string{"cosign request", "64 hashes"}},
		"invalid watch":      {err: &InvalidWatchError{Reason: "no key"}, want: []string{"watch", "no key"}},
		"watch exists":       {err: &WatchExistsError{Origin: "log.example.com"}, want: []string{`"log.example.com"`, "already watched"}},
		"watch not found":    {err: &WatchNotFoundError{Origin: "log.example.com"}, want: []string{`"log.example.com"`, "not watched"}},
		"watch key":          {err: &WatchKeyError{Origin: "log.example.com", Cosigner: "node.example.com", Reason: "no key"}, want: []string{`"log.example.com"`, `"node.example.com"`, "no key"}},
		"invalid note":       {err: &InvalidCosignedNoteError{Reason: "no line"}, want: []string{"cosigned note", "no line"}},
	} {
		t.Run(name, func(t *testing.T) {
			msg := tc.err.Error()
			for _, w := range tc.want {
				if !strings.Contains(msg, w) {
					t.Fatalf("Error() = %q, want it to mention %q", msg, w)
				}
			}
		})
	}
}
