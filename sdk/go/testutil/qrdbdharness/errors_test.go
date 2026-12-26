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

package qrdbdharness

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// cause is the sentinel every wrapping error type is tested against.
var cause = errors.New("underlying failure")

func TestErrorMessages(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		contains []string
	}{
		{
			name:     "CAError",
			err:      &CAError{Op: "write cert", Err: cause},
			contains: []string{"certificate authority", "write cert", cause.Error()},
		},
		{
			name:     "CertError",
			err:      &CertError{CommonName: "admin", Op: "marshal key", Err: cause},
			contains: []string{`"admin"`, "marshal key", cause.Error()},
		},
		{
			name:     "InvalidSubjectError",
			err:      &InvalidSubjectError{CommonName: "a/b", Reason: "must not contain a path separator"},
			contains: []string{`"a/b"`, "must not contain a path separator"},
		},
		{
			name:     "RepoRootError with cause",
			err:      &RepoRootError{Start: "/tmp/x", Err: cause},
			contains: []string{"/tmp/x", cause.Error()},
		},
		{
			name:     "RepoRootError without cause",
			err:      &RepoRootError{Start: "/tmp/x"},
			contains: []string{"cmd/qrdbd", "/tmp/x"},
		},
		{
			name:     "BuildError",
			err:      &BuildError{Package: "./cmd/qrdbd", Tags: DefaultBuildTags, Output: "syntax error", Err: cause},
			contains: []string{"./cmd/qrdbd", "raft", "syntax error", cause.Error()},
		},
		{
			name:     "BuildError without output",
			err:      &BuildError{Package: "./cmd/qrdbd", Tags: "raft"},
			contains: []string{"./cmd/qrdbd", `"raft"`},
		},
		{
			name:     "DaemonStartError",
			err:      &DaemonStartError{Binary: "/tmp/qrdbd", Err: cause},
			contains: []string{"/tmp/qrdbd", cause.Error()},
		},
		{
			name:     "DaemonSignalError",
			err:      &DaemonSignalError{Signal: "interrupt", Err: cause},
			contains: []string{"interrupt", cause.Error()},
		},
		{
			name:     "DaemonWaitError",
			err:      &DaemonWaitError{PID: 4242, Err: cause, Tail: "last line\n"},
			contains: []string{"4242", cause.Error(), "last line"},
		},
		{
			name:     "TimeoutError with cause",
			err:      &TimeoutError{Op: "WaitForLeader", Target: "https://host/status", Timeout: 90 * time.Second, LastErr: cause},
			contains: []string{"WaitForLeader", "https://host/status", "1m30s", cause.Error()},
		},
		{
			name:     "TimeoutError with stack dump",
			err:      &TimeoutError{Op: "WaitForHTTPOK", Target: "https://host/health", Timeout: time.Second, StackDumped: []int{4242}},
			contains: []string{"WaitForHTTPOK", "SIGQUIT", "4242", "goroutine dump"},
		},
		{
			name:     "TimeoutError without cause",
			err:      &TimeoutError{Op: "WaitForFile", Target: "/data/host.id", Timeout: time.Second},
			contains: []string{"WaitForFile", "/data/host.id", "1s"},
		},
		{
			name:     "ProbeError with status and body",
			err:      &ProbeError{Reason: "unexpected status", Status: 403, Body: "denied"},
			contains: []string{"unexpected status", "403", "denied"},
		},
		{
			name:     "ProbeError bare",
			err:      &ProbeError{Reason: "no shard reports is_leader"},
			contains: []string{"no shard reports is_leader"},
		},
		{
			name:     "RelayError",
			err:      &RelayError{Op: "listen", Addr: "127.0.0.1:9", Err: cause},
			contains: []string{"udp relay", "listen", "127.0.0.1:9", cause.Error()},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			msg := tc.err.Error()
			for _, want := range tc.contains {
				if !strings.Contains(msg, want) {
					t.Errorf("Error() = %q, want it to contain %q", msg, want)
				}
			}
			if !strings.HasPrefix(msg, errPrefix) && !strings.HasPrefix(tc.name, "ProbeError") {
				t.Errorf("Error() = %q, want it to identify the package with %q", msg, errPrefix)
			}
		})
	}
}

func TestErrorUnwrapping(t *testing.T) {
	wrapping := []error{
		&CAError{Op: "write cert", Err: cause},
		&CertError{CommonName: "admin", Op: "write key", Err: cause},
		&RepoRootError{Start: "/tmp/x", Err: cause},
		&BuildError{Package: "./cmd/qrdbd", Err: cause},
		&DaemonStartError{Binary: "/tmp/qrdbd", Err: cause},
		&DaemonSignalError{Signal: "kill", Err: cause},
		&DaemonWaitError{PID: 1, Err: cause},
		&TimeoutError{Op: "WaitForHTTPOK", Target: "https://host/health", LastErr: cause},
		&RelayError{Op: "dial", Addr: "127.0.0.1:9", Err: cause},
	}
	for _, err := range wrapping {
		if !errors.Is(err, cause) {
			t.Errorf("%T does not unwrap to its cause", err)
		}
	}

	notWrapping := []error{
		&InvalidSubjectError{CommonName: "", Reason: "empty"},
		&ProbeError{Reason: "request failed"},
	}
	for _, err := range notWrapping {
		if errors.Is(err, cause) {
			t.Errorf("%T unexpectedly unwraps to the sentinel", err)
		}
	}
}
