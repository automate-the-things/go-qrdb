//go:build integration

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

package integration_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
)

// initAttemptError is one failed `qrdb init`: the command's error and
// everything it printed, which is where the server's refusal is.
type initAttemptError struct {
	output string
	err    error
}

func (e *initAttemptError) Error() string {
	return fmt.Sprintf("%v\noutput: %s", e.err, e.output)
}

func (e *initAttemptError) Unwrap() error { return e.err }

// initRetryError reports an init that met only transient errors until the
// wait ran out.
type initRetryError struct {
	attempts    int
	first, last error
}

func (e *initRetryError) Error() string {
	return fmt.Sprintf("gave up after %d attempts\nfirst error: %v\nlast error: %v", e.attempts, e.first, e.last)
}

func (e *initRetryError) Unwrap() []error { return []error{e.first, e.last} }

// transientInitFailure reports whether a failed init never reached a serving
// node: the connection was refused -- which on a Unix socket is also a socket
// file that is not there yet -- or the closing sealed-window listener
// refused the request.
func transientInitFailure(output string) bool {
	for _, text := range []string{
		"connection refused",
		"connect: no such file or directory",
		sealedwindow.ClosedMessage,
	} {
		if strings.Contains(output, text) {
			return true
		}
	}
	return false
}

// retryInit runs an init until it succeeds, repeating it only after a
// transientInitFailure and for no longer than wait. Any other error is
// returned at once.
func retryInit(wait, interval time.Duration, run func() (string, error)) (string, error) {
	var out string
	var first, last error
	attempts := 0
	done := pollUntil(wait, interval, func() bool {
		var err error
		out, err = run()
		attempts++
		if err == nil {
			last = nil
			return true
		}
		last = &initAttemptError{output: out, err: err}
		if first == nil {
			first = last
		}
		return !transientInitFailure(out)
	})
	switch {
	case !done:
		return out, &initRetryError{attempts: attempts, first: first, last: last}
	case last != nil && attempts > 1:
		return out, &initRetryError{attempts: attempts, first: first, last: last}
	default:
		return out, last
	}
}

// TestRetryInit pins which init errors are repeated and what a failure shows.
func TestRetryInit(t *testing.T) {
	t.Parallel()
	const (
		refused = "Error: dial tcp 127.0.0.1:1: connect: connection refused"
		noSock  = "Error: dial unix /tmp/qrdb.sock: connect: no such file or directory"
		closed  = "Error: " + sealedwindow.ClosedMessage
		lost    = "Error: server shutting down"
		again   = "Error: no client certificate provided"
	)
	errExit := errors.New("exit status 1")

	for _, tc := range []struct {
		name    string
		outputs []string // one failed attempt each; "" is a success
		runs    int
		want    []string // texts the error shows; none is a success
	}{
		{name: "success", outputs: []string{""}, runs: 1},
		{name: "transient errors are repeated", outputs: []string{refused, noSock, closed, ""}, runs: 4},
		{name: "a lost answer fails at once", outputs: []string{lost, again}, runs: 1, want: []string{lost}},
		{name: "a missing file fails at once", outputs: []string{"Error: open pin: no such file or directory", ""}, runs: 1,
			want: []string{"open pin"}},
		{name: "a later error shows the first too", outputs: []string{refused, lost, again}, runs: 2, want: []string{refused, lost}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runs := 0
			_, err := retryInit(time.Minute, time.Millisecond, func() (string, error) {
				out := tc.outputs[runs]
				runs++
				if out == "" {
					return "", nil
				}
				return out, errExit
			})
			if runs != tc.runs {
				t.Errorf("init ran %d times, want %d", runs, tc.runs)
			}
			if len(tc.want) == 0 {
				if err != nil {
					t.Fatalf("retryInit: %v", err)
				}
				return
			}
			if !errors.Is(err, errExit) {
				t.Fatalf("retryInit = %v, want the command's error", err)
			}
			for _, text := range tc.want {
				if !strings.Contains(err.Error(), text) {
					t.Errorf("error lacks %q:\n%v", text, err)
				}
			}
		})
	}

	t.Run("giving up shows the first and the last error", func(t *testing.T) {
		t.Parallel()
		runs := 0
		_, err := retryInit(50*time.Millisecond, time.Millisecond, func() (string, error) {
			runs++
			if runs == 1 {
				return refused, errExit
			}
			return closed, errExit
		})
		if err == nil || !strings.Contains(err.Error(), refused) || !strings.Contains(err.Error(), closed) {
			t.Fatalf("retryInit = %v, want both %q and %q", err, refused, closed)
		}
	})
}
