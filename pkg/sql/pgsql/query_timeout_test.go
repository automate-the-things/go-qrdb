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

//go:build qrdb_pgsql

package pgsql

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeroenrinzema/psql-wire/codes"
	psqlerr "github.com/jeroenrinzema/psql-wire/errors"
)

// TestStatementTimeoutError: only a failure whose statement context expired
// becomes 57014; success, another failure, and a cancellation that is not the
// timeout pass through unchanged. With no timeout the statement context never
// expires.
func TestStatementTimeoutError(t *testing.T) {
	h := &ParseHandler{queryTimeout: time.Millisecond}
	expired, cancel := h.statementContext(context.Background())
	defer cancel()
	<-expired.Done()
	boom := errors.New("boom")

	if err := h.statementTimeoutError(expired, nil); err != nil {
		t.Fatalf("a statement that finished: %v", err)
	}
	err := h.statementTimeoutError(expired, context.Canceled)
	var timeout *QueryTimeoutError
	if !errors.As(err, &timeout) || psqlerr.Flatten(err).Code != codes.QueryCanceled {
		t.Fatalf("an expired statement: %v, want QueryTimeoutError as 57014", err)
	}
	if timeout.Error() == "" {
		t.Fatal("empty QueryTimeoutError message")
	}

	cancelled, cancel2 := context.WithCancel(context.Background())
	cancel2()
	if err := h.statementTimeoutError(cancelled, boom); !errors.Is(err, boom) {
		t.Fatalf("a cancellation that is not the timeout: %v, want it unchanged", err)
	}

	unbounded, cancel3 := (&ParseHandler{}).statementContext(context.Background())
	defer cancel3()
	if _, ok := unbounded.Deadline(); ok {
		t.Fatal("a zero query timeout set a deadline")
	}
}
