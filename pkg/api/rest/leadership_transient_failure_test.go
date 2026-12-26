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

package rest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// dataPathFailures are the two verbs' failure writers, each with the wrapper
// its error body keeps.
var dataPathFailures = map[string]struct {
	write   func(http.ResponseWriter, error)
	wrapper string
}{
	"write": {writeProposeFailure, "propose failed"},
	"read":  {writeReadFailure, "read failed"},
}

// A write or read that outlived the leader wait -- the shard had no leader for
// as long as the request could wait -- is refused with 503 NOT_LEADER: nothing
// was applied and the request is retryable once a leader is elected. It is the
// answer every other transport gives, and the only one a forwarding node's
// classifier recognises as a refusal rather than the target's own failure.
func TestDataPathFailure_LeaderUnknownIsServiceUnavailable(t *testing.T) {
	for name, tc := range dataPathFailures {
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			tc.write(rec, &service.NotLeaderError{ShardID: 1})

			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
			}
			if body := decodeErrorBody(t, rec); body.Code != replicaforward.ReasonNotLeader {
				t.Fatalf("code = %q, want %q", body.Code, replicaforward.ReasonNotLeader)
			}
			rec = httptest.NewRecorder()
			tc.write(rec, &service.NotLeaderError{ShardID: 1})
			if res, ok := classifyRESTAnswer(rec.Result()); !ok || res.Outcome != replicaforward.NotLeader {
				t.Fatalf("classifyRESTAnswer = %+v, %v; want a NotLeader refusal", res, ok)
			}
		})
	}
}

// Raft timing a proposal or read out mid-election is 503 too, as the key-value
// error table says, but not a refusal: a timed-out write may have committed,
// so a forwarding node relays the answer rather than re-sending the request.
// So is a leader stepping down under a write already in its log.
func TestDataPathFailure_RaftTimeoutIsServiceUnavailable(t *testing.T) {
	for name, tc := range map[string]struct {
		write func(http.ResponseWriter, error)
		err   error
	}{
		"write": {writeProposeFailure, &service.ProposeError{Err: quicraft.ErrTimeout}},
		"read":  {writeReadFailure, &service.ReadError{Err: quicraft.ErrTimeout}},
		// A write already in the log when its leader stepped down.
		"maybe-applied write": {writeProposeFailure, &service.ProposeError{
			Err: &quicraft.MaybeAppliedError{Err: &quicraft.NotLeaderError{ShardID: 1}},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			tc.write(rec, tc.err)

			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
			}
			if res, ok := classifyRESTAnswer(rec.Result()); ok {
				t.Fatalf("classifyRESTAnswer = %+v; want the timeout relayed, not taken for a refusal", res)
			}
		})
	}
}

// A write or read that reaches a leader mid-way through handing its
// leadership off is refused before it enters the log, and the identical
// request succeeds once the transfer ends: 503, never the 500 that tells a
// client the request itself is at fault.
func TestDataPathFailure_TransferInProgressIsServiceUnavailable(t *testing.T) {
	for name, tc := range map[string]struct {
		write func(http.ResponseWriter, error)
		err   error
	}{
		"write": {writeProposeFailure, &service.ProposeError{Err: quicraft.ErrTransferInProgress}},
		"read":  {writeReadFailure, &service.ReadError{Err: quicraft.ErrTransferInProgress}},
	} {
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			tc.write(rec, tc.err)

			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
			}
		})
	}
}

// The wrapper still says which path failed.
func TestDataPathFailure_LeadershipTransientKeepsItsWrapper(t *testing.T) {
	for name, tc := range dataPathFailures {
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			tc.write(rec, &service.NotLeaderError{ShardID: 1})
			if body := decodeErrorBody(t, rec); !strings.Contains(body.Error, tc.wrapper) {
				t.Fatalf("error = %q, want it to contain %q", body.Error, tc.wrapper)
			}
		})
	}
}
