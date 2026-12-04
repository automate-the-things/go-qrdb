// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package conformance

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// deleteThenGetRounds is how many Put, Delete, Get rounds each cell runs. A
// read that could observe a delete late would have to do it in none of them.
const deleteThenGetRounds = 50

// hashedKeyLen is long enough that the objstore backend stores the key under
// a hashed object name rather than a direct one (pkg/storage/objstore,
// objectName): the shape of key go-qrdb#1163 reported as "key not found:
// <hash>".
const hashedKeyLen = 600

// deleteThenGetCells is the guarded-verb matrix plus a standalone objstore
// cell on every transport. The matrix walks the engines the guarded plane is
// conformance-tested on; the objstore backend is the one a content-addressed
// object store embeds, so it is walked here as well.
func deleteThenGetCells() []cell {
	cells := matrix()
	for _, tk := range transportKinds {
		cells = append(cells, cell{backend: database.BackendObjstore, mode: standalone, transport: tk, want: fullPassage})
	}
	return cells
}

// TestDeleteThenGetIsTypedNotFound is go-qrdb#1163's contract: once Delete
// has returned, Get reports the key as a *transport.KeyNotFoundError and
// Exists reports false, on every engine and every transport, for a short key
// and for one long enough to be stored under a hashed name.
func TestDeleteThenGetIsTypedNotFound(t *testing.T) {
	for _, c := range deleteThenGetCells() {
		t.Run(c.name(), func(t *testing.T) {
			c.parallel(t)
			cl := c.boot(t)
			shapes := map[string]string{
				"short":  "dtg/short/",
				"hashed": "dtg/hashed/" + strings.Repeat("h", hashedKeyLen) + "/",
			}
			for shape, prefix := range shapes {
				for round := range deleteThenGetRounds {
					// Each call gets its own bounded context, as callTimeout bounds
					// a call, and the setup writes ride out a raft propose timeout
					// (putRetrying, deleteRetrying): the assertion is on the read
					// after Delete, not on how fast a loaded runner commits.
					key := fmt.Sprintf("%s%d", prefix, round)
					if err := putRetrying(t, cl, key, []byte("v")); err != nil {
						t.Fatalf("%s round %d: Put: %v", shape, round, err)
					}
					if err := deleteRetrying(t, cl, key); err != nil {
						t.Fatalf("%s round %d: Delete: %v", shape, round, err)
					}
					assertKeyAbsent(t, cl, key, fmt.Sprintf("%s round %d after Delete", shape, round))
				}
			}
		})
	}
}

// TestDeleteThenGetIsTypedNotFound_ReusedKey runs the rounds on ONE key, so
// every Get follows a Delete of a key that had a value a moment earlier and
// has a revision history behind it.
func TestDeleteThenGetIsTypedNotFound_ReusedKey(t *testing.T) {
	for _, c := range deleteThenGetCells() {
		t.Run(c.name(), func(t *testing.T) {
			c.parallel(t)
			cl := c.boot(t)
			const key = "dtg/reused"
			for round := range deleteThenGetRounds {
				// Each call gets its own bounded context, as callTimeout bounds
				// a call, and the setup writes ride out a raft propose timeout
				// (putRetrying, deleteRetrying): the assertion is on the read
				// after Delete, not on how fast a loaded runner commits.
				value := []byte(fmt.Sprintf("v%d", round))
				if err := putRetrying(t, cl, key, value); err != nil {
					t.Fatalf("round %d: Put: %v", round, err)
				}
				assertKeyPresent(t, cl, key, fmt.Sprintf("round %d after Put", round))
				if err := deleteRetrying(t, cl, key); err != nil {
					t.Fatalf("round %d: Delete: %v", round, err)
				}
				assertKeyAbsent(t, cl, key, fmt.Sprintf("round %d after Delete", round))
			}
		})
	}
}

// proposeAttempts bounds how many times a setup write is sent when raft
// keeps reporting that its proposal timed out.
const proposeAttempts = 5

// proposeTimeoutText is the wording of quicraft's propose timeout, which
// every transport carries in its message: REST as a 503 body ("rest: propose
// failed: service: propose failed: quicraft: timeout (already submitted to
// raft; it may still commit)"), gRPC, QUIC, unix and MCP in their status
// text. The wire carries no type for it, so the text is what identifies it.
const proposeTimeoutText = "already submitted to raft"

// isProposeTimeout reports whether err is raft's propose timeout: the write
// was proposed but not seen to commit within the server's deadline, which on
// a loaded CI runner happens without anything being wrong (go-qrdb#1907).
func isProposeTimeout(err error) bool {
	return err != nil && strings.Contains(err.Error(), proposeTimeoutText)
}

// putRetrying writes key=value, sending the Put again, each time under a
// fresh bounded context, while raft reports a propose timeout. A Put of the
// same value is idempotent, so a timed-out proposal that did commit leaves
// the same state as the retry. Any other error is returned at once.
func putRetrying(t *testing.T, cl clients, key string, value []byte) error {
	t.Helper()
	var err error
	for range proposeAttempts {
		if err = cl.kv.Put(boundedCtx(t), key, value); !isProposeTimeout(err) {
			return err
		}
	}
	return err
}

// deleteRetrying deletes key, sending the Delete again while raft reports a
// propose timeout. A timed-out Delete may still have committed, so a retry
// that finds the key already gone (*transport.KeyNotFoundError) is the
// delete having applied, and counts as success; on the first attempt that
// error is returned like any other.
func deleteRetrying(t *testing.T, cl clients, key string) error {
	t.Helper()
	var err error
	for attempt := range proposeAttempts {
		err = cl.kv.Delete(boundedCtx(t), key)
		var knf *transport.KeyNotFoundError
		if attempt > 0 && errors.As(err, &knf) {
			return nil
		}
		if !isProposeTimeout(err) {
			return err
		}
	}
	return err
}

// TestIsProposeTimeout pins the error putRetrying and deleteRetrying retry:
// the REST 503 go-qrdb#1907 failed on, and nothing else.
func TestIsProposeTimeout(t *testing.T) {
	ciFailure := errors.New("transport: request Put failed (status 503): rest: propose failed: " +
		"service: propose failed: quicraft: timeout (already submitted to raft; it may still commit)")
	if !isProposeTimeout(ciFailure) {
		t.Errorf("isProposeTimeout(%v) = false, want true", ciFailure)
	}
	for _, err := range []error{
		nil,
		&transport.KeyNotFoundError{Key: "k"},
		&transport.NotLeaderError{ShardID: 1},
		errors.New("service: propose failed: disk full"),
	} {
		if isProposeTimeout(err) {
			t.Errorf("isProposeTimeout(%v) = true, want false", err)
		}
	}
}
