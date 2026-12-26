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
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestBarrierHandlers_ChangePassphrase_OverlappingChangeIsConflict drives a
// passphrase change into a barrier on which another change is in flight:
// the real refusal, not an injected one, is a 409 carrying the reason that
// names seal.ErrRootKeyWriteInProgress, so a client can tell it apart and
// retry.
func TestBarrierHandlers_ChangePassphrase_OverlappingChangeIsConflict(t *testing.T) {
	barrier, release := sealtest.PassphraseChangeInFlight(t, "first", "second")
	srv := newBarrierPINTestServer(t, service.NewBarrierService(barrier), newStubPINBackend())

	req := httptest.NewRequest(http.MethodPost, "/v1/barrier/change-passphrase",
		strings.NewReader(`{"current":"Zmlyc3Q=","next":"dGhpcmQ="}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusConflict)
	var body errorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if body.Code != transport.ReasonBarrierRootKeyWriteInProgress {
		t.Fatalf("code = %q, want %q", body.Code, transport.ReasonBarrierRootKeyWriteInProgress)
	}
	if err := transport.RefusalError(body.Code, body.Metadata); !errors.Is(err, seal.ErrRootKeyWriteInProgress) {
		t.Fatalf("RefusalError(%q) = %v, want ErrRootKeyWriteInProgress", body.Code, err)
	}
	release()
}
