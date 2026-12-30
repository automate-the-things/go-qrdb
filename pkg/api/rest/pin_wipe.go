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

package rest

import (
	"context"
	"net/http"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// wipePIN zeroes a PIN buffer a handler decoded from a request body
// (go-qrdb#1809). Every handler that decodes a transport.Secret defers it on
// each field, so the buffer is zero on the success path and on every refusal.
//
// It is a variable only as a test seam: a test replaces it with a wrapper
// that records the slice and then calls the original, so the production
// wipe still runs and the test can read a buffer it could not otherwise
// reach. Production code never reassigns it.
var wipePIN = func(p transport.Secret) { p.Wipe() }

// sealPIN seals a PIN the handler decoded from a request body into the
// *secure.Secret the services take (QR-3a (c), ruling 1888). secure.NewSecret wipes
// the decoded bytes on every path, so no string copy of the PIN is ever
// made; an empty PIN is nil. The handler destroys the Secret when it
// returns.
func sealPIN(ctx context.Context, p transport.Secret) (*secure.Secret, error) {
	if len(p) == 0 {
		return nil, nil
	}
	return secure.NewSecret(ctx, p)
}

// provisionInitializePINs seals the SO and User PINs of a barrier
// initialize request and provisions them through
// service.ProvisionInitializePINs. It writes the error response and returns
// false on any refusal.
func (s *Server) provisionInitializePINs(w http.ResponseWriter, r *http.Request, so, user transport.Secret) bool {
	soPIN, err := sealPIN(r.Context(), so)
	if err != nil {
		wipePIN(user)
		writeErrorJSON(w, mapHTTPError(err), err)
		return false
	}
	defer soPIN.Destroy()
	userPIN, err := sealPIN(r.Context(), user)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return false
	}
	defer userPIN.Destroy()
	if err := service.ProvisionInitializePINs(r.Context(), s.barrierSvc, s.pinBackend, soPIN, userPIN); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return false
	}
	return true
}
