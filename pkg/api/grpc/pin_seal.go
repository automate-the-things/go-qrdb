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

package grpc

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// pinDecoded observes the byte buffer sealPIN copies a request PIN into,
// before secure.NewSecret takes it (go-qrdb#1809).
//
// It is a variable only as a test seam: a test replaces it with a function
// that records the slice, so it can check the buffer is zero once the
// handler returns. Production code never reassigns it.
var pinDecoded = func([]byte) {}

// sealPIN seals a PIN taken from a protobuf request into the
// *secure.Secret the services take (QR-3a (c), ruling 1888). The proto
// field is a string (the wire frame is out of scope, docs/plans/1809.md),
// so the PIN is copied once into a fresh buffer and secure.NewSecret wipes that
// copy on every path. An empty PIN is nil. The caller destroys the Secret.
func sealPIN(ctx context.Context, p string) (*secure.Secret, error) {
	buf := []byte(p)
	pinDecoded(buf)
	if len(buf) == 0 {
		return nil, nil
	}
	return secure.NewSecret(ctx, buf)
}

// provisionInitializePINs seals the SO and User PINs of a barrier
// initialize request and provisions them through
// service.ProvisionInitializePINs, destroying both Secrets on return.
func (s *qrdbServiceServer) provisionInitializePINs(ctx context.Context, so, user string) error {
	soPIN, err := sealPIN(ctx, so)
	if err != nil {
		return err
	}
	defer soPIN.Destroy()
	userPIN, err := sealPIN(ctx, user)
	if err != nil {
		return err
	}
	defer userPIN.Destroy()
	return service.ProvisionInitializePINs(ctx, s.barrierSvc, s.pinBackend, soPIN, userPIN)
}
