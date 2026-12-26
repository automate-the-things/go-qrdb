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

package embedded

import (
	"bytes"
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// sealOptionalPIN seals a decoded PIN into protected memory, wiping p. An
// empty PIN is no PIN and yields nil; the caller destroys a non-nil Secret.
func sealOptionalPIN(ctx context.Context, p []byte) (*secure.Secret, error) {
	if len(p) == 0 {
		return nil, nil
	}
	return secure.NewSecret(ctx, p)
}

// provisionInitializePINs seals the SO and User PINs of a barrier
// initialize request into the *secure.Secret values the service takes
// (QR-3a (c), ruling 1888) and provisions them through
// service.ProvisionInitializePINs. so and user may share one buffer, and
// either may share one with the request's barrier secret, so each is sealed
// from its own copy and the request buffers are left as they are: the
// caller's deferred WipePINs zeroes them once the whole call, barrier
// initialization included, has returned (the network transports'
// consumed-PIN contract). Both Secrets are destroyed on return.
func (t *Transport) provisionInitializePINs(ctx context.Context, so, user transport.Secret) error {
	soCopy, userCopy := bytes.Clone(so), bytes.Clone(user)
	soPIN, err := sealOptionalPIN(ctx, soCopy)
	if err != nil {
		secure.Wipe(userCopy)
		return err
	}
	defer soPIN.Destroy()
	userPIN, err := sealOptionalPIN(ctx, userCopy)
	if err != nil {
		return err
	}
	defer userPIN.Destroy()
	return service.ProvisionInitializePINs(ctx, t.barrierSvc, t.pinBackend, soPIN, userPIN)
}
