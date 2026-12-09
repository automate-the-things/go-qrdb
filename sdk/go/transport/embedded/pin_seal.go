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
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// provisionInitializePINs seals the SO and User PINs of a barrier
// initialize request into the *secure.Secret values the service takes
// (QR-3a (c), ruling 1888) and provisions them through
// service.ProvisionInitializePINs. pin.Seal consumes each request buffer
// (it is zero once this returns, as on the network transports'
// consumed-PIN contract) and both Secrets are destroyed on return.
func (t *Transport) provisionInitializePINs(ctx context.Context, so, user transport.Secret) error {
	soPIN, err := pin.Seal(ctx, so)
	if err != nil {
		user.Wipe()
		return err
	}
	defer soPIN.Destroy()
	userPIN, err := pin.Seal(ctx, user)
	if err != nil {
		return err
	}
	defer userPIN.Destroy()
	return service.ProvisionInitializePINs(ctx, t.barrierSvc, t.pinBackend, soPIN, userPIN)
}
