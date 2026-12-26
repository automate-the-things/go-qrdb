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

package service

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// ProvisionInitializePINs is the PIN step of both barrier initialize paths
// (credential and Shamir), shared by every transport. It refuses an
// initialize the barrier service would refuse -- with
// *SystemBarrierInitRefusedError on a service built with a ceremony, with
// seal.ErrAlreadyInitialized on an initialized barrier -- BEFORE any PIN is
// written or compared, and only then provisions -- or, when they are already
// set, verifies -- the supplied PINs through pin.Provision.
//
// The order is the point. A refused initialize writes nothing: provisioned
// first, the PINs of a call the service then refuses would outlive the
// refusal and be the PINs the real bootstrap later finds already set.
// Initialization is also reachable anonymously on the sealed-window listener,
// and pin.Provision verifies a supplied SO PIN that is already set; checked
// first, it would answer a right PIN and a wrong one differently on a barrier
// that can never be initialized this way, making every call a free online
// guess at the SO PIN. Refused first, the call compares nothing and spends
// nothing against the SO PIN lockout.
//
// A failure to read the barrier's initialization state is returned: the
// refusal fails closed rather than falling through to the PIN step.
func ProvisionInitializePINs(ctx context.Context, barrier BarrierServicer, pins pin.PINBackend, soPIN, userPIN *secure.Secret) error {
	if err := barrier.BarrierInitializePrecondition(ctx); err != nil {
		return err
	}
	return pin.Provision(ctx, pins, soPIN, userPIN)
}
