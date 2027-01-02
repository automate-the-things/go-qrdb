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

package lifecycle

import (
	"context"
	"errors"
)

// StartNodeWatchers starts every watcher a serving node runs for its whole
// life, so qrdbd, sdk/go/node and the desktop binding compose the same set from
// one place:
//
//   - Key B cache eviction (WatchCertProviderEvictions), so a retired
//     tenant's CA stops being cached and trusted promptly rather than aging
//     out by TTL alone;
//   - undone-tenant acknowledgement (startUndoneWatch), so a create of an
//     undone id is not held until this node's next deleted-tenant reconcile;
//   - holds (startHoldsWatch), so an answer to whether a target is held comes
//     from memory and a hold's listeners get their events.
//
// Database catalog following is not among them: it opens databases, so it
// starts only once boot has opened its own (StartCatalogWatch).
//
// Call once, after BuildServices, with the node's long-lived background
// context. n.Stop ends every watcher this starts and waits for it, before it
// closes anything the watcher reads through. A watcher that fails to start
// does not stop the others; their
// errors are joined. None is fatal to the node: an undone id still clears
// at the next reconcile-deleted-tenants pass, Key B still ages out, an
// access to a database still follows its catalog record, and whether a target
// is held is still answered, from the node's own store.
func StartNodeWatchers(ctx context.Context, n *Node) error {
	return errors.Join(
		WatchCertProviderEvictions(ctx, n),
		startUndoneWatch(ctx, n),
		startHoldsWatch(ctx, n),
	)
}
