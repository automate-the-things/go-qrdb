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

import "context"

// certDeletionWatcher is the capability n.CertProv offers when it is a
// *cert.DefaultCertProvider: WatchCertProviderEvictions type-asserts
// against this narrow, structural shape rather than importing the
// concrete type, so an embedder's own CertProvider (server.WithCertProvider)
// is never required to support it.
type certDeletionWatcher interface {
	WatchForDeletions(ctx context.Context) (done <-chan struct{}, err error)
}

// WatchCertProviderEvictions starts n.CertProv's Key B cache eviction
// watchers (DefaultCertProvider.WatchForDeletions: a deleted tenant's
// cached per-tenant CA, and the dynamic trust pool's own cache of it,
// drop immediately on every node, rather than aging out by TTL alone --
// go-qrdb#591's review). A no-op when n.CertProv is nil, or is an
// embedder-supplied CertProvider that does not implement this.
//
// Every composer (qrdbd, the SDK node builders) must call this once, with
// its own long-lived background context (NOT whatever context.Context
// BuildServices itself was called with, which may be canceled once setup
// finishes), right after BuildServices succeeds -- the same convention
// EstablishClusterCA follows, and for the same reason: this starts
// goroutines meant to outlive the call that starts them.
//
// They run until ctx is canceled or n stops. They are n's own work
// (nodeWork), so Stop cancels them and waits for them to return before
// running any closer: a watcher re-establishing its watch calls into the
// watch service, and one still running when the service graph beneath it
// closes outlives the node that started it.
func WatchCertProviderEvictions(ctx context.Context, n *Node) error {
	if n == nil || n.CertProv == nil {
		return nil
	}
	watcher, ok := n.CertProv.(certDeletionWatcher)
	if !ok {
		return nil
	}
	return watchCertEvictions(ctx, &n.work, watcher)
}

// watchCertEvictions starts watcher's eviction watchers and waits for them as
// a piece of work, until ctx ends or work stops. Once work has stopped it
// supervises nothing: the watchers it started are canceled and awaited before
// it returns.
func watchCertEvictions(ctx context.Context, work *nodeWork, watcher certDeletionWatcher) error {
	ctx, cancel := context.WithCancel(ctx)
	stopWithNode := context.AfterFunc(work.context(), cancel)
	done, err := watcher.WatchForDeletions(ctx)
	if err != nil || done == nil {
		stopWithNode()
		cancel()
		return err
	}
	if !work.start(func(context.Context) {
		defer cancel()
		defer stopWithNode()
		<-done
	}) {
		stopWithNode()
		cancel()
		<-done
	}
	return nil
}
