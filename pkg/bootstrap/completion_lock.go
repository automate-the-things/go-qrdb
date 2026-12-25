// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bootstrap

import (
	"context"
	"reflect"
	"sync"
)

// completions orders the attempts of this process to complete one tenant's
// pending accounts (go-qrdb#2425). A node starts several for the same record:
// tenant onboarding's own completion after the create answers, the barrier's
// ready hook, and the auth middleware's one attempt on the admin's first
// request. Run side by side they interleave their writes -- one claims the
// username, the other finds it taken but no account behind it yet, fails, and
// its caller reads an account the first has not bound -- so a caller that
// reads the account after its attempt could read it half-written. Under the
// lock an attempt starts only once the attempt before it has ended: it then
// finds the record consumed (the account and its binding are written before
// the record is deleted), or finishes what the other left.
var completions = &recordLocks{held: make(map[recordKey]*recordLock)}

// onCompletionWait, when set by a test, is called each time an attempt finds
// another attempt on the same record in flight and is about to wait for it.
var onCompletionWait func(tenantID string)

// recordKey names one tenant's pending records in one store: the store a
// node's completions share, so the completions of two nodes run in one
// process (and two rival stores in a test) never wait on each other.
type recordKey struct {
	store    any
	tenantID string
}

// recordLock is one record's lock and the number of attempts holding or
// waiting for it; the entry is dropped when the last of them leaves.
type recordLock struct {
	sem  chan struct{}
	refs int
}

// recordLocks holds a lock for each record some attempt holds or waits for.
type recordLocks struct {
	mu   sync.Mutex
	held map[recordKey]*recordLock
}

// completionKey is the record deps completes for tenantID: its pending-admin
// store, or its pending-SO store when it has none. ok is false when neither
// store can name a lock (nil, or a value that is not comparable), and the
// attempt then runs unordered, as it always did.
func completionKey(tenantID string, deps Dependencies) (recordKey, bool) {
	var store any
	switch {
	case deps.PendingAdmins != nil:
		store = deps.PendingAdmins
	case deps.PendingSOs != nil:
		store = deps.PendingSOs
	default:
		return recordKey{}, false
	}
	if !reflect.ValueOf(store).Comparable() {
		return recordKey{}, false
	}
	return recordKey{store: store, tenantID: tenantID}, true
}

// acquire takes key's lock, waiting for an attempt that holds it until ctx
// ends. It returns the release, or ctx's error when ctx ended first.
func (l *recordLocks) acquire(ctx context.Context, key recordKey) (func(), error) {
	l.mu.Lock()
	rl := l.held[key]
	if rl == nil {
		rl = &recordLock{sem: make(chan struct{}, 1)}
		l.held[key] = rl
	}
	rl.refs++
	l.mu.Unlock()
	leave := func() {
		l.mu.Lock()
		rl.refs--
		if rl.refs == 0 {
			delete(l.held, key)
		}
		l.mu.Unlock()
	}
	release := func() {
		<-rl.sem
		leave()
	}
	select {
	case rl.sem <- struct{}{}:
		return release, nil
	default:
	}
	if hook := onCompletionWait; hook != nil {
		hook(key.tenantID)
	}
	select {
	case rl.sem <- struct{}{}:
		return release, nil
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	}
}
