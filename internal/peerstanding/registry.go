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

package peerstanding

import (
	"errors"
	"sync"
)

// Closer closes one connection for the given cause. It must not wait on the
// peer. It may call the connection's untrack function, and must not call
// Registry.Close for the same peer.
type Closer func(cause error) error

// Registry keeps, per peer thumbprint, the open connections of the peer and
// the refusal of its last judgment. It is safe for concurrent use.
type Registry struct {
	mu       sync.RWMutex
	conns    map[string]map[*trackedConn]struct{}
	refusals map[string]Refusal
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{
		conns:    make(map[string]map[*trackedConn]struct{}),
		refusals: make(map[string]Refusal),
	}
}

// trackedConn is one open connection. Its closer runs at most once.
type trackedConn struct {
	once   sync.Once
	closer Closer
	err    error
}

// close runs the closer, or waits for the run another caller started, so that
// every caller returns only after the close call has returned.
func (c *trackedConn) close(cause error) error {
	c.once.Do(func() { c.err = c.closer(cause) })
	return c.err
}

// Track records an open connection of the peer and returns the call that
// forgets it, which the transport makes when the connection ends. The returned
// call never runs closer and may be made more than once.
func (r *Registry) Track(thumbprint string, closer Closer) (untrack func()) {
	c := &trackedConn{closer: closer}
	r.mu.Lock()
	defer r.mu.Unlock()
	peer, ok := r.conns[thumbprint]
	if !ok {
		peer = make(map[*trackedConn]struct{})
		r.conns[thumbprint] = peer
	}
	peer[c] = struct{}{}
	return func() { r.untrack(thumbprint, c) }
}

// untrack forgets one connection, and the peer's set with its last one.
func (r *Registry) untrack(thumbprint string, c *trackedConn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	peer := r.conns[thumbprint]
	delete(peer, c)
	if len(peer) == 0 {
		delete(r.conns, thumbprint)
	}
}

// Close closes every connection of the peer that is tracked when it is called,
// and no other peer's. It returns when each of those close calls has returned,
// with their errors joined. A connection whose close failed is forgotten too:
// its closer has had its one run.
func (r *Registry) Close(thumbprint string, cause error) error {
	r.mu.RLock()
	open := make([]*trackedConn, 0, len(r.conns[thumbprint]))
	for c := range r.conns[thumbprint] {
		open = append(open, c)
	}
	r.mu.RUnlock()

	// The closers run outside the lock: a transport may untrack from inside
	// its close, and another peer's handshake must not wait on this one.
	var errs []error
	for _, c := range open {
		if err := c.close(cause); err != nil {
			errs = append(errs, err)
		}
		r.untrack(thumbprint, c)
	}
	return errors.Join(errs...)
}

// SetStanding records the peer's last judgment, as Evaluate returns it: nil
// when the peer has standing. It closes nothing.
//
// A refusal is kept until a later judgment replaces it, not until the peer's
// last connection ends: the judgment is made during the handshake, before the
// connection is tracked, and an older connection ending in between must not
// erase it.
func (r *Registry) SetStanding(thumbprint string, refusal *Refusal) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if refusal == nil {
		delete(r.refusals, thumbprint)
		return
	}
	r.refusals[thumbprint] = *refusal
}

// WithoutStanding reports whether the peer's last judgment was a refusal, and
// which. It is false for a peer that was never judged.
func (r *Registry) WithoutStanding(thumbprint string) (Refusal, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	refusal, ok := r.refusals[thumbprint]
	return refusal, ok
}
