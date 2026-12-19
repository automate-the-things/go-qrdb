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

package server

import (
	"net"
	"sync"
)

// gatedListener holds every Accept until open, so a server can be handed its
// bound listener -- and run the start-time checks that refuse its
// configuration -- before it may serve a call. Close releases a held Accept
// with net.ErrClosed and closes the listener it wraps.
type gatedListener struct {
	net.Listener

	opened    chan struct{}
	closed    chan struct{}
	openOnce  sync.Once
	closeOnce sync.Once
	closeErr  error
}

// newGatedListener returns ln held shut until open.
func newGatedListener(ln net.Listener) *gatedListener {
	return &gatedListener{
		Listener: ln,
		opened:   make(chan struct{}),
		closed:   make(chan struct{}),
	}
}

// Accept waits until the listener is opened, then accepts on the listener it
// wraps; it returns net.ErrClosed when the listener is closed first.
func (g *gatedListener) Accept() (net.Conn, error) {
	select {
	case <-g.opened:
	case <-g.closed:
		return nil, net.ErrClosed
	}
	return g.Listener.Accept()
}

// open lets Accept through. It is idempotent.
func (g *gatedListener) open() {
	g.openOnce.Do(func() { close(g.opened) })
}

// Close releases a held Accept and closes the wrapped listener, once.
func (g *gatedListener) Close() error {
	g.closeOnce.Do(func() {
		close(g.closed)
		g.closeErr = g.Listener.Close()
	})
	return g.closeErr
}
