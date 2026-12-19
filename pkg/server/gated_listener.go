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
// listener -- and run the start-time checks that refuse its configuration --
// before it may serve a call. Close releases a held Accept with net.ErrClosed
// and closes the listener the gate holds.
//
// The gate may start out holding nothing. A listener handed to it later
// through HoldListener -- what mcpapi.WithListener does when the MCP server's
// listener is already a gate, so a listener a WithMCPServerOptions option
// supplies is held here rather than served on directly -- takes the place of
// the one it holds, and bind supplies one only when none was handed over. The
// gate therefore covers whichever listener the server serves on, and binds
// the node's own address only when that listener is the node's.
type gatedListener struct {
	opened    chan struct{}
	closed    chan struct{}
	openOnce  sync.Once
	closeOnce sync.Once
	closeErr  error

	mu       sync.Mutex
	ln       net.Listener
	isClosed bool
}

// newGatedListener returns a gate held shut until open, holding ln; a nil ln
// leaves it holding nothing until HoldListener or bind.
func newGatedListener(ln net.Listener) *gatedListener {
	return &gatedListener{
		ln:     ln,
		opened: make(chan struct{}),
		closed: make(chan struct{}),
	}
}

// listener returns the listener the gate holds, or nil.
func (g *gatedListener) listener() net.Listener {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.ln
}

// HoldListener makes ln the listener the gate holds, closing the one it held
// before. A gate already closed closes ln instead: the listener was handed
// over to be owned. A nil ln changes nothing.
func (g *gatedListener) HoldListener(ln net.Listener) {
	if ln == nil {
		return
	}
	g.mu.Lock()
	old := g.ln
	closed := g.isClosed
	if !closed {
		g.ln = ln
	}
	g.mu.Unlock()
	if closed {
		_ = ln.Close()
		return
	}
	if old != nil {
		_ = old.Close()
	}
}

// bind gives the gate the listener listen returns, when it holds none yet. A
// gate already closed closes what listen bound.
func (g *gatedListener) bind(listen func() (net.Listener, error)) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ln != nil {
		return nil
	}
	ln, err := listen()
	if err != nil {
		return err
	}
	if g.isClosed {
		return ln.Close()
	}
	g.ln = ln
	return nil
}

// Accept waits until the gate is opened, then accepts on the listener it
// holds; it returns net.ErrClosed when the gate is closed first or holds no
// listener.
func (g *gatedListener) Accept() (net.Conn, error) {
	select {
	case <-g.opened:
	case <-g.closed:
		return nil, net.ErrClosed
	}
	ln := g.listener()
	if ln == nil {
		return nil, net.ErrClosed
	}
	return ln.Accept()
}

// Addr is the address of the listener the gate holds; a nil *net.TCPAddr
// while it holds none.
func (g *gatedListener) Addr() net.Addr {
	if ln := g.listener(); ln != nil {
		return ln.Addr()
	}
	return (*net.TCPAddr)(nil)
}

// open lets Accept through. It is idempotent.
func (g *gatedListener) open() {
	g.openOnce.Do(func() { close(g.opened) })
}

// Close releases a held Accept and closes the listener the gate holds, once.
// A Close concurrent with the first returns only once that one has closed the
// listener, so a caller that sees Close return may bind the address again.
func (g *gatedListener) Close() error {
	g.closeOnce.Do(func() {
		g.mu.Lock()
		g.isClosed = true
		close(g.closed)
		ln := g.ln
		g.mu.Unlock()
		if ln != nil {
			g.closeErr = ln.Close()
		}
	})
	return g.closeErr
}
