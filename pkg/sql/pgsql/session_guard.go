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

//go:build qrdb_pgsql

package pgsql

import (
	"context"
	"net"
	"strconv"
	"sync"
	"sync/atomic"

	wire "github.com/jeroenrinzema/psql-wire"
	psqlerr "github.com/jeroenrinzema/psql-wire/errors"

	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sessionguard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// trackingListener remembers every accepted connection under a key of its own,
// so the seal guard can close the connection of a session psql-wire hands it
// only as a context. A connection forgets itself when it closes.
type trackingListener struct {
	net.Listener
	conns sync.Map // connKey -> *trackedConn
	seq   atomic.Uint64
}

// connAddr is the remote address of one accepted connection. A client's
// address does not tell its connections apart: a relayed one reports the
// client's own, and so may another that came here directly.
type connAddr struct {
	net.Addr
	key string
}

// connKey is what a connection's state is kept under, given its remote address.
func connKey(addr net.Addr) string {
	if a, ok := addr.(*connAddr); ok {
		return a.key
	}
	return addr.String()
}

// Accept implements net.Listener.
func (l *trackingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	remote := c.RemoteAddr()
	addr := &connAddr{Addr: remote, key: remote.String() + "#" + strconv.FormatUint(l.seq.Add(1), 10)}
	tc := &trackedConn{Conn: c, l: l, addr: addr}
	l.conns.Store(addr.key, tc)
	return tc, nil
}

// closeConn closes the connection accepted from addr, if it is still open.
func (l *trackingListener) closeConn(addr net.Addr) {
	if addr == nil {
		return
	}
	if v, ok := l.conns.Load(connKey(addr)); ok {
		_ = v.(*trackedConn).Close() //nolint:errcheck // type assertion on a value this map only ever holds
	}
}

// trackedConn is an accepted connection that forgets itself when closed.
type trackedConn struct {
	net.Conn
	l    *trackingListener
	addr *connAddr
	once sync.Once
}

// RemoteAddr implements net.Conn.
func (c *trackedConn) RemoteAddr() net.Addr { return c.addr }

// Close implements net.Conn.
func (c *trackedConn) Close() error {
	c.once.Do(func() { c.l.conns.Delete(c.addr.key) })
	return c.Conn.Close()
}

// guardSessionKey is the context key of a connection's seal guard session.
type guardSessionKey struct{}

// guardSessionHandler registers each session's connection with the seal
// guard, which closes it when a seal reaches it -- the node probe closing, or
// a cluster seal of the node, the session's tenant or any of its databases,
// or a cut-off. Closing is what ends a transaction held across the seal and
// any statement still streaming. It runs after authentication, so it knows
// the session's tenant, and refuses a session while the node is sealed.
func guardSessionHandler(guard *sessionguard.Guard, l *trackingListener) wire.SessionHandler {
	return func(ctx context.Context) (context.Context, error) {
		tenantID := tenantid.System
		if id := IdentityFromContext(ctx); id != nil {
			tenantID = tenantid.Normalize(id.TenantID)
		}
		addr := wire.RemoteAddress(ctx)
		sess, err := guard.Open(tenantID, func() { l.closeConn(addr) })
		if err != nil {
			return ctx, wireRefusal(err, psqlerr.LevelFatal)
		}
		return context.WithValue(ctx, guardSessionKey{}, sess), nil
	}
}

// releaseGuardSession forgets the connection's seal guard session, if any.
func releaseGuardSession(ctx context.Context) {
	if sess, ok := ctx.Value(guardSessionKey{}).(*sessionguard.Session); ok {
		sess.Release()
	}
}
