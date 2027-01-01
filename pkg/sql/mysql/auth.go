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

//go:build qrdb_mysql

package mysql

import (
	"context"
	"crypto/tls"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/vitess/go/mysql"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/clientlimit"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/provider"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// sessionBuilder creates a QRDBSession for each MySQL connection by
// extracting the TLS connection state and running it through the auth
// middleware chain.
type sessionBuilder struct {
	// vars are the variables of the engine that runs the sessions'
	// statements; the engine refuses a session built from any other.
	vars   *sql.EngineVariables
	authMW *authmw.AuthMiddleware
	// sealedProbe gates session creation while the storage barrier is
	// sealed. Nil disables the gate.
	sealedProbe sealedWindowProbe
	// sessions registers every built session's connection with the seal
	// guard, which closes it when a seal reaches it. Nil guards nothing.
	sessions *sealedSessions
	// clientLimit charges each new session to its client address's bucket
	// before any other work. Nil limits nothing.
	clientLimit *clientlimit.Limiter
}

// newSessionBuilder creates a session builder for the engine owning vars, with
// auth middleware and an optional sealed-window probe.
func newSessionBuilder(vars *sql.EngineVariables, authMW *authmw.AuthMiddleware, probe sealedWindowProbe) *sessionBuilder {
	return &sessionBuilder{vars: vars, authMW: authMW, sealedProbe: probe}
}

// Build creates a QRDBSession for a MySQL connection. It extracts the TLS
// state from the underlying connection, authenticates via the auth
// middleware chain, and returns a QRDBSession scoped to the authenticated
// tenant. When no auth middleware is configured, a default session with
// nil identity is returned.
func (b *sessionBuilder) Build(ctx context.Context, conn *mysql.Conn, addr string) (sql.Session, error) {
	// A client over its rate is refused before anything else is spent on
	// it, authentication included.
	if err := admitClient(b.clientLimit, conn); err != nil {
		return nil, err
	}
	// Fail closed while the storage barrier is sealed: no SQL session may
	// be established until the operator drives the unseal API. Mirrors
	// the 503 / Unavailable envelope on the other protocol transports.
	if err := probeRefusal(b.sealedProbe); err != nil {
		return nil, err
	}

	base := sql.NewBaseSessionWithClientServerWithVariables(addr, sql.Client{
		Address: addr,
		User:    conn.User,
	}, conn.ConnectionID, b.vars)

	// No auth middleware: return a default tenant session.
	if b.authMW == nil {
		if err := b.sessions.openConn(conn, tenantid.System); err != nil {
			return nil, err
		}
		return provider.NewSession(base, nil), nil
	}

	// Extract TLS connection state from the underlying net.Conn.
	tlsConn, ok := conn.Conn.(*tls.Conn)
	if !ok {
		return nil, &AuthenticationError{
			Err: auth.ErrNoPeerCertificate,
		}
	}
	state := tlsConn.ConnectionState()
	ctx = auth.WithTLSState(ctx, &state)

	// Run the auth middleware chain to authenticate and enrich identity.
	_, identity, err := b.authMW.Authenticate(ctx)
	if err != nil {
		return nil, &AuthenticationError{Err: err}
	}
	if err := b.sessions.openConn(conn, tenantid.Normalize(identity.TenantID)); err != nil {
		return nil, err
	}

	// The chain authenticated the principal once, for the connection; the
	// session re-admits it before each statement, so the connection is
	// refused once its tenant is suspended, and the seal guard closes it
	// (sessionguard.TenantAdmission), ending a cursor no statement gate sees.
	return provider.NewSession(base, identity, provider.WithSessionAdmitter(b.authMW)), nil
}
