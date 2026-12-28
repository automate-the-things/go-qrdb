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

package embedded

import (
	"bytes"
	"maps"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// enrollSession is one open enrollment: what was issued, and for whom.
type enrollSession struct {
	id           string
	tenantID     string
	factorType   transport.FactorType
	invitationID string
	userID       uint64
	challenge    []byte
	metadata     map[string]string
	expiresAt    time.Time
}

// enrollSessionStore holds the open enrollments of one node. It is separate
// from the login sessions, so neither ceremony can consume the other's. A
// session is an immutable snapshot: put copies it in, take removes it, and
// nothing else reads or changes one.
type enrollSessionStore struct {
	mu       sync.Mutex
	sessions map[string]enrollSession
}

func newEnrollSessionStore() *enrollSessionStore {
	return &enrollSessionStore{sessions: make(map[string]enrollSession)}
}

// put stores a copy of session that shares no memory with the caller's, and
// drops every session that has expired at now.
func (s *enrollSessionStore) put(session enrollSession, now time.Time) {
	session.challenge = bytes.Clone(session.challenge)
	session.metadata = maps.Clone(session.metadata)
	s.mu.Lock()
	defer s.mu.Unlock()
	maps.DeleteFunc(s.sessions, func(_ string, open enrollSession) bool { return !now.Before(open.expiresAt) })
	s.sessions[session.id] = session
}

// take removes the session named id and returns it.
func (s *enrollSessionStore) take(id string) (enrollSession, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	session, ok := s.sessions[id]
	delete(s.sessions, id)
	return session, ok
}
