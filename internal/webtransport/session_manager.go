package webtransport

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

type unestablishedSession struct {
	Streams    []streamWithHeader[*quic.Stream]
	UniStreams []streamWithHeader[*quic.ReceiveStream]

	// RejectedStreams and RejectedUniStreams count the streams refused at a
	// buffering cap. The peer opened them for this session all the same, so
	// they count against its stream limit once it is established.
	RejectedStreams    uint64
	RejectedUniStreams uint64

	Timer *time.Timer
}

type streamWithHeader[T any] struct {
	Stream    T
	HeaderLen uint64
}

type sessionEntry struct {
	// at any point in time, only one of these will be non-nil
	Unestablished *unestablishedSession
	Session       *Session
}

const maxRecentlyClosedSessions = 16

// Streams that arrive for a session that is not established yet are buffered
// (draft-ietf-webtrans-http3-16 section 4.6), at most
// maxBufferedStreamsPerSession for one session and maxBufferedStreamsPerConn
// for all of them on one connection. A stream beyond either cap is rejected
// with WT_BUFFERED_STREAM_REJECTED.
const (
	maxBufferedStreamsPerSession = 16
	maxBufferedStreamsPerConn    = 64
)

type sessionManager struct {
	timeout time.Duration

	// numBuffered counts the streams buffered for all unestablished sessions.
	numBuffered int

	mx                     sync.Mutex
	sessions               map[sessionID]sessionEntry
	recentlyClosedSessions []sessionID
	// reserved is set while an Extended CONNECT holds the connection's only
	// session slot (no WebTransport flow control) between admission and
	// AddSession, so a second CONNECT cannot be answered 200 meanwhile.
	reserved bool
}

func newSessionManager(timeout time.Duration) *sessionManager {
	return &sessionManager{
		timeout:  timeout,
		sessions: make(map[sessionID]sessionEntry),
	}
}

// AddStream adds a new bidirectional stream to a WebTransport session.
// If the WebTransport session has not yet been established,
// the stream is buffered until the session is established.
// If that takes longer than timeout, the stream is reset.
func (m *sessionManager) AddStream(str *quic.Stream, id sessionID, headerLen uint64) {
	m.mx.Lock()
	defer m.mx.Unlock()

	if entry, ok := m.sessions[id]; ok && entry.Session != nil {
		if entry.Session.closed() {
			// The session ended but deleteSession has not run yet: answer
			// as for a recently closed session.
			str.CancelRead(WTBufferedStreamRejectedErrorCode)
			str.CancelWrite(WTBufferedStreamRejectedErrorCode)
			return
		}
		entry.Session.addIncomingStream(str, headerLen)
		return
	}
	sess := m.bufferSlot(id)
	if sess == nil {
		if entry, ok := m.sessions[id]; ok && entry.Unestablished != nil {
			entry.Unestablished.RejectedStreams++
		}
		str.CancelRead(WTBufferedStreamRejectedErrorCode)
		str.CancelWrite(WTBufferedStreamRejectedErrorCode)
		return
	}
	sess.Streams = append(
		sess.Streams,
		streamWithHeader[*quic.Stream]{Stream: str, HeaderLen: headerLen},
	)
}

// AddUniStream adds a new unidirectional stream to a WebTransport session.
// If the WebTransport session has not yet been established,
// the stream is buffered until the session is established.
// If that takes longer than timeout, the stream is reset.
func (m *sessionManager) AddUniStream(str *quic.ReceiveStream, id sessionID, headerLen uint64) {
	m.mx.Lock()
	defer m.mx.Unlock()

	if entry, ok := m.sessions[id]; ok && entry.Session != nil {
		if entry.Session.closed() {
			// See AddStream.
			str.CancelRead(WTBufferedStreamRejectedErrorCode)
			return
		}
		entry.Session.addIncomingUniStream(str, headerLen)
		return
	}
	sess := m.bufferSlot(id)
	if sess == nil {
		if entry, ok := m.sessions[id]; ok && entry.Unestablished != nil {
			entry.Unestablished.RejectedUniStreams++
		}
		str.CancelRead(WTBufferedStreamRejectedErrorCode)
		return
	}
	sess.UniStreams = append(
		sess.UniStreams,
		streamWithHeader[*quic.ReceiveStream]{Stream: str, HeaderLen: headerLen},
	)
}

// bufferSlot returns the unestablished session that buffers one more stream
// for id, or nil if the stream must be rejected: the session was recently
// closed or its buffering deadline expired, or a buffering cap is reached.
// It must be called with m.mx held.
func (m *sessionManager) bufferSlot(id sessionID) *unestablishedSession {
	if m.numBuffered >= maxBufferedStreamsPerConn {
		return nil
	}
	entry, ok := m.sessions[id]
	if !ok {
		// Receiving a stream for an unknown session is expected to be rare,
		// so the performance impact of searching through the slice is negligible.
		if slices.Contains(m.recentlyClosedSessions, id) {
			return nil
		}
		entry = sessionEntry{Unestablished: &unestablishedSession{}}
		// The deadline starts with the first buffered stream; later streams
		// never extend it.
		entry.Unestablished.Timer = time.AfterFunc(m.timeout, func() { m.onTimer(id) })
		m.sessions[id] = entry
	} else if len(entry.Unestablished.Streams)+len(entry.Unestablished.UniStreams) >= maxBufferedStreamsPerSession {
		return nil
	}
	m.numBuffered++
	return entry.Unestablished
}

// releaseBuffered stops the deadline of an unestablished session and
// releases its buffered streams from the connection's count.
// It must be called with m.mx held.
func (m *sessionManager) releaseBuffered(sess *unestablishedSession) {
	if sess.Timer != nil {
		sess.Timer.Stop()
	}
	m.numBuffered -= len(sess.Streams) + len(sess.UniStreams)
}

// hasSession reports whether an established session exists.
// tryReserve claims the connection's only session slot for a CONNECT that is
// about to be answered without WebTransport flow control. It reports false if
// a session exists or another CONNECT holds the reservation. A successful
// reservation ends with AddSession or releaseReservation.
func (m *sessionManager) tryReserve() bool {
	m.mx.Lock()
	defer m.mx.Unlock()

	if m.reserved {
		return false
	}
	for _, entry := range m.sessions {
		if entry.Session != nil {
			return false
		}
	}
	m.reserved = true
	return true
}

// releaseReservation gives up a reservation taken by tryReserve whose session
// was never added.
func (m *sessionManager) releaseReservation() {
	m.mx.Lock()
	defer m.mx.Unlock()

	m.reserved = false
}

func (m *sessionManager) onTimer(id sessionID) {
	m.mx.Lock()
	defer m.mx.Unlock()

	sessionEntry, ok := m.sessions[id]
	if !ok { // session already closed
		return
	}
	if sessionEntry.Session != nil { // session already established
		return
	}
	for _, str := range sessionEntry.Unestablished.Streams {
		str.Stream.CancelRead(WTBufferedStreamRejectedErrorCode)
		str.Stream.CancelWrite(WTBufferedStreamRejectedErrorCode)
	}
	for _, uniStr := range sessionEntry.Unestablished.UniStreams {
		uniStr.Stream.CancelRead(WTBufferedStreamRejectedErrorCode)
	}
	m.releaseBuffered(sessionEntry.Unestablished)
	delete(m.sessions, id)
}

// AddSession adds a new WebTransport session.
func (m *sessionManager) AddSession(id sessionID, s *Session) {
	m.mx.Lock()
	defer m.mx.Unlock()

	entry, ok := m.sessions[id]

	if ok && entry.Unestablished != nil {
		// We might already have an entry of this session.
		// This can happen when we receive streams for this WebTransport session before we complete
		// the Extended CONNECT request.
		for _, str := range entry.Unestablished.Streams {
			s.addIncomingStream(str.Stream, str.HeaderLen)
		}
		for _, uniStr := range entry.Unestablished.UniStreams {
			s.addIncomingUniStream(uniStr.Stream, uniStr.HeaderLen)
		}
		// A peer that opens streams before it reads the 200 can hit a
		// buffering cap: those streams still count, or a peer past the
		// stream limit would never close the session. The server adds the
		// session before it sends the 200, so streams opened after it are
		// never buffered.
		s.addRejectedStreams(entry.Unestablished.RejectedStreams, entry.Unestablished.RejectedUniStreams)
		m.releaseBuffered(entry.Unestablished)
		entry.Unestablished = nil
	}
	m.sessions[id] = sessionEntry{Session: s}
	m.reserved = false

	context.AfterFunc(s.Context(), func() {
		m.deleteSession(id)
	})
}

func (m *sessionManager) deleteSession(id sessionID) {
	m.mx.Lock()
	defer m.mx.Unlock()

	delete(m.sessions, id)
	m.recentlyClosedSessions = append(m.recentlyClosedSessions, id)
	if len(m.recentlyClosedSessions) > maxRecentlyClosedSessions {
		m.recentlyClosedSessions = m.recentlyClosedSessions[1:]
	}
}

func (m *sessionManager) Close() {
	m.mx.Lock()
	defer m.mx.Unlock()

	for _, entry := range m.sessions {
		if entry.Unestablished != nil {
			m.releaseBuffered(entry.Unestablished)
		}
	}
	clear(m.sessions)
}
