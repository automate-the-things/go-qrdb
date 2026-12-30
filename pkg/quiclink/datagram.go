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

package quiclink

import (
	"context"
	"errors"
	"fmt"

	quicgo "github.com/quic-go/quic-go"
)

// DatagramHandler takes one datagram of peer. data is the handler's to keep.
//
// It is called for one datagram of a peer at a time, in the order they came
// in, and concurrently for different peers. While it runs, only a bounded
// number of that peer's datagrams wait; those past it are dropped. The peer's
// streams go on.
type DatagramHandler func(peer *Peer, data []byte)

// HandleDatagrams makes h the one handler of the datagrams of every peer, in
// place of the one before it. Without a handler, or with a nil one, datagrams
// are dropped as they come in. A datagram that came in while Config.Authorize
// was being asked about its peer waits for the answer; one of a refused peer
// is never delivered.
func (e *Endpoint) HandleDatagrams(h DatagramHandler) {
	e.datagrams.Store(&h)
}

// receiveDatagrams hands the datagrams of p to the handler until the peer's
// context ends. Config.Authorize must have accepted p.
func (e *Endpoint) receiveDatagrams(p *Peer) {
	for {
		data, err := p.conn.ReceiveDatagram(p.ctx)
		// The peer may have been cut off as its datagram was taken.
		if err != nil || p.ctx.Err() != nil {
			return
		}
		if h := e.datagrams.Load(); h != nil && *h != nil {
			(*h)(p, data)
			continue
		}
		e.cfg.Logger.Debug("quiclink: datagram dropped, no handler", "peer", p.addr(), "size", len(data))
	}
}

// SendDatagram sends data to the peer in one datagram, beside the streams. A
// datagram may be lost, may overtake another, and is never sent again; no
// error tells of that. It does not keep data. It waits while the connection
// has too many datagrams still to send.
//
// Data larger than the connection carries is a *DatagramTooLargeError and
// nothing is sent. Once the connection ended, the error is the cause of
// Peer.Context.
func (p *Peer) SendDatagram(data []byte) error {
	if p.ctx.Err() != nil {
		return context.Cause(p.ctx)
	}
	// A far end that is not a link endpoint may take none.
	if !p.conn.ConnectionState().SupportsDatagrams.Remote {
		return fmt.Errorf("quiclink: peer %s takes no datagrams", p.addr())
	}
	err := p.conn.SendDatagram(data)
	if err == nil {
		return nil
	}
	var large *quicgo.DatagramTooLargeError
	if errors.As(err, &large) {
		return &DatagramTooLargeError{Size: len(data), Max: int(large.MaxDatagramPayloadSize)}
	}
	// The connection ended while the datagram waited; the peer's context may
	// be about to.
	if cause := context.Cause(p.ctx); cause != nil {
		return cause
	}
	if refused := refusal(p.addr(), err); refused != nil {
		return refused
	}
	return err
}
