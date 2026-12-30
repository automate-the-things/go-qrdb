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

package server

import "github.com/jeremyhahn/go-qrdb/pkg/quiclink"

// QUICLinkHandler returns the handler that serves the node API on a stream of
// the embedder's QUIC link, and false when the node composes no QUIC API. The
// embedder registers it on its endpoint under wire.ProtocolV3 of
// pkg/api/quic/wire; a peer then calls the node on a connection either end
// dialled, as the user its certificate authenticates on the QUIC listener.
//
// Ask for it after Start has returned. It serves until Stop, and resets every
// stream after.
func (s *Server) QUICLinkHandler() (quiclink.StreamHandler, bool) {
	if s.quicSrv == nil {
		return nil, false
	}
	return s.quicSrv.ServeLinkStream, true
}
