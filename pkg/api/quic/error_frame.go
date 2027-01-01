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

package quic

import (
	"log/slog"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
)

// internalErrorMessage is what a caller is told when the server cannot say
// more: a recovered handler panic, or an error frame that could not be built.
const internalErrorMessage = "internal server error"

// errorPayloadOf is err as an error frame body: its message, and the delay it
// names (errclass.RetryAfter), which is the same delay REST sends as
// Retry-After and gRPC as RetryInfo.
func errorPayloadOf(err error) wire.ErrorPayload {
	p := wire.ErrorPayload{Message: errclass.Message(err)}
	p.RetryAfter, p.HasRetryAfter = errclass.RetryAfter(err)
	if reason, md, ok := errclass.Refusal(err); ok {
		p.Info = &wire.ErrorInfo{Domain: replicaforward.ErrorDomain, Reason: reason, Metadata: md}
	}
	return p
}

// errorFrameBody encodes p as the body of an error frame whose status is st.
// Every non-OK frame this server writes has its body built here, so a client
// decodes one format whatever refused the request.
//
// Encoding cannot fail for a payload wire.EncodeErrorPayload accepts -- it
// repairs a message that is not valid UTF-8 -- but the error is not dropped:
// it is logged, and the caller is told the request failed inside the server,
// with the status that says so, rather than given an empty body.
func errorFrameBody(st uint16, p wire.ErrorPayload) (uint16, []byte) {
	body, err := wire.EncodeErrorPayload(st, p)
	if err == nil {
		return st, body
	}
	slog.Error("quic: error frame could not be encoded", "status", wire.StatusName(st), "error", err)
	body, err = wire.EncodeErrorPayload(wire.StatusError, wire.ErrorPayload{Message: internalErrorMessage})
	if err != nil {
		// A constant message with no detail always encodes; if even it does
		// not, the empty body is itself a valid, empty google.rpc.Status.
		slog.Error("quic: internal-error frame could not be encoded", "error", err)
		return wire.StatusError, nil
	}
	return wire.StatusError, body
}

// errorFrame is err as an error frame with status st.
func errorFrame(st uint16, err error) (uint16, []byte) {
	return errorFrameBody(st, errorPayloadOf(err))
}
