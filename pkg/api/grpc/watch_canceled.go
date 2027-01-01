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

package grpc

import (
	"errors"

	"google.golang.org/grpc"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// sendWatchCanceled sends the terminal response of a watch the server
// canceled (a *service.WatchCanceledError, such as a consumer that fell
// behind) and does nothing for any other error. That error's status is
// CANCELLED, which a client also sees when its own context ends the stream,
// so the status alone cannot tell the client that events were lost.
func sendWatchCanceled(stream grpc.ServerStreamingServer[pb.WatchResponse], watchID int64, err error) error {
	var canceled *service.WatchCanceledError
	if !errors.As(err, &canceled) {
		return nil
	}
	return stream.Send(&pb.WatchResponse{WatchId: watchID, Canceled: true, CancelReason: err.Error()})
}
