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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestFrameTransport_UpdatePoolRefusesANilRequest pins that a nil
// UpdatePool request is refused with a typed error and never framed.
func TestFrameTransport_UpdatePoolRefusesANilRequest(t *testing.T) {
	frames := newRecordingFrames()
	tr := NewFrameTransport("", frames.send)

	_, err := tr.UpdatePool(context.Background(), nil)
	var nre *transport.NilRequestError
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "UpdatePool" || !errors.As(err, &nre) {
		t.Fatalf("UpdatePool(nil) = %T %v, want RequestError wrapping NilRequestError", err, err)
	}
	if len(frames.sent) != 0 {
		t.Fatalf("a nil request reached the wire: %v", frames.sent)
	}
}

// TestFrameTransport_UpdatePoolFramesARequest pins that the guard refuses
// only nil: a populated request is framed.
func TestFrameTransport_UpdatePoolFramesARequest(t *testing.T) {
	frames := newRecordingFrames()
	tr := NewFrameTransport("", frames.send)

	_, _ = tr.UpdatePool(context.Background(), &transport.UpdateVolumePoolRequest{Name: "p"})
	if len(frames.sent) != 1 {
		t.Fatalf("frames sent = %v, want one UpdatePool frame", frames.sent)
	}
}
