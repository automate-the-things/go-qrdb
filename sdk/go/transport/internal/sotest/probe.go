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

package sotest

import (
	"context"
	"sync"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Probe is a QRDBService that answers Health and BarrierRekeyStart and records
// every SO PIN that reaches it in metadata, so a test can assert that one
// never crossed a connection it must not cross. It stands in for a server the
// client cannot trust -- a plaintext listener -- which is why it is not the
// real server: the real one refuses plaintext before the PIN would matter,
// and the property under test is what the CLIENT sends.
type Probe struct {
	pb.UnimplementedQRDBServiceServer
	mu   sync.Mutex
	pins []string
}

// Health reports healthy, so the SDK's Connect succeeds.
func (p *Probe) Health(context.Context, *emptypb.Empty) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{Status: "ok"}, nil
}

// BarrierRekeyStart records any SO PIN the request carried.
func (p *Probe) BarrierRekeyStart(ctx context.Context, _ *pb.BarrierRekeyStartRequest) (*pb.BarrierQuorumRound, error) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		p.mu.Lock()
		p.pins = append(p.pins, md.Get(transport.SOPINMetadataKey)...)
		p.mu.Unlock()
	}
	return &pb.BarrierQuorumRound{Domain: "unseal", Op: "rekey", Required: 2}, nil
}

// SawPIN reports whether any SO PIN reached the probe.
func (p *Probe) SawPIN() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.pins) > 0
}
