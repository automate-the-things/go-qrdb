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

//go:build qrdb_vlog

package service

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// newWatches returns the watches cfg composes, nil without a store for them.
// With no provider the software one keeps each key in its watch's record.
func newWatches(cfg LogServiceConfig) *vlog.Watches {
	if cfg.Watches == nil {
		return nil
	}
	signers := cfg.Signers
	if signers == nil {
		signers = vlog.NewSoftwareHeadSignerProvider(vlog.WatchKeyReader(cfg.Watches))
	}
	now := cfg.Clock
	if now == nil {
		now = clock.Real()
	}
	return vlog.NewWatches(cfg.Watches, signers, now.Now)
}

// watchTenant returns the watches and the tenant a request reaches: the
// caller's own, for an empty requested one.
func (s *logService) watchTenant(ctx context.Context, requested, op string) (*vlog.Watches, string, error) {
	own, err := tenant.Confine(ctx, requested, op)
	if err != nil {
		return nil, "", err
	}
	if s.watches == nil {
		return nil, "", &SubsystemNotConfiguredError{Subsystem: "vlog watch store"}
	}
	return s.watches, routingTenant(own), nil
}

// CreateWatch starts a watch and makes its cosigner keys.
func (s *logService) CreateWatch(ctx context.Context, req *CreateWatchRequest) (*vlog.Watch, error) {
	watches, own, err := s.watchTenant(ctx, req.TenantID, "watch a verifiable log")
	if err != nil {
		return nil, err
	}
	return watches.Create(ctx, own, req.Watch)
}

// ListWatches lists a tenant's watches in the order of their origins.
func (s *logService) ListWatches(ctx context.Context, req *ListWatchesRequest) ([]vlog.Watch, error) {
	watches, own, err := s.watchTenant(ctx, req.TenantID, "list the watched verifiable logs")
	if err != nil {
		return nil, err
	}
	return watches.List(ctx, own)
}

// DeleteWatch ends a watch.
func (s *logService) DeleteWatch(ctx context.Context, req *DeleteWatchRequest) error {
	watches, own, err := s.watchTenant(ctx, req.TenantID, "end the watch of a verifiable log")
	if err != nil {
		return err
	}
	return watches.Delete(ctx, own, req.Origin)
}

// Cosign cosigns a checkpoint of a watched log. It answers only after the
// checkpoint is committed as the last one of the watch.
func (s *logService) Cosign(ctx context.Context, req *CosignRequest) (*CosignResponse, error) {
	watches, own, err := s.watchTenant(ctx, req.TenantID, "cosign a verifiable log's checkpoint")
	if err != nil {
		return nil, err
	}
	lines, err := watches.Cosign(ctx, own, req.Checkpoint, req.OldSize, req.Consistency)
	if err != nil {
		return nil, err
	}
	return &CosignResponse{Signatures: lines}, nil
}
