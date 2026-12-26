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

import (
	"context"
	"log/slog"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/config"
)

// sealedWindowPollInterval is the cadence at which ServeSealedWindow
// samples the probe's sealed flag while waiting for the operator to
// drive the public unseal API. 250ms gives operators a near-immediate
// transition once the unseal RPC commits while keeping idle polling
// cost trivial.
const sealedWindowPollInterval = 250 * time.Millisecond

// SealedWindowStartError is returned by ServeSealedWindow when the
// API-only sealed-window listener cannot be constructed or started.
type SealedWindowStartError struct {
	Err error
}

// Error implements the error interface.
func (e *SealedWindowStartError) Error() string {
	if e.Err != nil {
		return "server: sealed-window listener start failed: " + e.Err.Error()
	}
	return "server: sealed-window listener start failed"
}

// Unwrap returns the underlying error.
func (e *SealedWindowStartError) Unwrap() error { return e.Err }

// SealedWindowCanceledError is returned by ServeSealedWindow when ctx is
// canceled (e.g. SIGINT/SIGTERM) before the operator drives the barrier
// unsealed. Callers use errors.As to distinguish a clean shutdown from
// an abnormal listener failure.
type SealedWindowCanceledError struct {
	Err error
}

// Error implements the error interface.
func (e *SealedWindowCanceledError) Error() string {
	if e.Err != nil {
		return "server: sealed-window wait canceled: " + e.Err.Error()
	}
	return "server: sealed-window wait canceled"
}

// Unwrap returns the underlying context error.
func (e *SealedWindowCanceledError) Unwrap() error { return e.Err }

// NilSealedWindowProbeError is returned by ServeSealedWindow when no
// probe is supplied — without a probe there is no way to observe the
// unseal transition, so the listener would serve forever.
type NilSealedWindowProbeError struct{}

// Error implements the error interface.
func (e *NilSealedWindowProbeError) Error() string {
	return "server: sealed-window listener requires a non-nil probe"
}

// ServeSealedWindow brings up the pre-host sealed-window listener: an
// API-only multi-protocol server (no KV / admin services) that exposes
// ONLY the endpoints on the canonical sealed-window allowlist
// (pkg/api/sealedwindow), gated by the sealed-window middleware /
// interceptors installed by withSealedWindowListener.
//
// The function blocks until the window closes or ctx is canceled, then
// stops the listener cleanly. The window closes once the probe reports
// unsealed (operator-driven) and the ceremony core from
// WithCeremonyService no longer holds it: an initial ceremony whose system
// SO record is not yet durable keeps the window -- its allowlist and the
// retried CeremonyInitialize -- open with the barrier unsealed
// (ceremony.CeremonyService.HoldsSealedWindow). On unseal it
// returns nil; on cancellation it returns *SealedWindowCanceledError so
// callers can treat shutdown-during-unseal as a clean exit.
//
// opts carry the seal-layer services the listener serves —
// WithBarrierService, WithCeremonyService, WithCredentialService,
// WithBarrierRegistry — plus TLS and any other composition options.
// The boot-time listener's gate (withSealedWindowListener(probe)) is
// appended automatically, so it wins over any WithSealedWindowProbe in
// opts. The listener installs no authentication middleware unless opts
// supply one, so its allowlist is anonymous while the barrier is sealed;
// once the window closes every request on every transport is refused,
// on the request itself, before the poll below notices and stops the
// listener. The SQL wire protocols are not started. All in-memory ceremony state
// (enclave-held pending shares, cache-only officer registrations,
// outstanding claim challenges) lives in the service instances supplied
// via opts, so it survives the listener teardown; callers MUST reuse
// those same instances in the post-unseal service graph.
//
// The unseal transition is observed by polling the probe on a 250ms
// ticker (channel-based; no time.Sleep), matching the daemon's
// historical behavior.
func ServeSealedWindow(ctx context.Context, cfg *config.Config, probe SealedWindowProbe, opts ...ServerOption) error {
	if probe == nil {
		return &NilSealedWindowProbeError{}
	}

	serverOpts := make([]ServerOption, 0, len(opts)+1)
	serverOpts = append(serverOpts, opts...)
	serverOpts = append(serverOpts, withSealedWindowListener(probe))

	srv := New(cfg, nil, nil, serverOpts...)
	if err := srv.Start(); err != nil {
		return &SealedWindowStartError{Err: err}
	}

	slog.Info("barrier sealed; sealed-window listener up, waiting for unseal")

	ticker := time.NewTicker(sealedWindowPollInterval)
	defer ticker.Stop()

	// The window closes on the listener probe, never the bare barrier: the
	// probe also holds it while the ceremony's system SO handoff is pending
	// (sealedWindowListenerProbe.IsSealed), and the ceremony core answers
	// only once an Initialize writing the SO record has finished. A window
	// that reads sealed again once stopped -- the barrier resealed under
	// the poll -- is served again rather than reported unsealed.
	for {
		if !srv.sealedListener.IsSealed() {
			srv.Stop()
			if !srv.sealedListener.IsSealed() {
				slog.Info("barrier unsealed; tearing down sealed-window listener")
				return nil
			}
			slog.Warn("sealed window reopened while tearing down; serving it again")
			srv = New(cfg, nil, nil, serverOpts...)
			if err := srv.Start(); err != nil {
				return &SealedWindowStartError{Err: err}
			}
		}
		select {
		case <-ctx.Done():
			srv.Stop()
			return &SealedWindowCanceledError{Err: ctx.Err()}
		case <-ticker.C:
		}
	}
}
