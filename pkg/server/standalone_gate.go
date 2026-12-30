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

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// StandaloneModeHint is the remedy text carried by every raft-only API
// refusal under mode "standalone".
const StandaloneModeHint = capabilities.RaftOnlyHint

// notImplemented is the refusal a registry resolution answers when this node
// cannot serve the named service — because it was composed without it, or
// because the mode gates it (hint names the remedy, e.g. StandaloneModeHint).
//
// It is a SERVICE-layer error, deliberately. This registry is handed to every
// transport, and the refusal used to be *rest.ServiceNotImplementedError — a
// type only the REST transport classified, so REST answered 501 while gRPC,
// unix, QUIC and MCP fell through to their unclassified default and told a
// caller its server had BROKEN for a condition that is a deployment mode
// (go-qrdb#473). service.CapabilityUnsupportedError is the vocabulary every
// transport's classifier already maps to "this node cannot do that": 501,
// codes.Unimplemented, wire.StatusUnimplemented, CodeUnimplemented — and the
// SDK rebuilds transport.CapabilityUnsupportedError from each. Returning it
// here fixes all five transports at once, and removes the server package's
// reach into a transport's error vocabulary.
func notImplemented(svc, hint string) error {
	msg := svc + ": not implemented on this server"
	if hint != "" {
		msg += ": " + hint
	}
	return &service.CapabilityUnsupportedError{Message: msg}
}

// WithStandaloneMode marks the server as running the raft-free standalone
// composition.
//
// Standalone serves the same per-(tenant, db) data plane as raft mode --
// KV, MVCC, watch, lease, lock, transactions and the rest -- through the
// same service registry, so this option no longer narrows the registry.
// What stays raft-only is what is not a property of one database's data:
// cluster membership, which the admin service refuses over a standalone
// host; rebalance, which this option answers with standaloneRebalance; shard
// backup (the caller does not pass that singleton in this mode); and the etcd
// compatibility listener, which startEtcd refuses under this option with
// StandaloneModeHint. The
// etcd listener is a separate product surface with its own capability flag
// (capabilities.Capabilities.Etcd, raft-only), not one of the data-plane
// families standalone was brought to parity on.
func WithStandaloneMode() ServerOption {
	return func(o *serverOptions) { o.standaloneMode = true }
}

// standaloneRebalance is the rebalance service of a standalone server: it
// refuses every verb with the remedy. A transport with no rebalance service
// serves no rebalance route, method or tool, and each then answers in its own
// words that it does not know the verb. With this service the verbs stay
// registered, so a permission check still runs before the refusal.
type standaloneRebalance struct{}

var _ service.RebalanceServicer = standaloneRebalance{}

// GetShardStats refuses with the standalone remedy.
func (standaloneRebalance) GetShardStats(context.Context, uint64) (*service.ShardStats, error) {
	return nil, notImplemented("rebalance", StandaloneModeHint)
}

// CreateRebalancePlan refuses with the standalone remedy.
func (standaloneRebalance) CreateRebalancePlan(context.Context, *service.RebalancePlanOptions) (*service.RebalancePlanResult, error) {
	return nil, notImplemented("rebalance", StandaloneModeHint)
}

// ExecuteRebalance refuses with the standalone remedy.
func (standaloneRebalance) ExecuteRebalance(context.Context, *service.RebalancePlanResult) (*service.RebalanceExecutionResult, error) {
	return nil, notImplemented("rebalance", StandaloneModeHint)
}

// GetImbalanceReport refuses with the standalone remedy.
func (standaloneRebalance) GetImbalanceReport(context.Context) (*service.ImbalanceReportResult, error) {
	return nil, notImplemented("rebalance", StandaloneModeHint)
}
