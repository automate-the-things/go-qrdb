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

package node

import "github.com/jeremyhahn/go-qrdb/internal/holds"

// WithHoldRegistry gives the node the registry of what can be held and of who
// may hold it: the kinds of target and the sources, each with its rule of who
// may act as it and the reasons it may give. The node registers no name of its
// own, and a name registered later is known to the next call. Without this
// option, or with a nil registry, the node has an empty registry of its own,
// which HoldService().Registry() returns.
//
// The names are not replicated. Register the same ones on every member of a
// cluster: a member refuses to place or lift a hold for a name it was not
// given.
func WithHoldRegistry(registry *holds.Registry) NodeOption {
	return func(o *nodeOptions) {
		if registry != nil {
			o.holdRegistry = registry
		}
	}
}

// HoldService returns the node's hold service: it places and lifts holds as
// the sources in the node's registry (WithHoldRegistry), answers whether a
// target is held and by whom, and hands out an event for each change. Place
// and Lift take the caller from the context (sdk.WithIdentity) and ask the
// source's rule about it. The questions ask nothing about the caller: whoever
// hands the service on decides who may ask.
//
// Nil, like Services, until release admission passes and after a refusal, and
// while the node is sealed. Migrating the node's encryption gives it a new
// service over the same registry and holds: the old one's listeners end, so
// ask the node again.
func (n *Node) HoldService() *holds.Service {
	svcNode := n.admittedServices()
	if svcNode == nil {
		return nil
	}
	return svcNode.Holds
}
