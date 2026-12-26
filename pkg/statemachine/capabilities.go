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

package statemachine

import "github.com/jeremyhahn/go-qrdb/pkg/capabilities"

// profileFields maps each state-machine Capability to the capability-profile
// flag it decides. A profile flag with no entry here is not a property of the
// state machine — vector search runs on its own storage, clustering and
// backup on the raft host — and Narrow leaves it alone.
var profileFields = map[Capability]func(*capabilities.Capabilities) *bool{
	CapabilityKV:          func(c *capabilities.Capabilities) *bool { return &c.KV },
	CapabilityBatch:       func(c *capabilities.Capabilities) *bool { return &c.Batch },
	CapabilityTransaction: func(c *capabilities.Capabilities) *bool { return &c.Transaction },
	CapabilityMVCC:        func(c *capabilities.Capabilities) *bool { return &c.MVCC },
	CapabilityIndex:       func(c *capabilities.Capabilities) *bool { return &c.Index },
	CapabilityLease:       func(c *capabilities.Capabilities) *bool { return &c.Lease },
	CapabilityWatch:       func(c *capabilities.Capabilities) *bool { return &c.Watch },
	CapabilityTimeSeries:  func(c *capabilities.Capabilities) *bool { return &c.TimeSeries },
}

// Narrow returns profile with every flag the state machine decides turned off
// unless the descriptor declares it. It only ever narrows: a flag the build,
// the run mode or the configuration already turned off stays off.
//
// Distributed locking is derived rather than declared: a lock is a leased key
// taken by a transaction and waited on through a watch, so it is available
// exactly when all three are.
func (d Descriptor) Narrow(profile capabilities.Capabilities) capabilities.Capabilities {
	for c, field := range profileFields {
		if flag := field(&profile); !d.Has(c) {
			*flag = false
		}
	}
	profile.Lock = profile.Lock && profile.Transaction && profile.Lease && profile.Watch
	return profile
}

// NarrowCapabilities narrows a raft node's capability profile — the build-tag
// x mode x configuration profile config.EffectiveCapabilities computes — to
// what the state machine it runs actually serves, so the node's capability
// report names the real sm_type rather than every feature the binary could
// serve on some other one. The (type, backend) pair resolves exactly as
// ResolveTyped resolves it.
func (r *Registry) NarrowCapabilities(profile capabilities.Capabilities, smType, smBackend string) (capabilities.Capabilities, error) {
	e, err := r.lookup(r.typedName(smType, smBackend))
	if err != nil {
		return capabilities.Capabilities{}, err
	}
	return e.descriptor.Narrow(profile), nil
}

// NarrowCapabilities narrows profile by a state machine in the default
// registry; see Registry.NarrowCapabilities.
func NarrowCapabilities(profile capabilities.Capabilities, smType, smBackend string) (capabilities.Capabilities, error) {
	return defaultRegistry.NarrowCapabilities(profile, smType, smBackend)
}
