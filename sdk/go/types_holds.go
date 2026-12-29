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

package sdk

import "github.com/jeremyhahn/go-qrdb/internal/holds"

// Holds: a source holds a target for a reason, and while one hold stands the
// target is held. The embedder registers the kinds of target and the sources
// in a HoldRegistry, passes it with node.WithHoldRegistry, and reaches the
// service with (*node.Node).HoldService.
type (
	// HoldRegistry has the kinds of target that can be held and the sources
	// that may hold them. Build it with NewHoldRegistry.
	HoldRegistry = holds.Registry
	// HoldActRule is a source's own rule of who may act as it.
	HoldActRule = holds.ActRule
	// HoldReason is the code of why a source holds a target, one of those the
	// source registered.
	HoldReason = holds.Reason

	// HoldService places holds, lifts them, answers whether a target is held,
	// lists the holds of a target or a source, and hands out listeners.
	HoldService = holds.Service
	// HoldID names one hold: the kind of target, the target and the source.
	HoldID = holds.ID
	// HoldRecord is one standing hold: its ID, the reason, the source's
	// reference, who asked for it and when.
	HoldRecord = holds.Record

	// HoldEvent is one placing or lifting of a hold.
	HoldEvent = holds.Event
	// HoldChange says which of the two a HoldEvent is.
	HoldChange = holds.Change
	// HoldListener is one in-process reader of the events, from
	// HoldService.Listen. One that is no longer read must be removed.
	HoldListener = holds.Listener
)

// The HoldChange values.
const (
	HoldPlaced = holds.ChangePlaced
	HoldLifted = holds.ChangeLifted
)

// The errors of the registry, the service and a listener.
type (
	// HoldMalformedNameError refuses to register a malformed name.
	HoldMalformedNameError = holds.MalformedNameError
	// HoldAlreadyRegisteredError refuses to register a name a second time.
	HoldAlreadyRegisteredError = holds.AlreadyRegisteredError
	// HoldMissingRuleError refuses to register a source without a rule.
	HoldMissingRuleError = holds.MissingRuleError
	// HoldMissingReasonError refuses to register a source without a reason.
	HoldMissingReasonError = holds.MissingReasonError
	// HoldUnregisteredError refuses a kind, a source or a reason that was not
	// registered.
	HoldUnregisteredError = holds.UnregisteredError
	// HoldNotSourceError refuses a caller that may not act as the source.
	HoldNotSourceError = holds.NotSourceError
	// HoldInvalidFieldError refuses a hold with an empty or malformed field.
	HoldInvalidFieldError = holds.InvalidFieldError
	// HoldMalformedRecordError reports a stored hold that cannot be read. Its
	// target must be taken as held.
	HoldMalformedRecordError = holds.MalformedRecordError
	// HoldStoreError reports that the node's store failed. After a Place or a
	// Lift it is not known whether the change was made; asking again is safe.
	HoldStoreError = holds.StoreError
	// HoldListenerEndedError reports a listener that was removed, or whose
	// service has stopped.
	HoldListenerEndedError = holds.ListenerEndedError
)

// NewHoldRegistry returns an empty registry.
var NewHoldRegistry = holds.NewRegistry
