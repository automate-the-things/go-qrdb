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

//go:build clusterproof

package workload

import (
	"strconv"
	"strings"
)

// ConfigError is a configuration the workload cannot run.
type ConfigError struct {
	Field  string
	Reason string
}

func (e *ConfigError) Error() string {
	return "workload: config " + e.Field + ": " + e.Reason
}

// UnknownProtocolError is a Config.Protocol with no SDK transport behind it.
type UnknownProtocolError struct {
	Protocol string
}

func (e *UnknownProtocolError) Error() string {
	return "workload: unknown protocol " + strconv.Quote(e.Protocol) + " (want quic, grpc or rest)"
}

// UnsupportedTransportError is a transport that connected but does not carry
// the guarded verbs the workload drives.
type UnsupportedTransportError struct {
	Protocol string
}

func (e *UnsupportedTransportError) Error() string {
	return "workload: transport " + strconv.Quote(e.Protocol) + " does not support compare-and-swap"
}

// DialError is a failure to reach one endpoint.
type DialError struct {
	Endpoint string
	Err      error
}

func (e *DialError) Error() string {
	return "workload: dial " + e.Endpoint + ": " + e.Err.Error()
}

func (e *DialError) Unwrap() error { return e.Err }

// FinalReadError lists the keys no endpoint answered during the final read.
// The history still records every attempt; the ledger reports those keys as
// unread.
type FinalReadError struct {
	Keys []string
}

func (e *FinalReadError) Error() string {
	return "workload: final read: no endpoint answered for " + strconv.Itoa(len(e.Keys)) +
		" key(s): " + strings.Join(e.Keys, ", ")
}
