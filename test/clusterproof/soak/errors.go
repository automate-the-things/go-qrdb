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

package soak

import (
	"errors"
	"strings"
)

// ErrUnavailable reports a seam with no implementation: the evidence it would
// supply does not exist, and the verdict says so instead of passing.
var ErrUnavailable = errors.New("soak: not available")

// ConfigError reports a run input the soak refuses before it touches the
// cluster.
type ConfigError struct {
	Field  string
	Reason string
	Err    error
}

func (e *ConfigError) Error() string {
	msg := "soak: " + e.Field + ": " + e.Reason
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *ConfigError) Unwrap() error { return e.Err }

// BundleError reports an evidence bundle that cannot be written, or one that
// fails verification: a checksum, a missing or extra file, or a derived file
// that no longer follows from the recorded evidence.
type BundleError struct {
	Path   string
	Reason string
	Err    error
}

func (e *BundleError) Error() string {
	msg := "soak: bundle " + e.Path + ": " + e.Reason
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *BundleError) Unwrap() error { return e.Err }

// ClusterError reports a query to one node of the cluster under test that
// failed.
type ClusterError struct {
	Node string
	Op   string
	Err  error
}

func (e *ClusterError) Error() string {
	msg := "soak: " + e.Op + " on node " + e.Node
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *ClusterError) Unwrap() error { return e.Err }

// NodeExitError reports a fault that was not injected because its target's
// server had already exited by itself.
type NodeExitError struct{ Exit NodeExit }

func (e *NodeExitError) Error() string { return "soak: " + e.Exit.String() }

// NodeStateError reports a fault that was not injected because no read said
// that its target's server was running: the fault could have stopped a server
// that had already exited, and hidden the exit.
type NodeStateError struct {
	Node string
	// Err is the last read's failure.
	Err error
}

func (e *NodeStateError) Error() string {
	return "soak: node " + e.Node + " is not known to run: " + e.Err.Error()
}

func (e *NodeStateError) Unwrap() error { return e.Err }

// LeaderError reports that the cluster named no single leader: none, or
// several, of the nodes that answered reported themselves leader.
type LeaderError struct {
	Leaders  []string
	Failures []string
}

func (e *LeaderError) Error() string {
	msg := "soak: no node reports itself leader"
	if len(e.Leaders) > 1 {
		msg = "soak: several nodes report themselves leader: " + strings.Join(e.Leaders, ", ")
	}
	if len(e.Failures) > 0 {
		msg += "; " + strings.Join(e.Failures, "; ")
	}
	return msg
}
