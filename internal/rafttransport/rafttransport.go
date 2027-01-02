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

// Package rafttransport decides whether a host runs a Raft transport. qrdbd
// and the embedded node (sdk/go/node) both ask it, so they answer alike.
package rafttransport

import (
	"net"
	"net/netip"
	"strings"
)

// Inputs is what Needed decides from.
type Inputs struct {
	// Alone reports that the member list names no other node.
	Alone bool
	// Joins reports that the node joins a cluster that exists already.
	Joins bool
	// Certificate reports that the node holds a Raft certificate.
	Certificate bool
	// SignsJoins reports that the node signs the certificate requests of
	// joining nodes.
	SignsJoins bool
	// RaftAddress is the address other members dial, and ListenAddress the
	// one the transport binds.
	RaftAddress, ListenAddress string
}

// Needed reports whether a host runs a Raft transport.
//
// A host that names another member, finds its peers at run time, or joins a
// cluster has one. A host alone in its list has one from its first start when
// it can admit a second member: it holds the certificate the transport
// authenticates with, and it signs joins or advertises an address another
// host can dial. That founder is grown without a restart. Every other host
// alone in its list has none, and neither does one that signs no joins and
// whose addresses name no fixed port, which no member could dial. A host that
// signs joins has asked to be grown, so a port no member could dial does not
// turn its transport off: cluster.CheckRaftTransportPort refuses it.
//
// It is the one predicate for quicraft.WithoutTransport and for everything
// that follows from it: the mTLS material and the transport-less Raft timing.
func Needed(in Inputs) bool {
	if !in.Alone || in.Joins {
		return true
	}
	if !in.Certificate {
		return false
	}
	if in.SignsJoins {
		return true
	}
	host, ok := splitFixedPort(in.RaftAddress)
	if !ok {
		return false
	}
	if _, ok := splitFixedPort(in.ListenAddress); !ok {
		return false
	}
	return dialableHost(host)
}

// splitFixedPort returns the host of addr, and whether addr names a port a
// member can dial: one that is set and not chosen by the kernel.
func splitFixedPort(addr string) (host string, ok bool) {
	host, port, err := net.SplitHostPort(addr)
	return host, err == nil && !KernelPort(port)
}

// KernelPort reports whether port, as an address spells it, is one the kernel
// chooses when a socket is opened on it: 0 in any spelling, or left empty. A
// port no socket can be opened on is not, and is left to the transport.
func KernelPort(port string) bool {
	n, err := net.LookupPort("udp", port)
	return err == nil && n == 0
}

// dialableHost reports whether another machine can dial host: it is neither
// empty, nor unspecified, nor this machine's loopback. A name is taken at its
// word and not resolved.
func dialableHost(host string) bool {
	if ip, err := netip.ParseAddr(host); err == nil {
		ip = ip.Unmap()
		return !ip.IsLoopback() && !ip.IsUnspecified()
	}
	name := strings.ToLower(strings.TrimSuffix(host, "."))
	return name != "" && name != "localhost" && !strings.HasSuffix(name, ".localhost")
}
