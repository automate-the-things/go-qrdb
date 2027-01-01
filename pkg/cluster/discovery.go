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

package cluster

import (
	"net"
	"net/netip"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/discovery"
)

// Options is the transport-neutral input for discovery-based cluster
// bootstrap. Callers — the qrdbd daemon and embedders such as go-xkms or
// go-quicbaas — translate their own CLI flags or YAML configuration into an
// Options value, keeping pkg/cluster free of any flag or config coupling.
type Options struct {
	// Method selects the discovery mechanism: "static", "multicast",
	// "dns", or "token".
	Method string

	// NodeID is this node's unique identifier (its ReplicaID within the
	// shard) used when announcing itself to peers.
	NodeID uint64

	// RaftAddress is this node's Raft network address to announce.
	RaftAddress string

	// MinPeers is the minimum cluster size used for quorum. Zero means the
	// package default (defaultMinPeers).
	MinPeers int

	// Peers holds "id=address" specifications for static discovery.
	Peers []string

	// MulticastSecret is the HMAC-SHA256 shared secret for multicast
	// discovery. Optional; when empty the daemon rejects multicast, but
	// embedders may run unauthenticated multicast on trusted networks.
	MulticastSecret string

	// DeploymentID isolates multicast discovery to a specific deployment.
	DeploymentID uint64

	// MulticastGroup overrides the default multicast address. Optional.
	MulticastGroup string

	// DNSDomain is the domain queried for DNS SRV discovery.
	DNSDomain string

	// DNSService is the SRV service label (default "_raft").
	DNSService string

	// DNSProto is the SRV protocol label (default "_udp").
	DNSProto string

	// TokenEndpoint is the URL of the token discovery service.
	TokenEndpoint string

	// Token is the shared bootstrap token sent as a bearer credential.
	Token string

	// TokenClusterSize is the expected number of nodes token discovery
	// waits for before returning.
	TokenClusterSize int

	// AllowInsecureTokenHTTP permits http:// token endpoints for
	// development and testing. Production endpoints must use https://.
	AllowInsecureTokenHTTP bool
}

// discoveryBuilder constructs a discovery.Method from Options. Each method
// has its own builder; the set is registered in discoveryBuilders.
type discoveryBuilder func(Options) (discovery.Method, error)

// discoveryBuilders maps discovery method names to their builder functions.
// This map is the single source of truth for which methods qrdb supports;
// adding a method here makes it available to every caller (daemon and
// embedders) without further wiring.
var discoveryBuilders = map[string]discoveryBuilder{
	"static":    buildStaticDiscovery,
	"multicast": buildMulticastDiscovery,
	"dns":       buildDNSDiscovery,
	"token":     buildTokenDiscovery,
}

// BuildDiscovery constructs the discovery.Method named by opts.Method.
// It returns UnknownDiscoveryError for an unregistered method name and a
// method-specific error when required inputs are missing or invalid.
func BuildDiscovery(opts Options) (discovery.Method, error) {
	builder, ok := discoveryBuilders[opts.Method]
	if !ok {
		return nil, &UnknownDiscoveryError{Name: opts.Method}
	}
	return builder(opts)
}

// ValidateOptions checks opts the same way BuildDiscovery's own builder
// would -- an unknown method, a malformed static peer, a missing
// multicast-secret or dns-domain -- WITHOUT constructing anything or
// starting a side effect (buildMulticastDiscovery's own builder calls
// md.Start()). It exists for a caller that must fail fast on bad discovery
// flags before some OTHER side effect of its own boot sequence runs -- a
// listener, a sealed window -- which BuildDiscovery's own call site may
// not reach until well after that side effect has already started.
//
// BuildDiscovery does not call this itself: each builder's own
// precondition check already IS this validation, inlined, so calling both
// would run it twice on the construction path. A caller validates once,
// early, with this, and constructs once, naturally, with BuildDiscovery.
func ValidateOptions(opts Options) error {
	switch opts.Method {
	case "static":
		_, err := ParsePeers(opts.Peers)
		return err
	case "multicast":
		if opts.MulticastSecret == "" {
			return &MissingFlagError{Flag: "multicast-secret"}
		}
		return nil
	case "dns":
		if opts.DNSDomain == "" {
			return &MissingFlagError{Flag: "dns-domain"}
		}
		return nil
	case "token":
		if opts.TokenEndpoint == "" {
			return &MissingFlagError{Flag: "discovery-endpoint"}
		}
		if opts.Token == "" {
			return &MissingFlagError{Flag: "discovery-token"}
		}
		return nil
	default:
		return &UnknownDiscoveryError{Name: opts.Method}
	}
}

// buildStaticDiscovery creates a StaticDiscovery from the parsed peers.
func buildStaticDiscovery(opts Options) (discovery.Method, error) {
	members, err := ParsePeers(opts.Peers)
	if err != nil {
		return nil, err
	}

	peers := make([]discovery.Peer, 0, len(members))
	for id, addr := range members {
		peers = append(peers, discovery.Peer{NodeID: id, Address: addr})
	}

	return discovery.NewStaticDiscovery(discovery.StaticConfig{
		Peers:        peers,
		SharedSecret: secretBytes(opts.MulticastSecret),
	}), nil
}

// buildMulticastDiscovery creates and starts a MulticastDiscovery.
func buildMulticastDiscovery(opts Options) (discovery.Method, error) {
	if opts.MulticastSecret == "" {
		return nil, &MissingFlagError{Flag: "multicast-secret"}
	}

	cfg := discovery.MulticastConfig{
		NodeID:         opts.NodeID,
		Address:        opts.RaftAddress,
		DeploymentID:   opts.DeploymentID,
		SharedSecret:   []byte(opts.MulticastSecret),
		MulticastGroup: opts.MulticastGroup,
		MinPeers:       minPeers(opts) - 1, // other peers, excluding self
	}

	md, err := discovery.NewMulticastDiscovery(cfg)
	if err != nil {
		return nil, err
	}
	md.Start()

	return md, nil
}

// buildDNSDiscovery creates a DNSDiscovery from the SRV options.
func buildDNSDiscovery(opts Options) (discovery.Method, error) {
	if opts.DNSDomain == "" {
		return nil, &MissingFlagError{Flag: "dns-domain"}
	}

	service := opts.DNSService
	if service == "" {
		service = "_raft"
	}
	proto := opts.DNSProto
	if proto == "" {
		proto = "_udp"
	}

	return discovery.NewDNSDiscovery(discovery.DNSConfig{
		Service: service,
		Proto:   proto,
		Domain:  opts.DNSDomain,
	}), nil
}

// buildTokenDiscovery creates a TokenDiscovery from the token options.
func buildTokenDiscovery(opts Options) (discovery.Method, error) {
	if opts.TokenEndpoint == "" {
		return nil, &MissingFlagError{Flag: "discovery-endpoint"}
	}
	if opts.Token == "" {
		return nil, &MissingFlagError{Flag: "discovery-token"}
	}

	size := opts.TokenClusterSize
	if size < 1 {
		size = minPeers(opts)
	}

	return discovery.NewTokenDiscovery(discovery.TokenConfig{
		Endpoint:          opts.TokenEndpoint,
		Token:             opts.Token,
		NodeID:            opts.NodeID,
		Address:           opts.RaftAddress,
		ClusterSize:       size,
		AllowInsecureHTTP: opts.AllowInsecureTokenHTTP,
	})
}

// ParsePeers parses a slice of "id=address" strings into a member map.
// It returns PeerParseError for any malformed specification.
func ParsePeers(peers []string) (map[uint64]string, error) {
	members := make(map[uint64]string, len(peers))
	for _, p := range peers {
		idx := strings.IndexByte(p, '=')
		if idx < 1 {
			return nil, &PeerParseError{Input: p}
		}

		id, err := strconv.ParseUint(p[:idx], 10, 64)
		if err != nil {
			return nil, &PeerParseError{Input: p}
		}

		addr := p[idx+1:]
		if addr == "" {
			return nil, &PeerParseError{Input: p}
		}

		members[id] = addr
	}
	return members, nil
}

// IsSingleNode reports whether the options describe a single-node cluster
// (only the local node). Non-static discovery methods always assume
// multi-node, since they discover peers at runtime.
func IsSingleNode(opts Options) bool {
	if opts.Method != "static" {
		return false
	}
	if len(opts.Peers) == 0 {
		return true
	}
	if len(opts.Peers) == 1 {
		members, err := ParsePeers(opts.Peers)
		if err != nil {
			return false
		}
		return len(members) == 1
	}
	return false
}

// TransportInputs is what HasTransport decides from.
type TransportInputs struct {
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

// HasTransport reports whether a host runs a Raft transport.
//
// A host that names another member, finds its peers at run time, or joins a
// cluster has one. A host alone in its list has one from its first start when
// it can admit a second member: it holds the certificate the transport
// authenticates with, and it signs joins or advertises an address another
// host can dial. That founder is grown without a restart. Every other host
// alone in its list has none, and neither does one that signs no joins and
// whose addresses name no fixed port, which no member could dial. A host that
// signs joins has asked to be grown, so a port no member could dial does not
// turn its transport off: CheckRaftTransportPort refuses it.
//
// It is the one predicate for quicraft.WithoutTransport and for everything
// that follows from it: the mTLS material, the port check and the
// transport-less Raft timing.
func HasTransport(in TransportInputs) bool {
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
	return host, err == nil && port != "" && port != "0"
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

// minPeers returns the effective minimum cluster size for opts, applying
// the package default when unset.
func minPeers(opts Options) int {
	if opts.MinPeers > 0 {
		return opts.MinPeers
	}
	return defaultMinPeers
}

// secretBytes returns the byte form of a shared secret, or nil when empty,
// so a zero-value secret does not allocate an empty non-nil slice.
func secretBytes(s string) []byte {
	if s == "" {
		return nil
	}
	return []byte(s)
}
