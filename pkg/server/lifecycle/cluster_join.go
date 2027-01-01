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

package lifecycle

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/joinadvertise"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// ClusterJoinConfig is what a node's member-side CSR join is composed from:
// the cluster_join configuration, and the node's own identity.
type ClusterJoinConfig struct {
	// Enabled starts the join listener and the join-token verb
	// (cluster_join.enabled).
	Enabled bool
	// ListenHost and ListenPort are the join listener's bind address.
	ListenHost string
	ListenPort int
	// AdminPort is this node's admin (REST) port, which a joiner is told.
	AdminPort int
	// TrustDomain is the cluster trust domain join identities are minted in.
	TrustDomain string
	// DataDir is the node's data directory (the listener's Noise and P-256 keys).
	DataDir string
	// NodeCertPEM is this node's own certificate, whose node identity is
	// recorded as admitted.
	NodeCertPEM []byte
	// FoundingIdentities are the nodes this node founds the cluster with, by
	// replica number: itself and every node raft.member_identities names. They
	// are the system tenant's, and the join ledger records them so once the
	// cluster feature system-node-record is active. A node that joins a cluster
	// founds none and leaves it empty.
	FoundingIdentities map[uint64]string
	// Logger receives the listener's logs and the BYO-TLS warning.
	Logger *slog.Logger
}

// ClusterJoin is a node's member-side CSR join: the listener, and the store
// and provider the SPKI/Direct HTTPS twin route serves with.
type ClusterJoin struct {
	server      *clusterenroll.JoinServer
	store       kvstore.AtomicKVStore
	node        *Node
	trustDomain string
}

// Running reports whether the join listener was started.
func (j *ClusterJoin) Running() bool { return j != nil && j.server != nil }

// Addr is the join listener's address, empty when it is not running.
func (j *ClusterJoin) Addr() string {
	if !j.Running() {
		return ""
	}
	return j.server.Addr()
}

// PublicKey is the join listener's Noise static public key -- what a joiner
// pins -- or nil when the listener is not running.
func (j *ClusterJoin) PublicKey() []byte {
	if !j.Running() {
		return nil
	}
	return j.server.PublicKey()
}

// P256PublicKey is the join listener's FIPS-approved P-256 static public key --
// what a joiner pins under --bootstrap-join-p256-key -- or nil when the
// listener is not running.
func (j *ClusterJoin) P256PublicKey() []byte {
	if !j.Running() {
		return nil
	}
	return j.server.P256PublicKey()
}

// ServerOptions returns the server option registering the HTTPS join route
// beside the listener -- the same provider, store and trust domain -- or none
// when the listener is not running.
func (j *ClusterJoin) ServerOptions() []server.ServerOption {
	if !j.Running() {
		return nil
	}
	return []server.ServerOption{server.WithClusterJoin(j.node.ClusterCAProv, j.store, j.trustDomain)}
}

// Stop stops the join listener. It is safe on a nil or never-started join.
func (j *ClusterJoin) Stop() {
	if j == nil {
		return
	}
	j.server.Stop()
}

// StartClusterJoin composes member-side CSR join on a node, as qrdbd and a
// clustered sdk/go/node node both do. It binds the join ledger to the admin
// service, with or without a cluster CA key, so member add reads and completes
// the records of the nodes it admits, and records the nodes of
// c.FoundingIdentities, as system nodes once every member knows that mark (see
// recordFounders). With a cluster CA key (n.ClusterCAProv)
// it records the node's own identity as admitted -- on every boot, enabled or
// not, so a later enable finds every member, founders included, refusing a
// token minted for its node ID -- and, when enabled, starts the join listener
// and binds the admin join-token verb to the SAME store the listener
// consumes tokens from. Without a cluster CA key (BYO-TLS) there is nothing
// to sign a joiner's CSR with: an enabled join is not started, with a
// warning. The caller must already know the system shard's leader.
func StartClusterJoin(ctx context.Context, n *Node, c ClusterJoinConfig) (*ClusterJoin, error) {
	logger := c.Logger
	if logger == nil {
		logger = slog.Default()
	}
	j := &ClusterJoin{node: n, trustDomain: c.TrustDomain}
	store := newKVStoreAdapter(n.KV, nil)
	adminSvc, _ := n.Admin.(*service.AdminService)
	if n.KV != nil {
		ledger := clusterenroll.NewMemberLedger(store, c.TrustDomain)
		service.BindMemberLedger(n.Admin, ledger)
		if err := n.recordFounders(ctx, ledger, c.FoundingIdentities, logger); err != nil {
			return nil, err
		}
	}
	if n.ClusterCAProv == nil {
		if c.Enabled {
			logger.Warn("member-side CSR join requested but this node has no cluster CA key (BYO-TLS); " +
				"the join listener was not started. Inject a cakey.Provider or use a cluster-managed CA to enable it.")
		}
		return j, nil
	}
	if err := recordOwnJoinIdentity(ctx, store, c.NodeCertPEM, c.TrustDomain); err != nil {
		return nil, err
	}
	if !c.Enabled {
		return j, nil
	}
	var advertiser clusterenroll.FeatureAdvertiser
	if a := joinadvertise.New(n.Lease, n.MVCC, n.KV); a != nil {
		if members := service.CommittedMembers(n.Admin); members != nil {
			a.WithMembers(members)
		}
		advertiser = a
	}
	srv, err := clusterenroll.StartJoinServer(n.ClusterCAProv, clusterenroll.JoinServerOptions{
		Host:        c.ListenHost,
		Port:        c.ListenPort,
		Store:       store,
		TrustDomain: c.TrustDomain,
		AdminPort:   c.AdminPort,
		Advertiser:  advertiser,
	}, c.DataDir, logger)
	if err != nil {
		return nil, err
	}
	j.server, j.store = srv, store
	// The admin:cluster:join_token verb mints into the store the listener
	// consumes from: one join-token store per node.
	if adminSvc != nil {
		adminSvc.SetClusterJoinTokenStore(store, c.TrustDomain)
	}
	return j, nil
}

// foundersMarkRetry spaces the checks whether the system-node mark may be
// written, and the attempts to write it.
const foundersMarkRetry = 250 * time.Millisecond

// recordFounders records founders in ledger before it returns, and marks them
// as system nodes as soon as every member knows the mark.
//
// A cluster that is just being founded has activated no feature: its members
// learn of each other only once they run. A founder without a transport is its
// only member and writes the mark at once; on any other the mark follows as the node's own work, which ends with the node;
// a node that stops before it marks them at its next start. Nobody waits for
// it: the founders vote from the first entry of the shard on.
func (n *Node) recordFounders(ctx context.Context, ledger *clusterenroll.MemberLedger, founders map[uint64]string, logger *slog.Logger) error {
	members := service.CommittedMembers(n.Admin)
	if members == nil || len(founders) == 0 {
		return nil
	}
	gated, ok := members.(service.FeatureGatedHost)
	markable := func() bool { return !ok || gated.FeatureEnabled(shard.ShardKV, featuregate.SystemNodeRecord) }
	if markable() {
		return recordFoundingNodes(ctx, members, ledger, founders, true, logger)
	}
	if err := recordFoundingNodes(ctx, members, ledger, founders, false, logger); err != nil {
		return err
	}
	n.work.start(func(ctx context.Context) {
		tick := time.NewTicker(foundersMarkRetry)
		defer tick.Stop()
		for warned := false; ; {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			if !markable() {
				continue
			}
			actx, cancel := context.WithTimeout(ctx, server.StartupReadAttemptTimeout)
			err := recordFoundingNodes(actx, members, ledger, founders, true, logger)
			cancel()
			if err == nil {
				return
			}
			if !warned && ctx.Err() == nil {
				warned = true
				logger.WarnContext(ctx, "the founding nodes are not recorded as system nodes yet; still trying",
					slog.Any("error", err))
			}
		}
	})
	return nil
}

// recordFoundingNodes records each of founders in the join ledger, with its
// replica number, its address and its key, and with mark as a node of the
// system tenant. It runs on every boot of a founding node and writes nothing
// once they are recorded.
//
// Only a voter that committed the same key counts. A founding node is one from
// the first entry of the group on, so this gives no node a vote it lacks; a
// node that was removed, or that came back as an observer, is not marked again
// because a configuration still names it. A record that contradicts a founder
// stands, and the call with mark logs it: an administrator decides about it.
func recordFoundingNodes(ctx context.Context, members cluster.MembershipReader, ledger *clusterenroll.MemberLedger, founders map[uint64]string, mark bool, logger *slog.Logger) error {
	m, err := members.SyncGetShardMembership(ctx, shard.ShardKV)
	if err != nil {
		return &JoinIdentityRecordError{Err: &cluster.MembershipReadError{ShardID: shard.ShardKV, Err: err}}
	}
	committed := cluster.MembersOf(m)
	for _, replicaID := range slices.Sorted(maps.Keys(founders)) {
		identity := founders[replicaID]
		addr, voter := committed.Nodes[replicaID]
		if !voter || identity == "" || committed.Identities[replicaID] != identity {
			continue
		}
		recorded := false
		err := ledger.RecordAdded(ctx, replicaID, addr, identity, committed)
		if err == nil && mark {
			_, recorded, err = ledger.SetSystemNode(ctx, replicaID, true, committed)
		}
		var conflict *cluster.MemberIdentityConflictError
		var mismatch *cluster.MemberAddressMismatchError
		switch {
		case errors.As(err, &conflict), errors.As(err, &mismatch):
		case err != nil:
			return &JoinIdentityRecordError{Err: err}
		}
		if recorded || !mark {
			continue
		}
		logger.WarnContext(ctx, "a founding node is not recorded as a system node; "+
			"record it with `qrdb admin member system-node`",
			slog.Uint64("replica", replicaID), slog.String("address", addr), slog.Any("error", err))
	}
	return nil
}

// JoinIdentityRecordError reports that this node's own join identity, or a
// node it founds the cluster with, could not be recorded as admitted.
type JoinIdentityRecordError struct {
	Err error
}

// Error returns a human-readable description.
func (e *JoinIdentityRecordError) Error() string {
	return "lifecycle: recording a join identity failed: " + e.Err.Error()
}

// Unwrap returns the cause.
func (e *JoinIdentityRecordError) Unwrap() error { return e.Err }

// recordOwnJoinIdentity marks this node's own SPIFFE node identity admitted
// in the replicated join-identity ledger (clusterenroll's
// __sys:cluster_join_identities/ records), the same ledger MintJoinToken
// consults to refuse minting for an identity already in the cluster. It is
// what makes "existing member" mean "the cluster CA has issued this node
// identity" for every founder and first-boot node, not only for nodes that
// arrived through the token path (which already records on successful
// issuance; see clusterenroll.HandleJoinRequest).
//
// Called on every boot that reaches a durable ClusterCAProv -- idempotent
// (PutIfAbsent, like every other call site of
// clusterenroll.MarkJoinIdentityAdmitted), so a restart after the first
// successful call is a cheap no-op, not a second write.
//
// certPEM is this node's own leaf, whose URI SAN is read back rather than
// recomputed from configuration: the committed identity is whatever was
// baked into the certificate at generation (Resolve's single-node/first-
// node paths, or Join's token path), which must not silently drift from a
// later change to --raft-address or --cluster-trust-domain. The leaf's own
// NotAfter and serial are read back the same way and threaded into
// MarkJoinIdentityAdmitted, so this node's own identity can later be
// detected as LAPSED (and renewed) exactly like one admitted through the
// token path.
//
// A leaf with no node SPIFFE URI SAN at all -- an operator-supplied
// certificate from explicit TLS files (--tls-ca/--tls-cert/--tls-key),
// signed outside this package's control -- has no identity to record here.
// The member add that admits such a node records it instead, under the Raft
// address it is added at (clusterenroll.MemberLedger), and recordFoundingNodes
// records a founder that holds one.
func recordOwnJoinIdentity(ctx context.Context, store kvstore.AtomicKVStore, certPEM []byte, trustDomain string) error {
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return nil
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil
	}
	identity, err := spiffe.NodeFromCert(cert, trustDomain)
	if err != nil {
		// No node SPIFFE URI SAN (or one for a foreign trust domain): the
		// BYO-TLS case above. Not an error -- this node's
		// certificate was never going to carry a cluster-join identity.
		return nil
	}
	if err := clusterenroll.MarkJoinIdentityAdmitted(ctx, store, identity.String(), cert.NotAfter, cert.SerialNumber.String()); err != nil {
		return &JoinIdentityRecordError{Err: err}
	}
	return nil
}
