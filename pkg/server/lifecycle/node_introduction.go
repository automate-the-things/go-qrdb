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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"maps"
	"slices"

	"github.com/jeremyhahn/go-qrdb/internal/nodeintro"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/joinadvertise"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// NodeServiceConfig is what a cluster node's side of the node-to-node service
// is composed from: the question whether it is in a cluster, and the
// introduction of a node that waits to be added.
type NodeServiceConfig struct {
	// Services are the node's services: the admin service whose committed
	// memberships the service reads, and the stores of the join ledger and
	// the advertisements.
	Services *Node
	// ReplicaID is this node's replica number in the system shard.
	ReplicaID uint64
	// TrustDomain is the cluster trust domain a node certificate names.
	TrustDomain string
	// CACertPool is the cluster CA pool a caller's certificate verifies to.
	// Without one the node has no cluster identity to check and serves
	// nothing.
	CACertPool *x509.CertPool
	// Revocation is the authentication middleware's revocation checker. Nil,
	// on a node without that middleware, reads the services' certificate
	// store on every request; a node with neither serves nothing.
	Revocation auth.RevocationChecker
	// Audit records every refused introduction under AuditPolicy.
	Audit       audit.AuditLogger
	AuditPolicy audit.FailurePolicy
	// Logger receives the service's logs; nil is slog.Default.
	Logger *slog.Logger
}

// NodeServiceOptions composes the service on a cluster node, as qrdbd and a
// clustered sdk/go/node node both do, with or without a cluster CA key and
// whether or not the node signs joiners' requests. It returns no option on a
// node without a cluster CA pool, a Raft membership, a system store or a
// source of certificate revocations.
func NodeServiceOptions(c NodeServiceConfig) []server.ServerOption {
	n := c.Services
	if n == nil || n.KV == nil || c.CACertPool == nil {
		return nil
	}
	members := service.CommittedMembers(n.Admin)
	if members == nil {
		return nil
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Revocation == nil {
		if n.CertProv == nil {
			c.Logger.Warn("the node-to-node service is off: this node has no source of certificate revocations")
			return nil
		}
		c.Revocation = cert.NewRevocationCache(n.CertProv, 0)
	}
	advertiser := joinadvertise.New(n.Lease, n.MVCC, n.KV, n.Transaction).WithMembers(members)
	svc, err := nodeintro.NewService(nodeintro.Config{
		ReplicaID:   c.ReplicaID,
		TrustDomain: c.TrustDomain,
		CACertPool:  c.CACertPool,
		Revocation:  c.Revocation,
		Members:     advertiser,
		Ledger:      clusterenroll.NewMemberLedger(newKVStoreAdapter(n.KV, nil), c.TrustDomain),
		Advertiser:  unsealedAdvertiser{Advertiser: advertiser, barrier: n.Barrier},
		Audit:       c.Audit,
		AuditPolicy: c.AuditPolicy,
		Logger:      c.Logger,
	})
	if err != nil {
		c.Logger.Warn("the node-to-node service is off", slog.String("error", err.Error()))
		return nil
	}
	return []server.ServerOption{server.WithClusterNodeService(svc.FormationHandler(), svc.IntroductionHandler())}
}

// errIntroductionSealed refuses an advertisement on a node whose barrier is
// sealed.
var errIntroductionSealed = errors.New("lifecycle: the barrier is sealed")

// unsealedAdvertiser publishes a waiting node's advertisement only while the
// node's barrier is open. The service answers in the sealed window too, and
// sealing does not stop a write to the system store by itself.
type unsealedAdvertiser struct {
	nodeintro.Advertiser
	// barrier is nil on a node without one, which is never sealed.
	barrier service.BarrierServicer
}

// AdvertiseJoiner implements nodeintro.Advertiser.
func (a unsealedAdvertiser) AdvertiseJoiner(ctx context.Context, replicaID uint64, raftAddress string, features []string, releaseVersion string) error {
	if a.barrier != nil {
		status, err := a.barrier.BarrierStatus(ctx)
		if err != nil {
			return err
		}
		if status.Sealed {
			return errIntroductionSealed
		}
	}
	return a.Advertiser.AdvertiseJoiner(ctx, replicaID, raftAddress, features, releaseVersion)
}

// WaitingNodeConfig is what a node that starts to be added to a running
// cluster introduces itself with.
type WaitingNodeConfig struct {
	// ReplicaID and RaftAddr are what the node is to be added under.
	ReplicaID uint64
	RaftAddr  string
	// Peers are the Raft addresses of the nodes it knows, by replica number.
	Peers map[uint64]string
	// PeerAdmin resolves the admin URL a peer serves the service on.
	PeerAdmin PeerAdminRegistry
	// Identity is the node's mTLS identity, whose key the cluster admitted.
	Identity *tls.Certificate
	// CACertPool is the cluster CA pool a member's certificate verifies to.
	CACertPool *x509.CertPool
	// Host tells when the node has been added: a replica that no membership
	// names hears of no leader.
	Host interface {
		LeaderID(shardID uint64) (uint64, bool, error)
	}
	// Logger receives what the node waits for; nil is slog.Default.
	Logger *slog.Logger
}

// IntroduceWaitingNode introduces the node to the members it knows for as long
// as it waits to be added, so that its advertisement is live whenever an
// operator adds it. It returns at once; stop ends the introductions and
// returns when none is under way, and is called before the node advertises
// itself. A node without an identity or a CA pool has nothing to introduce
// itself by, and does nothing.
func IntroduceWaitingNode(ctx context.Context, c WaitingNodeConfig) (stop func()) {
	if c.Identity == nil || c.CACertPool == nil || c.PeerAdmin == nil || c.Host == nil {
		return func() {}
	}
	var members []string
	for _, id := range slices.Sorted(maps.Keys(c.Peers)) {
		addr := c.Peers[id]
		if id == c.ReplicaID || addr == c.RaftAddr {
			continue
		}
		if url := c.PeerAdmin.ResolveAdminURL(addr); url != "" {
			members = append(members, url)
		}
	}
	w := &nodeintro.Waiter{
		Client: nodeintro.NewClient(*c.Identity, c.CACertPool),
		Self: nodeintro.Introduction{
			ReplicaID:      c.ReplicaID,
			Address:        c.RaftAddr,
			Features:       featuregate.SupportedNames(),
			ReleaseVersion: release.Version(),
		},
		Members: members,
		Added: func() bool {
			_, known, err := c.Host.LeaderID(shard.ShardKV)
			return err == nil && known
		},
		Logger: c.Logger,
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Run(ctx)
	}()
	return func() {
		cancel()
		<-done
	}
}
