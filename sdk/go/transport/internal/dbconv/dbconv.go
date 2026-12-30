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

// Package dbconv converts between the protobuf database messages and the
// transport-neutral types: the DatabaseInfo a response carries, and the Raft
// configuration a request sends. The gRPC and Unix transports exchange the
// same messages, so each conversion lives here once. It is internal: only the
// transport implementations may import it.
package dbconv

import (
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/compactionconv"
)

// Info converts a protobuf DatabaseInfoResponse. Like the message, the
// result holds no secret: each discovery secret is reported only as set.
func Info(resp *pb.DatabaseInfoResponse) *transport.DatabaseInfo {
	info := &transport.DatabaseInfo{
		TenantID:     resp.GetTenantId(),
		Name:         resp.GetName(),
		Backend:      resp.GetBackend(),
		Status:       resp.GetStatus(),
		DataDir:      resp.GetDataDir(),
		ShardID:      resp.GetShardId(),
		Mode:         resp.GetMode(),
		StorageCodec: resp.GetStorageCodec(),
		Replicas:     int(resp.GetReplicas()),
		DedicatedWAL: resp.GetDedicatedWal(),
		Raft:         raftInfo(resp.GetRaft()),
	}
	if p := resp.GetProtocol(); p != nil {
		info.Protocol = transport.ProtocolConfig{MySQL: p.GetMysql(), PostgreSQL: p.GetPostgresql()}
		if e := p.GetEtcd(); e != nil {
			info.Protocol.Etcd = &transport.EtcdProtocolConfig{
				Enabled:             e.GetEnabled(),
				ListenAddr:          e.GetListenAddr(),
				AdvertiseClientURLs: e.GetAdvertiseClientUrls(),
			}
		}
	}
	if b := resp.GetBarrier(); b != nil {
		info.Barrier = &transport.DatabaseBarrierInfo{
			Enabled:        b.GetEnabled(),
			Mode:           b.GetMode(),
			SharesRequired: int(b.GetSharesRequired()),
			SharesTotal:    int(b.GetSharesTotal()),
		}
	}
	if c := resp.GetConnection(); c != nil {
		info.Connection = &transport.DatabaseConnectionConfig{
			Transport: c.GetTransport(),
			Address:   c.GetRemoteAddress(),
			CAFile:    c.GetCaFile(),
			CertFile:  c.GetCertFile(),
			KeyFile:   c.GetKeyFile(),
		}
	}
	if q := resp.GetSql(); q != nil {
		info.SQL = &transport.DatabaseSQLConfig{Concurrency: q.GetConcurrency()}
	}
	info.Compaction = compactionconv.FromProto(resp.GetCompaction())
	info.CompactionUnavailable = resp.GetCompactionUnavailable()
	return info
}

// Infos converts a protobuf database list. It is never nil.
func Infos(resp []*pb.DatabaseInfoResponse) []transport.DatabaseInfo {
	out := make([]transport.DatabaseInfo, 0, len(resp))
	for _, r := range resp {
		out = append(out, *Info(r))
	}
	return out
}

func raftInfo(r *pb.DatabaseRaftInfo) *transport.DatabaseRaftInfo {
	if r == nil {
		return nil
	}
	out := &transport.DatabaseRaftInfo{
		ClusterMode:    r.GetClusterMode(),
		StateStorage:   r.GetStateStorage(),
		ReplicaID:      r.GetReplicaId(),
		RaftAddress:    r.GetRaftAddress(),
		Peers:          r.GetPeers(),
		LocalNodeCount: int(r.GetLocalNodeCount()),
		Discovery:      r.GetDiscovery(),
	}
	if s := r.GetStatic(); s != nil {
		out.Static = &transport.StaticDiscoveryInfo{Peers: s.GetPeers(), SharedSecretSet: s.GetSharedSecretSet()}
	}
	if m := r.GetMulticast(); m != nil {
		out.Multicast = &transport.MulticastDiscoveryInfo{
			SharedSecretSet:  m.GetSharedSecretSet(),
			MulticastGroup:   m.GetMulticastGroup(),
			Interface:        m.GetIface(),
			MinPeers:         int(m.GetMinPeers()),
			AnnounceInterval: m.GetAnnounceInterval(),
			DiscoverTimeout:  m.GetDiscoverTimeout(),
		}
	}
	if d := r.GetDns(); d != nil {
		out.DNS = &transport.DNSDiscoveryInfo{
			Service:       d.GetService(),
			Proto:         d.GetProto(),
			Domain:        d.GetDomain(),
			LookupTimeout: d.GetLookupTimeout(),
		}
	}
	if tk := r.GetToken(); tk != nil {
		out.Token = &transport.TokenDiscoveryInfo{
			Endpoint:    tk.GetEndpoint(),
			TokenSet:    tk.GetTokenSet(),
			ClusterSize: int(tk.GetClusterSize()),
			Timeout:     tk.GetTimeout(),
		}
	}
	return out
}

// RaftConfig converts a Raft request configuration to its protobuf message,
// every field and discovery block included; nil stays nil. A discovery block
// carries its secret only when the caller set one: an empty secret asks the
// server to keep the stored one.
func RaftConfig(r *transport.DatabaseRaftConfig) *pb.DatabaseRaftConfig {
	if r == nil {
		return nil
	}
	out := &pb.DatabaseRaftConfig{
		ClusterMode:    r.ClusterMode,
		StateStorage:   r.StateStorage,
		ReplicaId:      r.ReplicaID,
		RaftAddress:    r.RaftAddress,
		Peers:          r.Peers,
		LocalNodeCount: int32(r.LocalNodeCount),
		Discovery:      r.Discovery,
	}
	if s := r.Static; s != nil {
		out.Static = &pb.DatabaseStaticDiscovery{Peers: s.Peers, SharedSecret: s.SharedSecret}
	}
	if mc := r.Multicast; mc != nil {
		out.Multicast = &pb.DatabaseMulticastDiscovery{
			SharedSecret:     mc.SharedSecret,
			MulticastGroup:   mc.MulticastGroup,
			Iface:            mc.Interface,
			MinPeers:         int32(mc.MinPeers),
			AnnounceInterval: mc.AnnounceInterval,
			DiscoverTimeout:  mc.DiscoverTimeout,
		}
	}
	if d := r.DNS; d != nil {
		out.Dns = &pb.DatabaseDNSDiscovery{
			Service:       d.Service,
			Proto:         d.Proto,
			Domain:        d.Domain,
			LookupTimeout: d.LookupTimeout,
		}
	}
	if tk := r.Token; tk != nil {
		out.Token = &pb.DatabaseTokenDiscovery{
			Endpoint:    tk.Endpoint,
			Token:       tk.Token,
			ClusterSize: int32(tk.ClusterSize),
			Timeout:     tk.Timeout,
		}
	}
	return out
}
