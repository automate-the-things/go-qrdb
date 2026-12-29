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

//go:build qrdb_etcd

package replica_test

import (
	"context"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/replica"
)

// startRemoteReplica is the cross-cluster call docs/async-replica/README.md
// shows: an EtcdSource, by pointer, over an etcd client the caller dialled
// and owns. It is compiled with the qrdb_etcd tests, so the guide's call keeps
// matching the API.
func startRemoteReplica(ctx context.Context, cli *clientv3.Client, replicaStore kvstore.KVStore) (*replica.Shipper, error) {
	return replica.NewShipper(ctx, replica.Config{
		Source:       &replica.EtcdSource{Client: cli, Prefix: "/db/"},
		Store:        replicaStore,
		SourcePrefix: "/db/",
		TargetPrefix: "/db/",
		MaxLag:       5 * time.Second,
	})
}

// ExampleEtcdSource ships a database from another cluster as the guide shows.
func ExampleEtcdSource() {
	_ = startRemoteReplica
}
