// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
