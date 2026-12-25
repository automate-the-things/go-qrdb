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

//go:build etcdconformance && etcdconformance_cluster

package cluster

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"
)

// TestCluster_EveryNodeServesEtcd is leg `cluster`: against the cluster make
// etcd-conformance-up started, each node's listener answers Status with the
// admin certificate, and a put through each node is read back through every
// node, so the three listeners serve one database.
func TestCluster_EveryNodeServesEtcd(t *testing.T) {
	c, err := FromEnv(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Endpoints) < 3 {
		t.Fatalf("%d endpoints, want the three nodes'", len(c.Endpoints))
	}
	var run [8]byte
	if _, err := rand.Read(run[:]); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for i, e := range c.Endpoints {
		cli, err := c.Client(e)
		if err != nil {
			t.Fatalf("node %d (%s): %v", i+1, e, err)
		}
		defer cli.Close()
		if _, err := cli.Status(ctx, e); err != nil {
			t.Fatalf("node %d (%s): Status: %v", i+1, e, err)
		}
		key := "/etcdconformance/cluster/" + hex.EncodeToString(run[:]) + "/" + e
		value := "written through node " + e
		if _, err := cli.Put(ctx, key, value); err != nil {
			t.Fatalf("node %d (%s): Put: %v", i+1, e, err)
		}
		for j, other := range c.Endpoints {
			rc, err := c.Client(other)
			if err != nil {
				t.Fatalf("node %d (%s): %v", j+1, other, err)
			}
			got, err := rc.Get(ctx, key)
			_ = rc.Close()
			switch {
			case err != nil:
				t.Errorf("node %d (%s): Get of node %d's put: %v", j+1, other, i+1, err)
			case len(got.Kvs) != 1 || string(got.Kvs[0].Value) != value:
				t.Errorf("node %d (%s): Get of node %d's put = %v, want %q", j+1, other, i+1, got.Kvs, value)
			}
		}
	}
}
