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

//go:build etcdconformance && clusterproof

// Package etcddial lets the cluster proof's workload drive a database through
// its etcd listener: a workload.Dialer whose connections are upstream etcd
// clients, one per node.
package etcddial

import (
	"context"
	"errors"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/test/clusterproof/workload"
)

// errOptions refuses an SDK option before anything is sent: an etcd request
// carries none of them, and dropping one silently would record an operation
// the workload did not ask for.
var errOptions = errors.New("etcddial: the etcd client carries no SDK option")

// New returns a Dialer over client, which makes an upstream etcd client of
// one node's etcd endpoint. It is given the node's address as the workload
// knows it, which need not be that endpoint. A dial succeeds once the client's
// endpoint answers etcd's Status, so a node that is down costs a failed dial
// and not a recorded operation.
func New(client func(node string) (*clientv3.Client, error)) workload.Dialer {
	return func(ctx context.Context, node string) (workload.Conn, error) {
		cli, err := client(node)
		if err != nil {
			return nil, &workload.DialError{Endpoint: node, Err: err}
		}
		// Status dials the address it is given, not the client's endpoint.
		for _, endpoint := range cli.Endpoints() {
			if _, err := cli.Status(ctx, endpoint); err != nil {
				_ = cli.Close()
				return nil, &workload.DialError{Endpoint: node, Err: mapError(err)}
			}
		}
		return conn{cli}, nil
	}
}

// conn is one client's connection to one node.
type conn struct{ cli *clientv3.Client }

func (c conn) Close() error { return c.cli.Close() }

func (c conn) Put(ctx context.Context, key string, value []byte, opts ...transport.WriteOption) error {
	if len(opts) > 0 {
		return errOptions
	}
	_, err := c.cli.Put(ctx, key, string(value))
	return mapError(err)
}

// Get is a linearizable range of the one key, etcd's default.
func (c conn) Get(ctx context.Context, key string, opts ...transport.ReadOption) ([]byte, error) {
	if len(opts) > 0 {
		return nil, errOptions
	}
	resp, err := c.cli.Get(ctx, key)
	if err != nil {
		return nil, mapError(err)
	}
	if len(resp.Kvs) == 0 {
		return nil, &transport.KeyNotFoundError{Key: key}
	}
	return resp.Kvs[0].Value, nil
}

func (c conn) Delete(ctx context.Context, key string, opts ...transport.WriteOption) error {
	if len(opts) > 0 {
		return errOptions
	}
	_, err := c.cli.Delete(ctx, key)
	return mapError(err)
}

// CompareAndSwap is a transaction on the key's value. etcd holds a value
// comparison on an absent key false, so a swap never creates the key.
func (c conn) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	resp, err := c.cli.Txn(ctx).
		If(clientv3.Compare(clientv3.Value(key), "=", string(expected))).
		Then(clientv3.OpPut(key, string(next))).
		Commit()
	if err != nil {
		return false, mapError(err)
	}
	return resp.Succeeded, nil
}

// answer is an error the upstream client recognised as one of etcd's own. The
// client keeps such an error's code but drops its gRPC status, which is what
// the workload's classifier reads.
type answer struct {
	rpctypes.EtcdError
	st *status.Status
}

func (a *answer) GRPCStatus() *status.Status { return a.st }

func (a *answer) Unwrap() error { return a.EtcdError }

// mapError gives an etcd error its gRPC status back, so a definite refusal is
// told from a lost answer. Every other error passes unchanged: a timeout or a
// broken connection stays one, and the classifier records the write it ended
// as indeterminate.
func mapError(err error) error {
	e, ok := errors.AsType[rpctypes.EtcdError](err)
	if !ok {
		return err
	}
	return &answer{EtcdError: e, st: status.New(e.Code(), e.Error())}
}
