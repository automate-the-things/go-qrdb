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

package etcddial

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/test/clusterproof/history"
	"github.com/jeremyhahn/go-qrdb/test/clusterproof/workload"
)

// kvServer is an in-process etcd KV and Maintenance API over a map. It
// answers only the request shapes the dialer may send; any other is a test
// failure the operation reports. With fail set it answers that instead, and
// with hang set it applies nothing and never answers.
type kvServer struct {
	pb.UnimplementedKVServer
	pb.UnimplementedMaintenanceServer

	mu     sync.Mutex
	data   map[string]string
	fail   error
	hang   bool
	writes int
}

func (s *kvServer) answer(ctx context.Context) error {
	s.mu.Lock()
	fail, hang := s.fail, s.hang
	s.mu.Unlock()
	if hang {
		<-ctx.Done()
		return ctx.Err()
	}
	return fail
}

func (s *kvServer) Status(ctx context.Context, _ *pb.StatusRequest) (*pb.StatusResponse, error) {
	return &pb.StatusResponse{Header: &pb.ResponseHeader{}}, s.answer(ctx)
}

func (s *kvServer) Put(ctx context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	if err := s.answer(ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes++
	s.data[string(r.Key)] = string(r.Value)
	return &pb.PutResponse{Header: &pb.ResponseHeader{}}, nil
}

func (s *kvServer) Range(ctx context.Context, r *pb.RangeRequest) (*pb.RangeResponse, error) {
	if err := s.answer(ctx); err != nil {
		return nil, err
	}
	if r.Serializable || len(r.RangeEnd) > 0 || r.Revision != 0 {
		return nil, status.Error(codes.FailedPrecondition, "not a linearizable read of one key")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	resp := &pb.RangeResponse{Header: &pb.ResponseHeader{}}
	if v, ok := s.data[string(r.Key)]; ok {
		resp.Kvs, resp.Count = []*mvccpb.KeyValue{{Key: r.Key, Value: []byte(v)}}, 1
	}
	return resp, nil
}

func (s *kvServer) DeleteRange(ctx context.Context, r *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	if err := s.answer(ctx); err != nil {
		return nil, err
	}
	if len(r.RangeEnd) > 0 {
		return nil, status.Error(codes.FailedPrecondition, "not a delete of one key")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes++
	delete(s.data, string(r.Key))
	return &pb.DeleteRangeResponse{Header: &pb.ResponseHeader{}}, nil
}

func (s *kvServer) Txn(ctx context.Context, r *pb.TxnRequest) (*pb.TxnResponse, error) {
	if err := s.answer(ctx); err != nil {
		return nil, err
	}
	if len(r.Compare) != 1 || r.Compare[0].Target != pb.Compare_VALUE || r.Compare[0].Result != pb.Compare_EQUAL ||
		len(r.Success) != 1 || r.Success[0].GetRequestPut() == nil || len(r.Failure) != 0 {
		return nil, status.Error(codes.FailedPrecondition, "not a swap on the key's value")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	put := r.Success[0].GetRequestPut()
	v, ok := s.data[string(r.Compare[0].Key)]
	if !ok || v != string(r.Compare[0].GetValue()) {
		return &pb.TxnResponse{Header: &pb.ResponseHeader{}}, nil
	}
	s.writes++
	s.data[string(put.Key)] = string(put.Value)
	return &pb.TxnResponse{Header: &pb.ResponseHeader{}, Succeeded: true,
		Responses: []*pb.ResponseOp{{Response: &pb.ResponseOp_ResponsePut{ResponsePut: &pb.PutResponse{}}}}}, nil
}

// serve starts s on loopback and returns its address and a stop that breaks
// every connection to it.
func serve(t *testing.T, s *kvServer) (string, func()) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	pb.RegisterKVServer(g, s)
	pb.RegisterMaintenanceServer(g, s)
	go func() { _ = g.Serve(l) }()
	t.Cleanup(g.Stop)
	return l.Addr().String(), g.Stop
}

func plaintext(endpoint string) (*clientv3.Client, error) {
	return clientv3.New(clientv3.Config{Endpoints: []string{endpoint},
		DialOptions: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}})
}

func dial(t *testing.T, addr string) workload.Conn {
	t.Helper()
	c, err := New(plaintext)(t.Context(), addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestDial_MapsOperations pins what each workload operation does to the
// store, and what each way it can fail means for the history: a definite
// refusal is fail, and a write whose answer was lost is indeterminate.
func TestDial_MapsOperations(t *testing.T) {
	t.Run("operations", func(t *testing.T) {
		s := &kvServer{data: map[string]string{}}
		addr, _ := serve(t, s)
		c, ctx := dial(t, addr), t.Context()
		get := func(want string) {
			t.Helper()
			if v, err := c.Get(ctx, "k"); err != nil || string(v) != want {
				t.Fatalf("Get = %q, %v, want %q", v, err, want)
			}
		}
		swap := func(key, expected, next string, want bool) {
			t.Helper()
			if ok, err := c.CompareAndSwap(ctx, key, []byte(expected), []byte(next)); err != nil || ok != want {
				t.Fatalf("CompareAndSwap(%s, %s, %s) = %v, %v, want %v", key, expected, next, ok, err, want)
			}
		}
		if err := c.Put(ctx, "k", []byte("a")); err != nil {
			t.Fatal(err)
		}
		get("a")
		swap("k", "other", "b", false)
		get("a")
		swap("k", "a", "b", true)
		get("b")
		swap("absent", "a", "b", false)
		if err := c.Delete(ctx, "k"); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"k", "absent"} {
			_, err := c.Get(ctx, key)
			if nf, ok := errors.AsType[*transport.KeyNotFoundError](err); !ok || nf.Key != key {
				t.Fatalf("Get(%s) = %v, want KeyNotFoundError: a missed delete, or a swap that created", key, err)
			}
			if got := workload.DefaultClassifier(history.KindGet, err); got != history.OutcomeOK {
				t.Fatalf("an absent key reads as %v, want ok", got)
			}
		}
	})

	// Each operation as the workload issues it, by kind.
	ops := map[history.Kind]func(context.Context, workload.Conn) error{
		history.KindPut: func(ctx context.Context, c workload.Conn) error { return c.Put(ctx, "k", []byte("v")) },
		history.KindGet: func(ctx context.Context, c workload.Conn) error { _, err := c.Get(ctx, "k"); return err },
		history.KindDelete: func(ctx context.Context, c workload.Conn) error {
			return c.Delete(ctx, "k")
		},
		history.KindCAS: func(ctx context.Context, c workload.Conn) error {
			_, err := c.CompareAndSwap(ctx, "k", []byte("a"), []byte("b"))
			return err
		},
	}
	for name, tc := range map[string]struct {
		fail  error
		hang  bool
		stop  bool
		write history.Outcome
	}{
		"etcd's refusal":         {fail: rpctypes.ErrGRPCPermissionDenied, write: history.OutcomeFail},
		"etcd's quota refusal":   {fail: rpctypes.ErrGRPCNoSpace, write: history.OutcomeFail},
		"a plain gRPC refusal":   {fail: status.Error(codes.InvalidArgument, "refused"), write: history.OutcomeFail},
		"no leader":              {fail: rpctypes.ErrGRPCNoLeader, write: history.OutcomeIndeterminate},
		"etcd's own timeout":     {fail: rpctypes.ErrGRPCTimeout, write: history.OutcomeIndeterminate},
		"an internal error":      {fail: status.Error(codes.Internal, "apply"), write: history.OutcomeIndeterminate},
		"no answer in time":      {hang: true, write: history.OutcomeIndeterminate},
		"the connection is lost": {stop: true, write: history.OutcomeIndeterminate},
	} {
		t.Run(name, func(t *testing.T) {
			s := &kvServer{data: map[string]string{}}
			addr, stop := serve(t, s)
			c := dial(t, addr)
			s.mu.Lock()
			s.fail, s.hang = tc.fail, tc.hang
			s.mu.Unlock()
			if tc.stop {
				stop()
			}
			for kind, op := range ops {
				ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
				err := op(ctx, c)
				cancel()
				want := tc.write
				if kind == history.KindGet {
					want = history.OutcomeFail // a read has no effect to be unsure of
				}
				if err == nil {
					t.Errorf("%v succeeded", kind)
				} else if got := workload.DefaultClassifier(kind, err); got != want {
					t.Errorf("%v: %v is recorded %v, want %v", kind, err, got, want)
				}
				// The client repeats a read on Unavailable until its deadline, and
				// sends a write once, so only the write carries that answer.
				repeated := kind == history.KindGet && status.Code(tc.fail) == codes.Unavailable
				if repeated && !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("%v: %v, want the read repeated to its deadline", kind, err)
				}
				if tc.fail != nil && !repeated && status.Code(err) != status.Code(tc.fail) {
					t.Errorf("%v: code %v, want the server's %v", kind, status.Code(err), status.Code(tc.fail))
				}
			}
		})
	}
}

// TestDial_RefusesOptions pins that an SDK option is refused, not dropped,
// and that nothing was written.
func TestDial_RefusesOptions(t *testing.T) {
	s := &kvServer{data: map[string]string{}}
	addr, _ := serve(t, s)
	c, ctx := dial(t, addr), t.Context()
	_, getErr := c.Get(ctx, "k", nil)
	for name, err := range map[string]error{
		"Put": c.Put(ctx, "k", nil, nil), "Get": getErr, "Delete": c.Delete(ctx, "k", nil),
	} {
		if !errors.Is(err, errOptions) {
			t.Errorf("%s with an option = %v, want it refused", name, err)
		}
	}
	if s.writes != 0 {
		t.Errorf("%d writes reached the server", s.writes)
	}
}

// TestDial_FailsOnANodeThatDoesNotServe pins that the dial itself reports a
// node that is down or refuses Status.
func TestDial_FailsOnANodeThatDoesNotServe(t *testing.T) {
	addr, _ := serve(t, &kvServer{fail: rpctypes.ErrGRPCPermissionDenied})
	broken := errors.New("no certificate")
	for name, client := range map[string]func(string) (*clientv3.Client, error){
		"Status refused": plaintext,
		"no client":      func(string) (*clientv3.Client, error) { return nil, broken },
	} {
		_, err := New(client)(t.Context(), addr)
		de, ok := errors.AsType[*workload.DialError](err)
		if !ok || de.Endpoint != addr {
			t.Fatalf("%s: err = %v, want a DialError naming %s", name, err, addr)
		}
		if want := map[string]error{"Status refused": rpctypes.ErrPermissionDenied, "no client": broken}[name]; !errors.Is(err, want) {
			t.Errorf("%s: err = %v, want it to wrap %v", name, err, want)
		}
	}
}

// TestDial_NodeAddressIsNotTheEndpoint pins that only the client's endpoint is
// dialed: a node's address may be that of another listener, or of none.
func TestDial_NodeAddressIsNotTheEndpoint(t *testing.T) {
	endpoint, _ := serve(t, &kvServer{data: map[string]string{}})
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	node := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, err := New(func(got string) (*clientv3.Client, error) {
		if got != node {
			t.Errorf("a client was asked for %s, want the node's address %s", got, node)
		}
		return plaintext(endpoint)
	})(ctx, node)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if v, err := c.Get(ctx, "k"); err != nil || string(v) != "v" {
		t.Fatalf("Get = %q, %v, want %q", v, err, "v")
	}
}
