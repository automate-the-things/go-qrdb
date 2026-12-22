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

package sqlitevfs

import (
	"context"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ReadAheadBytes exports readAheadBytes, the size of one read-ahead batch,
// to the package's external tests.
const ReadAheadBytes = readAheadBytes

// BackendCalls is what a counting service backend has been asked since the
// last count was taken: Range and GetAtRevision calls.
type BackendCalls struct {
	Ranges, Gets int
}

// NewCountingServiceBackend returns a ServiceBackend over an in-memory MVCC
// store, as a server's services would be, and a take function that returns
// the calls the backend made since the last take and starts a new count.
func NewCountingServiceBackend(t *testing.T) (*ServiceBackend, func() BackendCalls) {
	t.Helper()
	c := &countingService{d: &serviceDouble{b: newTestBackend(t)}}
	sb, err := NewServiceBackend(c, c)
	if err != nil {
		t.Fatalf("NewServiceBackend: %v", err)
	}
	return sb, c.take
}

// countingService is the serviceDouble behind one mutex, so its call counts
// stay coherent whichever goroutine SQLite reads on.
type countingService struct {
	mu sync.Mutex
	d  *serviceDouble
}

func (c *countingService) take() BackendCalls {
	c.mu.Lock()
	defer c.mu.Unlock()
	calls := BackendCalls{Ranges: c.d.calls["Range"], Gets: c.d.calls["GetAtRevision"]}
	c.d.calls = nil
	return calls
}

func (c *countingService) GetAtRevision(ctx context.Context, key string, revision int64) (*service.KeyValue, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.d.GetAtRevision(ctx, key, revision)
}

func (c *countingService) Range(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.d.Range(ctx, start, end, opts...)
}

func (c *countingService) CurrentRevision(ctx context.Context) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.d.CurrentRevision(ctx)
}

func (c *countingService) MovePrefix(ctx context.Context, req *service.MovePrefixRequest) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.d.MovePrefix(ctx, req)
}

func (c *countingService) Execute(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.d.Execute(ctx, compares, successOps, failureOps)
}
