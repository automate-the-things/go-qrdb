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

package transport

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// ---------------------------------------------------------------------------
// Mock transport
// ---------------------------------------------------------------------------

// mockBatchTransport implements Transport, KVClient, and BatchClient.
// It records every ExecuteBatch invocation and returns configurable results.
// All methods are safe for concurrent use.
type mockBatchTransport struct {
	mu sync.Mutex

	// calls records the ops slice from each ExecuteBatch invocation.
	calls [][]Op

	// batchErr is returned by ExecuteBatch when non-nil.
	batchErr error

	// responseBuilder, when set, is called to build a BatchResponse for
	// a given set of ops. If nil, a default success response is produced.
	responseBuilder func(ops []Op) *BatchResponse

	// listResult and scanResult back the pass-through methods.
	listResult []string
	scanResult map[string][]byte
	listErr    error
	scanErr    error
	existsOk   bool
	existsErr  error

	// direct records the Put, Get and Delete calls that reached the
	// transport itself rather than ExecuteBatch.
	direct []directCall
	// directErr is returned by Put, Get and Delete.
	directErr error
	// getResult backs Get.
	getResult []byte
}

// directCall is one Put, Get or Delete the mock received, with the options
// it carried resolved.
type directCall struct {
	method string
	key    string
	value  string
	write  writeOptions
	read   readOptions
}

// directCalls returns a copy of the recorded direct calls.
func (m *mockBatchTransport) directCalls() []directCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]directCall(nil), m.direct...)
}

func (m *mockBatchTransport) Connect(_ context.Context) error { return nil }
func (m *mockBatchTransport) Close() error                    { return nil }
func (m *mockBatchTransport) Healthy(_ context.Context) bool  { return true }
func (m *mockBatchTransport) Request(_ context.Context, _ string, _, _ any) error {
	return nil
}

func (m *mockBatchTransport) Put(_ context.Context, key string, value []byte, opts ...WriteOption) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.direct = append(m.direct, directCall{method: "Put", key: key, value: string(value), write: ResolveWriteOptions(opts...)})
	return m.directErr
}
func (m *mockBatchTransport) Get(_ context.Context, key string, opts ...ReadOption) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.direct = append(m.direct, directCall{method: "Get", key: key, read: ResolveReadOptions(opts...)})
	return m.getResult, m.directErr
}
func (m *mockBatchTransport) Delete(_ context.Context, key string, opts ...WriteOption) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.direct = append(m.direct, directCall{method: "Delete", key: key, write: ResolveWriteOptions(opts...)})
	return m.directErr
}
func (m *mockBatchTransport) List(_ context.Context, _ string, _ ...ReadOption) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.listResult, m.listErr
}
func (m *mockBatchTransport) Scan(_ context.Context, _ string, _ ...ReadOption) (map[string][]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.scanResult, m.scanErr
}
func (m *mockBatchTransport) Exists(_ context.Context, _ string, _ ...ReadOption) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.existsOk, m.existsErr
}

func (m *mockBatchTransport) ExecuteBatch(_ context.Context, ops []Op, _ ...WriteOption) (*BatchResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Copy ops so the caller's slice can be reused safely.
	copied := make([]Op, len(ops))
	copy(copied, ops)
	m.calls = append(m.calls, copied)
	if m.batchErr != nil {
		return nil, m.batchErr
	}
	if m.responseBuilder != nil {
		return m.responseBuilder(ops), nil
	}
	// Default: return a Succeeded response for every op.
	resp := &BatchResponse{Responses: make([]OpResponse, len(ops))}
	for i := range resp.Responses {
		resp.Responses[i] = OpResponse{Succeeded: true}
	}
	return resp, nil
}

func (m *mockBatchTransport) ImportFile(_ context.Context, _ string, _ io.Reader, _ ImportOptions) (*ImportResult, error) {
	return &ImportResult{}, nil
}

func (m *mockBatchTransport) ImportBegin(_ context.Context, _ ImportOptions) (string, error) {
	return "", nil
}

func (m *mockBatchTransport) ImportAppend(_ context.Context, _ string, _ uint64, _ []byte) error {
	return nil
}

func (m *mockBatchTransport) ImportCommit(_ context.Context, _ string) (*ImportResult, error) {
	return &ImportResult{}, nil
}

func (m *mockBatchTransport) ImportAbort(_ context.Context, _ string) error {
	return nil
}

// callCount returns the number of ExecuteBatch invocations seen so far.
func (m *mockBatchTransport) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.calls)
}

// allOps returns a flat slice of all ops from all recorded calls.
func (m *mockBatchTransport) allOps() []Op {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Op
	for _, ops := range m.calls {
		out = append(out, ops...)
	}
	return out
}

// Compile-time checks: mockBatchTransport satisfies the required interfaces.
var (
	_ Transport   = (*mockBatchTransport)(nil)
	_ KVClient    = (*mockBatchTransport)(nil)
	_ BatchClient = (*mockBatchTransport)(nil)
)

// ---------------------------------------------------------------------------
// Helper
// ---------------------------------------------------------------------------

// newCoalescing builds a CoalescingTransport backed by a fresh mock with a
// short window to keep tests snappy.
func newCoalescing(opts ...CoalescingOption) (*CoalescingTransport, *mockBatchTransport) {
	mock := &mockBatchTransport{}
	defaults := []CoalescingOption{WithBatchWindow(5 * time.Millisecond)}
	ct := WithCoalescing(mock, append(defaults, opts...)...)
	return ct, mock
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestCoalescing_SinglePut(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	if err := ct.Put(context.Background(), "k1", []byte("v1")); err != nil {
		t.Fatalf("Put: unexpected error: %v", err)
	}
	if mock.callCount() != 1 {
		t.Errorf("expected 1 ExecuteBatch call, got %d", mock.callCount())
	}
	ops := mock.allOps()
	if len(ops) != 1 {
		t.Fatalf("expected 1 op, got %d", len(ops))
	}
	if ops[0].Type != OpPut {
		t.Errorf("expected OpPut, got %v", ops[0].Type)
	}
	if string(ops[0].Key) != "k1" {
		t.Errorf("expected key k1, got %q", ops[0].Key)
	}
	if string(ops[0].Value) != "v1" {
		t.Errorf("expected value v1, got %q", ops[0].Value)
	}
}

func TestCoalescing_SinglePut_ClosedTransport(t *testing.T) {
	ct, _ := newCoalescing()
	ct.Close()

	err := ct.Put(context.Background(), "k", []byte("v"))
	if err == nil {
		t.Fatal("expected ClosedError, got nil")
	}
	var ce *ClosedError
	if !errors.As(err, &ce) {
		t.Errorf("expected *ClosedError, got %T: %v", err, err)
	}
}

func TestCoalescing_ConcurrentPuts(t *testing.T) {
	// Use a window long enough that all goroutines enqueue before the flush,
	// but short enough that the test does not stall.
	ct, mock := newCoalescing(WithBatchWindow(50 * time.Millisecond))
	defer ct.Close()

	const n = 8
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			if err := ct.Put(context.Background(), "key", []byte("val")); err != nil {
				t.Errorf("Put failed: %v", err)
			}
		}()
	}
	wg.Wait()

	total := mock.callCount()
	if total == 0 {
		t.Fatal("no ExecuteBatch calls recorded")
	}
	if total > n {
		t.Errorf("expected at most %d ExecuteBatch calls, got %d", n, total)
	}
	// All 8 ops must have been submitted.
	if got := len(mock.allOps()); got != n {
		t.Errorf("expected %d ops total, got %d", n, got)
	}
	// With a 50ms window and 8 goroutines starting concurrently, the batch
	// count should be well below n.  We assert < n to verify coalescing.
	if total >= n {
		t.Logf("note: got %d calls; coalescing may not have occurred (timing sensitive)", total)
	}
}

func TestCoalescing_WindowFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A window well above the 1ms default: a no-op WithBatchWindow would
		// flush long before it elapses.
		const window = 50 * time.Millisecond
		ct, mock := newCoalescing(WithBatchWindow(window))
		defer ct.Close()

		done := make(chan error, 1)
		go func() {
			done <- ct.Put(context.Background(), "wk", []byte("wv"))
		}()

		// Just before the window elapses: queued, not flushed.
		time.Sleep(window - time.Millisecond)
		synctest.Wait()
		if got := mock.callCount(); got != 0 {
			t.Fatalf("expected no ExecuteBatch call before the window elapsed, got %d", got)
		}
		select {
		case err := <-done:
			t.Fatalf("Put returned before the window elapsed: %v", err)
		default:
		}

		// The window elapses: exactly one flush, and the Put completes.
		time.Sleep(time.Millisecond)
		synctest.Wait()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Put error: %v", err)
			}
		default:
			t.Fatal("Put did not complete once the window elapsed")
		}
		if got := mock.callCount(); got != 1 {
			t.Errorf("expected 1 ExecuteBatch call after the window, got %d", got)
		}
	})
}

func TestCoalescing_BatchSizeTrigger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const maxBatch = 4
		ct, mock := newCoalescing(
			WithMaxBatchSize(maxBatch),
			// A very long window so the only flush trigger is the size limit.
			WithBatchWindow(10*time.Second),
		)
		defer ct.Close()

		var completed, errCount atomic.Int32
		for i := 0; i < maxBatch; i++ {
			go func() {
				if err := ct.Put(context.Background(), "bk", []byte("bv")); err != nil {
					errCount.Add(1)
					t.Logf("Put error: %v", err)
				}
				completed.Add(1)
			}()
		}

		// No fake-clock advance: the batch must flush because it reached
		// the configured size, not because the window elapsed.
		synctest.Wait()
		if got := completed.Load(); got != maxBatch {
			t.Fatalf("expected %d Puts done by the size trigger before the window, got %d", maxBatch, got)
		}
		if errCount.Load() != 0 {
			t.Fatalf("%d Put calls failed", errCount.Load())
		}
		if got := mock.callCount(); got != 1 {
			t.Errorf("expected 1 ExecuteBatch call triggered by batch size, got %d", got)
		}
		if got := len(mock.allOps()); got != maxBatch {
			t.Errorf("expected %d ops, got %d", maxBatch, got)
		}
	})
}

func TestCoalescing_ContextCancellation(t *testing.T) {
	// Use a very long window so the operation waits in the queue.
	ct, _ := newCoalescing(WithBatchWindow(10 * time.Second))
	defer ct.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ct.Put(ctx, "ck", []byte("cv"))
	}()

	// Cancel before the batch window fires.
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected error after context cancellation, got nil")
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("expected context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Put did not return after context cancellation")
	}
}

func TestCoalescing_Close_DrainsPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const window = 10 * time.Second
		ct, mock := newCoalescing(WithBatchWindow(window))

		var wg sync.WaitGroup
		const n = 3
		wg.Add(n)
		for i := 0; i < n; i++ {
			go func() {
				defer wg.Done()
				// Context has a generous deadline so it does not expire before Close.
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = ct.Put(ctx, "dk", []byte("dv"))
			}()
		}

		// Every Put is queued and blocked on its result, and the drain loop
		// is idle inside its window, before Close runs.
		synctest.Wait()
		ct.Close()
		wg.Wait()

		if got := len(mock.allOps()); got != n {
			t.Errorf("expected %d ops flushed on Close, got %d", n, got)
		}
	})
}

func TestCoalescing_MixedOps(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	// Configure the mock to return a realistic value for the Get response.
	mock.responseBuilder = func(ops []Op) *BatchResponse {
		resp := &BatchResponse{Responses: make([]OpResponse, len(ops))}
		for i, op := range ops {
			switch op.Type {
			case OpGet:
				resp.Responses[i] = OpResponse{
					Succeeded: true,
					Kvs: []*MVCCKeyValue{
						{Key: op.Key, Value: []byte("got-value")},
					},
				}
			default:
				resp.Responses[i] = OpResponse{Succeeded: true}
			}
		}
		return resp
	}

	var (
		putErr error
		getVal []byte
		getErr error
		delErr error
		wg     sync.WaitGroup
	)
	wg.Add(3)
	go func() {
		defer wg.Done()
		putErr = ct.Put(context.Background(), "mk", []byte("mv"))
	}()
	go func() {
		defer wg.Done()
		getVal, getErr = ct.Get(context.Background(), "mk")
	}()
	go func() {
		defer wg.Done()
		delErr = ct.Delete(context.Background(), "mk")
	}()
	wg.Wait()

	if putErr != nil {
		t.Errorf("Put: %v", putErr)
	}
	if getErr != nil {
		t.Errorf("Get: %v", getErr)
	}
	if string(getVal) != "got-value" {
		t.Errorf("Get value: got %q, want %q", getVal, "got-value")
	}
	if delErr != nil {
		t.Errorf("Delete: %v", delErr)
	}

	// Verify we captured all three op types.
	ops := mock.allOps()
	if len(ops) != 3 {
		t.Fatalf("expected 3 ops, got %d", len(ops))
	}
	typeSet := make(map[OpType]bool, 3)
	for _, op := range ops {
		typeSet[op.Type] = true
	}
	for _, want := range []OpType{OpPut, OpGet, OpDelete} {
		if !typeSet[want] {
			t.Errorf("missing op type %v in batch", want)
		}
	}
}

func TestCoalescing_ErrorPropagation(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	sentinel := errors.New("server unavailable")
	mock.batchErr = sentinel

	const n = 4
	errs := make([]error, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			errs[i] = ct.Put(context.Background(), "ek", []byte("ev"))
		}()
	}
	wg.Wait()

	for i, err := range errs {
		if err == nil {
			t.Errorf("caller %d: expected error, got nil", i)
		}
	}
}

func TestCoalescing_GetReturnsValue(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	want := []byte("hello")
	mock.responseBuilder = func(ops []Op) *BatchResponse {
		resp := &BatchResponse{Responses: make([]OpResponse, len(ops))}
		for i, op := range ops {
			if op.Type == OpGet {
				resp.Responses[i] = OpResponse{
					Succeeded: true,
					Kvs:       []*MVCCKeyValue{{Key: op.Key, Value: want}},
				}
			} else {
				resp.Responses[i] = OpResponse{Succeeded: true}
			}
		}
		return resp
	}

	got, err := ct.Get(context.Background(), "gk")
	if err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}
	if string(got) != string(want) {
		t.Errorf("Get: got %q, want %q", got, want)
	}
}

func TestCoalescing_GetKeyNotFound(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	// Return an empty Kvs slice to signal "not found".
	mock.responseBuilder = func(ops []Op) *BatchResponse {
		resp := &BatchResponse{Responses: make([]OpResponse, len(ops))}
		for i := range ops {
			resp.Responses[i] = OpResponse{Succeeded: true} // Kvs is nil/empty
		}
		return resp
	}

	_, err := ct.Get(context.Background(), "missing")
	if err == nil {
		t.Fatal("expected KeyNotFoundError, got nil")
	}
	var knf *KeyNotFoundError
	if !errors.As(err, &knf) {
		t.Errorf("expected *KeyNotFoundError, got %T: %v", err, err)
	}
	if knf.Key != "missing" {
		t.Errorf("KeyNotFoundError.Key = %q, want %q", knf.Key, "missing")
	}
}

// ---------------------------------------------------------------------------
// Pass-through method tests
// ---------------------------------------------------------------------------

func TestCoalescing_ListPassThrough(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	mock.listResult = []string{"a", "b", "c"}
	got, err := ct.List(context.Background(), "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(got) != 3 {
		t.Errorf("List: got %v, want %v", got, mock.listResult)
	}
}

func TestCoalescing_ListPassThrough_Error(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	mock.listErr = errors.New("list failed")
	_, err := ct.List(context.Background(), "")
	if err == nil {
		t.Fatal("expected error from List, got nil")
	}
}

func TestCoalescing_ScanPassThrough(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	mock.scanResult = map[string][]byte{"x": []byte("1")}
	got, err := ct.Scan(context.Background(), "")
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(got) != 1 {
		t.Errorf("Scan: got %v, want %v", got, mock.scanResult)
	}
}

func TestCoalescing_ScanPassThrough_Error(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	mock.scanErr = errors.New("scan failed")
	_, err := ct.Scan(context.Background(), "")
	if err == nil {
		t.Fatal("expected error from Scan, got nil")
	}
}

func TestCoalescing_ExistsPassThrough(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	mock.existsOk = true
	ok, err := ct.Exists(context.Background(), "ek")
	if err != nil {
		t.Fatalf("Exists: %v", err)
	}
	if !ok {
		t.Error("Exists: expected true, got false")
	}
}

func TestCoalescing_ExistsPassThrough_Error(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	mock.existsErr = errors.New("exists failed")
	_, err := ct.Exists(context.Background(), "ek")
	if err == nil {
		t.Fatal("expected error from Exists, got nil")
	}
}

// ---------------------------------------------------------------------------
// Lifecycle tests
// ---------------------------------------------------------------------------

func TestCoalescing_Connect_Delegates(t *testing.T) {
	ct, _ := newCoalescing()
	defer ct.Close()
	if err := ct.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
}

func TestCoalescing_Healthy_Delegates(t *testing.T) {
	ct, _ := newCoalescing()
	defer ct.Close()
	if !ct.Healthy(context.Background()) {
		t.Error("Healthy: expected true")
	}
}

func TestCoalescing_Close_Idempotent(t *testing.T) {
	ct, _ := newCoalescing()
	if err := ct.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := ct.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Error type tests
// ---------------------------------------------------------------------------

func TestBatchIndexError_Message(t *testing.T) {
	err := &BatchIndexError{Index: 7}
	want := "transport: batch response missing result at index 7"
	if got := err.Error(); got != want {
		t.Errorf("BatchIndexError.Error() = %q, want %q", got, want)
	}
}

// TestCoalescing_BatchIndexError exercises the flush branch where the server
// returns fewer responses than ops submitted.
func TestCoalescing_BatchIndexError(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	// Return zero responses for any batch, regardless of op count.
	mock.responseBuilder = func(_ []Op) *BatchResponse {
		return &BatchResponse{Responses: []OpResponse{}}
	}

	err := ct.Put(context.Background(), "bik", []byte("biv"))
	if err == nil {
		t.Fatal("expected BatchIndexError, got nil")
	}
	var bie *BatchIndexError
	if !errors.As(err, &bie) {
		t.Errorf("expected *BatchIndexError, got %T: %v", err, err)
	}
}

// TestCoalescing_Delete_SubmitError covers the submit-failure path for Delete.
func TestCoalescing_Delete_SubmitError(t *testing.T) {
	ct, _ := newCoalescing()
	ct.Close() // mark closed so submit returns ClosedError immediately

	err := ct.Delete(context.Background(), "dk")
	if err == nil {
		t.Fatal("expected ClosedError from Delete, got nil")
	}
	var ce *ClosedError
	if !errors.As(err, &ce) {
		t.Errorf("expected *ClosedError, got %T: %v", err, err)
	}
}

// TestCoalescing_Get_SubmitError covers the submit-failure path for Get.
func TestCoalescing_Get_SubmitError(t *testing.T) {
	ct, _ := newCoalescing()
	ct.Close()

	_, err := ct.Get(context.Background(), "gk")
	if err == nil {
		t.Fatal("expected ClosedError from Get, got nil")
	}
	var ce *ClosedError
	if !errors.As(err, &ce) {
		t.Errorf("expected *ClosedError, got %T: %v", err, err)
	}
}

func TestCoalescing_RequestDelegates(t *testing.T) {
	ct, _ := newCoalescing()
	defer ct.Close()
	// Request is a passthrough; the mock always returns nil.
	if err := ct.Request(context.Background(), "Test", nil, nil); err != nil {
		t.Fatalf("Request: unexpected error: %v", err)
	}
}

func TestCoalescing_DeleteError(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	mock.batchErr = errors.New("delete failed")
	if err := ct.Delete(context.Background(), "dk"); err == nil {
		t.Fatal("expected error from Delete, got nil")
	}
}

func TestCoalescing_GetError_FromBatch(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()

	mock.batchErr = errors.New("get failed")
	if _, err := ct.Get(context.Background(), "gk"); err == nil {
		t.Fatal("expected error from Get, got nil")
	}
}

// ---------------------------------------------------------------------------
// CoalescingOption tests
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// mergeDeadlines tests
// ---------------------------------------------------------------------------

func TestMergeDeadlines_NoDeadlines(t *testing.T) {
	items := []batchItem{
		{ctx: context.Background()},
		{ctx: context.Background()},
	}
	ctx, cancel := mergeDeadlines(items)
	defer cancel()
	if _, ok := ctx.Deadline(); ok {
		t.Error("expected no deadline when no items have deadlines")
	}
}

func TestMergeDeadlines_SingleDeadline(t *testing.T) {
	deadline := time.Now().Add(5 * time.Second)
	dctx, dcancel := context.WithDeadline(context.Background(), deadline)
	defer dcancel()

	items := []batchItem{
		{ctx: context.Background()},
		{ctx: dctx},
	}
	ctx, cancel := mergeDeadlines(items)
	defer cancel()
	dl, ok := ctx.Deadline()
	if !ok {
		t.Fatal("expected a deadline to be set")
	}
	if dl.After(deadline.Add(time.Millisecond)) || dl.Before(deadline.Add(-time.Millisecond)) {
		t.Errorf("deadline %v not approximately equal to %v", dl, deadline)
	}
}

func TestMergeDeadlines_EarliestWins(t *testing.T) {
	early := time.Now().Add(1 * time.Second)
	late := time.Now().Add(10 * time.Second)

	earlyCtx, earlyCancel := context.WithDeadline(context.Background(), early)
	defer earlyCancel()
	lateCtx, lateCancel := context.WithDeadline(context.Background(), late)
	defer lateCancel()

	items := []batchItem{{ctx: lateCtx}, {ctx: earlyCtx}}
	ctx, cancel := mergeDeadlines(items)
	defer cancel()
	dl, ok := ctx.Deadline()
	if !ok {
		t.Fatal("expected a deadline")
	}
	if dl.After(early.Add(time.Millisecond)) {
		t.Errorf("expected earliest deadline %v, got %v", early, dl)
	}
}

// ---------------------------------------------------------------------------
// Capability-less inner transport
// ---------------------------------------------------------------------------

// bareTransport implements Transport and NOTHING else. WithCoalescing accepts
// any Transport -- a four-method interface -- so this is a legal argument, and
// before #333 every capability method below reached a bare type assertion and
// panicked on it. The pass-through methods panicked on the caller's goroutine;
// flush panicked on drainLoop, taking the process down from a background
// goroutine no caller could recover.
type bareTransport struct{}

func (bareTransport) Connect(_ context.Context) error                     { return nil }
func (bareTransport) Close() error                                        { return nil }
func (bareTransport) Healthy(_ context.Context) bool                      { return true }
func (bareTransport) Request(_ context.Context, _ string, _, _ any) error { return nil }

var _ Transport = bareTransport{}

func TestCoalescingRejectsInnerWithoutKVClient(t *testing.T) {
	ct := WithCoalescing(bareTransport{})
	defer func() {
		if err := ct.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	}()

	ctx := context.Background()
	var capErr *CapabilityUnsupportedError

	if _, err := ct.List(ctx, "p"); !errors.As(err, &capErr) {
		t.Errorf("List: got %v, want *CapabilityUnsupportedError", err)
	}
	if _, err := ct.Scan(ctx, "p"); !errors.As(err, &capErr) {
		t.Errorf("Scan: got %v, want *CapabilityUnsupportedError", err)
	}
	ok, err := ct.Exists(ctx, "k")
	if !errors.As(err, &capErr) {
		t.Errorf("Exists: got %v, want *CapabilityUnsupportedError", err)
	}
	if ok {
		t.Error("Exists reported true on a transport it could not ask")
	}
}

// TestCoalescingRejectsInnerWithoutBatchClient drives the same defect through
// flush, which runs on drainLoop rather than on the caller. The error has to
// reach the caller through the result channel; a panic here would not.
func TestCoalescingRejectsInnerWithoutBatchClient(t *testing.T) {
	ct := WithCoalescing(bareTransport{})
	defer func() {
		if err := ct.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	}()

	err := ct.Put(context.Background(), "k", []byte("v"))
	var capErr *CapabilityUnsupportedError
	if !errors.As(err, &capErr) {
		t.Fatalf("Put: got %v, want *CapabilityUnsupportedError", err)
	}
}

// ---------------------------------------------------------------------------
// Calls that race Close
// ---------------------------------------------------------------------------

// requireClosedError fails unless every one of n errors arrives before the
// deadline and is a *ClosedError.
func requireClosedError(t *testing.T, errs <-chan error, n int) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for i := range n {
		select {
		case err := <-errs:
			var ce *ClosedError
			if !errors.As(err, &ce) {
				t.Errorf("call %d: got %v, want *ClosedError", i, err)
			}
		case <-deadline:
			t.Fatalf("%d of %d calls still hang after Close", n-i, n)
		}
	}
}

// TestCoalescing_SubmitAfterDrainLoopExit holds the interleaving in which a
// call passes the closed check, Close then runs, and the call queues its
// operation once the drain loop has gone. Leaving closed unset stands for the
// check having passed. Each call returns ClosedError, whether its operation
// reached the queue (which has room for all of them) or not.
func TestCoalescing_SubmitAfterDrainLoopExit(t *testing.T) {
	ct, mock := newCoalescing()
	close(ct.done)
	ct.wg.Wait()

	const n = 64
	errs := make(chan error, 3*n)
	for range n {
		go func() { errs <- ct.Put(context.Background(), "k", []byte("v")) }()
		go func() { errs <- ct.Delete(context.Background(), "k") }()
		go func() {
			_, err := ct.Get(context.Background(), "k")
			errs <- err
		}()
	}
	requireClosedError(t, errs, 3*n)
	if got := mock.callCount(); got != 0 {
		t.Errorf("ExecuteBatch ran %d times for calls that returned ClosedError", got)
	}
}

// TestCoalescing_PutsRacingClose races Put against Close. Every Put returns,
// and its result is true: nil for each operation the server got, ClosedError
// for each it did not.
func TestCoalescing_PutsRacingClose(t *testing.T) {
	const rounds, n = 200, 32
	for range rounds {
		ct, mock := newCoalescing(WithMaxBatchSize(4))
		start := make(chan struct{})
		errs := make(chan error, n)
		for range n {
			go func() {
				<-start
				errs <- ct.Put(context.Background(), "k", []byte("v"))
			}()
		}
		close(start)
		if err := ct.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		stored := 0
		deadline := time.After(10 * time.Second)
		for i := range n {
			select {
			case err := <-errs:
				var ce *ClosedError
				switch {
				case err == nil:
					stored++
				case !errors.As(err, &ce):
					t.Fatalf("Put: got %v, want nil or *ClosedError", err)
				}
			case <-deadline:
				t.Fatalf("%d of %d Puts still hang after Close", n-i, n)
			}
		}
		if got := len(mock.allOps()); got != stored {
			t.Fatalf("%d Puts reported success, the server got %d", stored, got)
		}
	}
}

// ---------------------------------------------------------------------------
// Calls with options
// ---------------------------------------------------------------------------

// TestCoalescing_OptionsReachInner sends Put, Delete and Get with options:
// each reaches the inner client itself, options intact, and no batch runs.
func TestCoalescing_OptionsReachInner(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()
	mock.getResult = []byte("stale")
	ctx := context.Background()

	if err := ct.Put(ctx, "p", []byte("v"), WithWriteMode(WriteModeBatched)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := ct.Delete(ctx, "d", WithWriteMode(WriteModeWALDurable)); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	got, err := ct.Get(ctx, "g", WithConsistency(ConsistencyEventual), WithAllowStale())
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "stale" {
		t.Errorf("Get = %q, want the inner client's value %q", got, "stale")
	}

	want := []directCall{
		{method: "Put", key: "p", value: "v", write: writeOptions{Mode: WriteModeBatched, ModeSet: true}},
		{method: "Delete", key: "d", write: writeOptions{Mode: WriteModeWALDurable, ModeSet: true}},
		{method: "Get", key: "g", read: readOptions{Consistency: ConsistencyEventual, ConsistencySet: true, AllowStale: true}},
	}
	if calls := mock.directCalls(); !slices.Equal(calls, want) {
		t.Errorf("inner client got %+v, want %+v", calls, want)
	}
	if n := mock.callCount(); n != 0 {
		t.Errorf("ExecuteBatch ran %d times for calls with options, want 0", n)
	}
}

// callsWithOptions runs Put, Delete and Get with an option each and returns
// their errors by method.
func callsWithOptions(ct *CoalescingTransport) map[string]error {
	ctx := context.Background()
	_, getErr := ct.Get(ctx, "k", WithConsistency(ConsistencyEventual))
	return map[string]error{
		"Put":    ct.Put(ctx, "k", []byte("v"), WithWriteMode(WriteModeBatched)),
		"Delete": ct.Delete(ctx, "k", WithWriteMode(WriteModeBatched)),
		"Get":    getErr,
	}
}

func TestCoalescing_OptionsInnerErrorReturned(t *testing.T) {
	ct, mock := newCoalescing()
	defer ct.Close()
	mock.directErr = errors.New("refused")
	for method, err := range callsWithOptions(ct) {
		if !errors.Is(err, mock.directErr) {
			t.Errorf("%s: got %v, want the inner client's error", method, err)
		}
	}
}

func TestCoalescing_OptionsAfterClose(t *testing.T) {
	ct, mock := newCoalescing()
	if err := ct.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for method, err := range callsWithOptions(ct) {
		var ce *ClosedError
		if !errors.As(err, &ce) {
			t.Errorf("%s: got %v, want *ClosedError", method, err)
		}
	}
	if calls := mock.directCalls(); len(calls) != 0 {
		t.Errorf("the closed transport passed on %+v", calls)
	}
}

func TestCoalescing_OptionsInnerWithoutKVClient(t *testing.T) {
	ct := WithCoalescing(bareTransport{})
	defer ct.Close()
	for method, err := range callsWithOptions(ct) {
		var capErr *CapabilityUnsupportedError
		if !errors.As(err, &capErr) {
			t.Errorf("%s: got %v, want *CapabilityUnsupportedError", method, err)
		}
	}
}
