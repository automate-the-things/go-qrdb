package service

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"
)

// pinShard is a shard part whose writes take the capture's write fence,
// as a tenant's writes do. Its export, pinned or not, reports that it is
// streaming and then waits for proceed, so a test can write meanwhile.
type pinShard struct {
	mu        sync.Mutex
	data      []byte
	streaming chan struct{}
	proceed   chan struct{}
}

func (s *pinShard) stream(ctx context.Context, data []byte) ([]byte, error) {
	close(s.streaming)
	select {
	case <-s.proceed:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *pinShard) state() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.data...)
}

func (s *pinShard) ExportSnapshot(ctx context.Context) ([]byte, error) {
	return s.stream(ctx, s.state())
}

func (s *pinShard) ImportSnapshot(context.Context, []byte) error { return nil }

func (s *pinShard) PinExport(_ context.Context, _ bool) (StandaloneShardPin, error) {
	return &pinnedShard{s: s, data: s.state()}, nil
}

type pinnedShard struct {
	s    *pinShard
	data []byte
}

func (p *pinnedShard) ExportSnapshot(ctx context.Context) ([]byte, error) {
	return p.s.stream(ctx, p.data)
}

func (p *pinnedShard) ImportSnapshot(context.Context, []byte) error { return nil }

func (p *pinnedShard) Close() error { return nil }

// TestStandaloneBackup_FenceCoversOnlyThePin: a capture holds its write
// fence only while it fixes its point, so a write proceeds while the
// shard's export streams, and the backup holds no write made after the
// point.
func TestStandaloneBackup_FenceCoversOnlyThePin(t *testing.T) {
	var writes sync.Mutex
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		writes.Lock()
		return writes.Unlock, nil
	})
	shard := &pinShard{data: []byte("before-capture"), streaming: make(chan struct{}), proceed: make(chan struct{})}
	provider := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return []StandaloneUnitSource{{Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}, Shard: shard}}, nil
	}, "")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	type result struct {
		capture *StandaloneCapture
		err     error
	}
	captured := make(chan result, 1)
	go func() {
		c, err := provider.Capture(ctx, []BackupUnit{{Kind: BackupUnitTenant, TenantID: "acme"}})
		captured <- result{c, err}
	}()
	<-shard.streaming

	wrote := make(chan struct{})
	go func() {
		writes.Lock()
		shard.mu.Lock()
		shard.data = []byte("after-capture")
		shard.mu.Unlock()
		writes.Unlock()
		close(wrote)
	}()
	select {
	case <-wrote:
	case <-time.After(5 * time.Second):
		close(shard.proceed)
		<-captured
		t.Fatal("a write waited on the fence while the export streamed")
	}
	close(shard.proceed)

	r := <-captured
	if r.err != nil {
		t.Fatalf("Capture: %v", r.err)
	}
	data := r.capture.Units[0].Data
	if !bytes.Contains(data, []byte("before-capture")) || bytes.Contains(data, []byte("after-capture")) {
		t.Fatalf("capture = %q; want the state at the pin, without the later write", data)
	}
}
