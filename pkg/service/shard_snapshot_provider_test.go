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

package service

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// Compile-time regression guard: the clustered raft.HostAdapter (which
// embeds *quicraft.Host and promotes its methods) must keep satisfying
// snapshotExporter. If either type's signature drifts — as happened once
// already with ImportSnapshot's trailing ...quicraft.ImportOption — this
// line stops compiling instead of every backup silently returning
// BackupUnsupportedError at runtime.
var _ snapshotExporter = (*raft.HostAdapter)(nil)

// mockSnapshotHost extends mockHost (defined in service_test.go, same
// package) with the snapshotExporter methods, so it satisfies both the
// full Host interface hostShardSnapshotProvider stores and the
// snapshotExporter interface its type assertion probes for.
type mockSnapshotHost struct {
	*mockHost

	requestFn    func(ctx context.Context, shardID uint64, opt quicraft.SnapshotOption) (uint64, error)
	exportFn     func(ctx context.Context, shardID uint64, w io.Writer) error
	importFn     func(ctx context.Context, shardID uint64, r io.Reader, opts ...quicraft.ImportOption) error
	membershipFn func(ctx context.Context, shardID uint64) (*quicraft.Membership, error)

	requestCalls    atomic.Int32
	exportCalls     atomic.Int32
	importCalls     atomic.Int32
	membershipCalls atomic.Int32
}

var _ AdminHost = (*mockSnapshotHost)(nil)

var (
	_ Host             = (*mockSnapshotHost)(nil)
	_ snapshotExporter = (*mockSnapshotHost)(nil)
)

func newMockSnapshotHost() *mockSnapshotHost {
	return &mockSnapshotHost{mockHost: &mockHost{}}
}

func (m *mockSnapshotHost) SyncRequestSnapshot(ctx context.Context, shardID uint64, opt quicraft.SnapshotOption) (uint64, error) {
	m.requestCalls.Add(1)
	if m.requestFn != nil {
		return m.requestFn(ctx, shardID, opt)
	}
	return 1, nil
}

func (m *mockSnapshotHost) ExportSnapshot(ctx context.Context, shardID uint64, w io.Writer) error {
	m.exportCalls.Add(1)
	if m.exportFn != nil {
		return m.exportFn(ctx, shardID, w)
	}
	_, err := w.Write([]byte("snapshot-data"))
	return err
}

func (m *mockSnapshotHost) ImportSnapshot(ctx context.Context, shardID uint64, r io.Reader, opts ...quicraft.ImportOption) error {
	m.importCalls.Add(1)
	if m.importFn != nil {
		return m.importFn(ctx, shardID, r, opts...)
	}
	_, err := io.ReadAll(r)
	return err
}

// membershipFn, when set, overrides SyncGetShardMembership's default
// single-voting-replica response, letting tests exercise the RF>1 guard.
func (m *mockSnapshotHost) SyncGetShardMembership(ctx context.Context, shardID uint64) (*quicraft.Membership, error) {
	m.membershipCalls.Add(1)
	if m.membershipFn != nil {
		return m.membershipFn(ctx, shardID)
	}
	return &quicraft.Membership{Nodes: map[uint64]string{1: "127.0.0.1:9100"}}, nil
}

// mockExporterOnlyHost implements snapshotExporter over the plain mockHost,
// whose membership answer a test controls (membershipErr makes it fail, and
// RestoreShardOnline must then fail closed rather than skip the RF guard).
type mockExporterOnlyHost struct {
	*mockHost
}

var _ AdminHost = (*mockExporterOnlyHost)(nil)

func newMockExporterOnlyHost() *mockExporterOnlyHost {
	return &mockExporterOnlyHost{mockHost: &mockHost{}}
}

func (m *mockExporterOnlyHost) SyncRequestSnapshot(_ context.Context, _ uint64, _ quicraft.SnapshotOption) (uint64, error) {
	return 1, nil
}

func (m *mockExporterOnlyHost) ExportSnapshot(_ context.Context, _ uint64, w io.Writer) error {
	_, err := w.Write([]byte("snapshot-data"))
	return err
}

func (m *mockExporterOnlyHost) ImportSnapshot(_ context.Context, _ uint64, r io.Reader, _ ...quicraft.ImportOption) error {
	_, err := io.ReadAll(r)
	return err
}

var (
	_ Host             = (*mockExporterOnlyHost)(nil)
	_ snapshotExporter = (*mockExporterOnlyHost)(nil)
)

// fakeShardRestarter is a test double for ShardRestarter, recording calls and
// letting tests inject stop/restart failures to exercise
// RestoreShardOnline's rollback behavior.
type fakeShardRestarter struct {
	stopFn    func(shardID uint64) error
	restartFn func(ctx context.Context, shardID uint64) error

	stopCalls    atomic.Int32
	restartCalls atomic.Int32
}

func (f *fakeShardRestarter) StopForRestore(shardID uint64) error {
	f.stopCalls.Add(1)
	if f.stopFn != nil {
		return f.stopFn(shardID)
	}
	return nil
}

func (f *fakeShardRestarter) RestartAfterRestore(ctx context.Context, shardID uint64) error {
	f.restartCalls.Add(1)
	if f.restartFn != nil {
		return f.restartFn(ctx, shardID)
	}
	return nil
}

var _ ShardRestarter = (*fakeShardRestarter)(nil)

// ---------------------------------------------------------------------------
// SnapshotShard tests
// ---------------------------------------------------------------------------

func TestHostShardSnapshotProvider_SnapshotShard_RequestsBeforeExport(t *testing.T) {
	host := newMockSnapshotHost()

	var order []string
	host.requestFn = func(_ context.Context, _ uint64, _ quicraft.SnapshotOption) (uint64, error) {
		order = append(order, "request")
		return 7, nil
	}
	host.exportFn = func(_ context.Context, _ uint64, w io.Writer) error {
		order = append(order, "export")
		_, err := w.Write([]byte("payload"))
		return err
	}

	provider := NewHostShardSnapshotProvider(host)
	data, err := provider.SnapshotShard(context.Background(), 5)
	if err != nil {
		t.Fatalf("SnapshotShard returned error: %v", err)
	}
	if string(data) != "payload" {
		t.Fatalf("expected payload bytes, got %q", data)
	}
	if host.requestCalls.Load() != 1 {
		t.Fatalf("expected SyncRequestSnapshot called once, got %d", host.requestCalls.Load())
	}
	if host.exportCalls.Load() != 1 {
		t.Fatalf("expected ExportSnapshot called once, got %d", host.exportCalls.Load())
	}
	if len(order) != 2 || order[0] != "request" || order[1] != "export" {
		t.Fatalf("expected snapshot request BEFORE export, got order %v", order)
	}
}

func TestHostShardSnapshotProvider_SnapshotShard_Unsupported(t *testing.T) {
	// A bare *mockHost does not implement snapshotExporter (no
	// SyncRequestSnapshot/ExportSnapshot/ImportSnapshot), mirroring the
	// non-Raft LocalBackend.
	host := &mockHost{}
	provider := NewHostShardSnapshotProvider(host)

	_, err := provider.SnapshotShard(context.Background(), 5)
	if err == nil {
		t.Fatal("expected error for host that does not support snapshots")
	}
	var unsupported *BackupUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("expected BackupUnsupportedError, got %T: %v", err, err)
	}
	if unsupported.Op != "snapshot" || unsupported.ShardID != 5 {
		t.Fatalf("unexpected BackupUnsupportedError fields: %+v", unsupported)
	}
}

func TestHostShardSnapshotProvider_SnapshotShard_RequestError(t *testing.T) {
	host := newMockSnapshotHost()
	requestErr := errors.New("request failed")
	host.requestFn = func(_ context.Context, _ uint64, _ quicraft.SnapshotOption) (uint64, error) {
		return 0, requestErr
	}

	provider := NewHostShardSnapshotProvider(host)
	_, err := provider.SnapshotShard(context.Background(), 9)
	if err == nil {
		t.Fatal("expected error when SyncRequestSnapshot fails")
	}
	var snapErr *ShardSnapshotError
	if !errors.As(err, &snapErr) {
		t.Fatalf("expected ShardSnapshotError, got %T: %v", err, err)
	}
	if snapErr.Op != "request" {
		t.Fatalf("expected Op=request, got %q", snapErr.Op)
	}
	if !errors.Is(err, requestErr) {
		t.Fatal("expected wrapped request error to unwrap")
	}
	if host.exportCalls.Load() != 0 {
		t.Fatalf("expected ExportSnapshot never called after request failure, got %d calls", host.exportCalls.Load())
	}
}

func TestHostShardSnapshotProvider_SnapshotShard_SnapshotInProgressTolerated(t *testing.T) {
	// A concurrent snapshot request (e.g. Raft's own auto-snapshot) already
	// holds the shard's snapshot slot. SnapshotShard must NOT fail here —
	// it proceeds to export, which succeeds because the concurrent
	// snapshot already landed.
	host := newMockSnapshotHost()
	host.requestFn = func(_ context.Context, _ uint64, _ quicraft.SnapshotOption) (uint64, error) {
		return 0, quicraft.ErrSnapshotInProgress
	}

	provider := NewHostShardSnapshotProvider(host)
	data, err := provider.SnapshotShard(context.Background(), 3)
	if err != nil {
		t.Fatalf("expected ErrSnapshotInProgress to be tolerated, got error: %v", err)
	}
	if len(data) == 0 {
		t.Fatal("expected exported snapshot bytes")
	}
	if host.exportCalls.Load() != 1 {
		t.Fatalf("expected ExportSnapshot called once, got %d", host.exportCalls.Load())
	}
}

func TestHostShardSnapshotProvider_SnapshotShard_SnapshotOutOfDateTolerated(t *testing.T) {
	// A back-to-back backup with no writes in between: the second
	// SyncRequestSnapshot call finds nothing new to save (LastApplied
	// unchanged since the earlier snapshot) and LogDB correctly refuses to
	// re-save at the same index. SnapshotShard must NOT fail here — the
	// earlier snapshot is still current, so it proceeds straight to export.
	host := newMockSnapshotHost()
	host.requestFn = func(_ context.Context, _ uint64, _ quicraft.SnapshotOption) (uint64, error) {
		return 0, logdb.ErrSnapshotOutOfDate
	}

	provider := NewHostShardSnapshotProvider(host)
	data, err := provider.SnapshotShard(context.Background(), 3)
	if err != nil {
		t.Fatalf("expected logdb.ErrSnapshotOutOfDate to be tolerated, got error: %v", err)
	}
	if len(data) == 0 {
		t.Fatal("expected exported snapshot bytes")
	}
	if host.exportCalls.Load() != 1 {
		t.Fatalf("expected ExportSnapshot called once, got %d", host.exportCalls.Load())
	}
}

func TestHostShardSnapshotProvider_SnapshotShard_ExportError(t *testing.T) {
	host := newMockSnapshotHost()
	exportErr := errors.New("export failed")
	host.exportFn = func(_ context.Context, _ uint64, _ io.Writer) error {
		return exportErr
	}

	provider := NewHostShardSnapshotProvider(host)
	_, err := provider.SnapshotShard(context.Background(), 11)
	if err == nil {
		t.Fatal("expected error when ExportSnapshot fails")
	}
	var snapErr *ShardSnapshotError
	if !errors.As(err, &snapErr) {
		t.Fatalf("expected ShardSnapshotError, got %T: %v", err, err)
	}
	if snapErr.Op != "export" {
		t.Fatalf("expected Op=export, got %q", snapErr.Op)
	}
	if !errors.Is(err, exportErr) {
		t.Fatal("expected wrapped export error to unwrap")
	}
}

func TestHostShardSnapshotProvider_SnapshotShard_ExportPollsUntilAvailable(t *testing.T) {
	// Simulates the ErrSnapshotInProgress race: the snapshot is not yet
	// visible to ExportSnapshot on the first couple of attempts, then
	// lands. SnapshotShard must retry rather than fail immediately.
	host := newMockSnapshotHost()
	host.requestFn = func(_ context.Context, _ uint64, _ quicraft.SnapshotOption) (uint64, error) {
		return 0, quicraft.ErrSnapshotInProgress
	}
	var attempts atomic.Int32
	host.exportFn = func(_ context.Context, _ uint64, w io.Writer) error {
		n := attempts.Add(1)
		if n < 3 {
			return quicraft.ErrSnapshotNotFound
		}
		_, err := w.Write([]byte("landed"))
		return err
	}

	provider := NewHostShardSnapshotProvider(host,
		WithSnapshotPollInterval(time.Millisecond),
		WithSnapshotPollTimeout(time.Second),
	)
	data, err := provider.SnapshotShard(context.Background(), 4)
	if err != nil {
		t.Fatalf("SnapshotShard returned error: %v", err)
	}
	if string(data) != "landed" {
		t.Fatalf("expected landed snapshot bytes, got %q", data)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 export attempts, got %d", attempts.Load())
	}
}

// TestHostShardSnapshotProvider_FencedSnapshotWaitsOutAnOlderSnapshot
// models quicraft's snapshot slot: an automatic snapshot prepared before the
// caller's fence is still saving when the fenced capture requests its own.
// The unfenced provider exports the older snapshot the concurrent request
// saves; the fenced one retries until its own request saves the fenced
// state and exports that.
func TestHostShardSnapshotProvider_FencedSnapshotWaitsOutAnOlderSnapshot(t *testing.T) {
	newHost := func() *mockSnapshotHost {
		host := newMockSnapshotHost()
		var mu sync.Mutex
		saved := "auto@5" // already saved before the fence
		inProgress := 2   // the auto snapshot of index 5 holds the slot this long
		host.requestFn = func(_ context.Context, _ uint64, _ quicraft.SnapshotOption) (uint64, error) {
			mu.Lock()
			defer mu.Unlock()
			if inProgress > 0 {
				inProgress--
				return 0, quicraft.ErrSnapshotInProgress
			}
			saved = "fenced@9"
			return 9, nil
		}
		host.exportFn = func(_ context.Context, _ uint64, w io.Writer) error {
			mu.Lock()
			defer mu.Unlock()
			_, err := w.Write([]byte(saved))
			return err
		}
		return host
	}

	unfenced, err := NewHostShardSnapshotProvider(newHost(),
		WithSnapshotPollInterval(time.Millisecond), WithSnapshotPollTimeout(time.Minute),
	).SnapshotShard(context.Background(), 4)
	if err != nil {
		t.Fatalf("unfenced SnapshotShard: %v", err)
	}
	if string(unfenced) != "auto@5" {
		t.Fatalf("unfenced provider exported %q; the model expects the older snapshot", unfenced)
	}

	host := newHost()
	data, err := NewHostShardSnapshotProvider(host, WithFencedSnapshot(),
		WithSnapshotPollInterval(time.Millisecond), WithSnapshotPollTimeout(time.Minute),
	).SnapshotShard(context.Background(), 4)
	if err != nil {
		t.Fatalf("fenced SnapshotShard: %v", err)
	}
	if string(data) != "fenced@9" {
		t.Fatalf("fenced provider exported %q, want the snapshot of the fenced state", data)
	}
	if got := host.requestCalls.Load(); got != 3 {
		t.Fatalf("fenced provider made %d snapshot requests, want 3", got)
	}
}

// TestHostShardSnapshotProvider_FencedSnapshotTimesOut: a slot that stays
// held past the poll timeout fails the fenced capture rather than exporting
// a snapshot that may predate the fence.
func TestHostShardSnapshotProvider_FencedSnapshotTimesOut(t *testing.T) {
	host := newMockSnapshotHost()
	host.requestFn = func(_ context.Context, _ uint64, _ quicraft.SnapshotOption) (uint64, error) {
		return 0, quicraft.ErrSnapshotInProgress
	}
	_, err := NewHostShardSnapshotProvider(host, WithFencedSnapshot(),
		WithSnapshotPollInterval(time.Millisecond), WithSnapshotPollTimeout(20*time.Millisecond),
	).SnapshotShard(context.Background(), 4)
	var timeout *ShardSnapshotTimeoutError
	if !errors.As(err, &timeout) {
		t.Fatalf("fenced SnapshotShard = %v, want ShardSnapshotTimeoutError", err)
	}
	if host.exportCalls.Load() != 0 {
		t.Fatal("fenced SnapshotShard exported a snapshot after its own request never ran")
	}
}

// TestHostShardSnapshotProvider_FencedSnapshotRetryRefusals: a fenced retry
// ends with the caller's context, or with the first refusal that is not a held
// slot, and exports nothing either way.
func TestHostShardSnapshotProvider_FencedSnapshotRetryRefusals(t *testing.T) {
	requestErr := errors.New("shard closed")
	for name, tc := range map[string]struct {
		second func(cancel context.CancelFunc) error
		want   error
	}{
		"context canceled": {func(cancel context.CancelFunc) error { cancel(); return quicraft.ErrSnapshotInProgress }, context.Canceled},
		"request refused":  {func(context.CancelFunc) error { return requestErr }, requestErr},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			host := newMockSnapshotHost()
			host.requestFn = func(context.Context, uint64, quicraft.SnapshotOption) (uint64, error) {
				if host.requestCalls.Load() == 1 {
					return 0, quicraft.ErrSnapshotInProgress
				}
				return 0, tc.second(cancel)
			}
			// The interval outlasts the few instructions between the cancel
			// and the wait, so only the canceled context can end that wait.
			_, err := NewHostShardSnapshotProvider(host, WithFencedSnapshot(),
				WithSnapshotPollInterval(50*time.Millisecond), WithSnapshotPollTimeout(time.Minute),
			).SnapshotShard(ctx, 4)
			var snapErr *ShardSnapshotError
			if !errors.As(err, &snapErr) || snapErr.Op != "request" || snapErr.ShardID != 4 {
				t.Fatalf("fenced SnapshotShard = %v, want ShardSnapshotError of the request for shard 4", err)
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("fenced SnapshotShard = %v, want it to wrap %v", err, tc.want)
			}
			if got := host.requestCalls.Load(); got != 2 {
				t.Fatalf("snapshot requests = %d, want 2", got)
			}
			if host.exportCalls.Load() != 0 {
				t.Fatal("fenced SnapshotShard exported a snapshot after its own request never ran")
			}
		})
	}
}

func TestHostShardSnapshotProvider_SnapshotShard_ExportTimesOut(t *testing.T) {
	host := newMockSnapshotHost()
	host.requestFn = func(_ context.Context, _ uint64, _ quicraft.SnapshotOption) (uint64, error) {
		return 0, quicraft.ErrSnapshotInProgress
	}
	host.exportFn = func(_ context.Context, _ uint64, _ io.Writer) error {
		return quicraft.ErrSnapshotNotFound
	}

	provider := NewHostShardSnapshotProvider(host,
		WithSnapshotPollInterval(time.Millisecond),
		WithSnapshotPollTimeout(10*time.Millisecond),
	)
	_, err := provider.SnapshotShard(context.Background(), 6)
	if err == nil {
		t.Fatal("expected timeout error")
	}
	var timeoutErr *ShardSnapshotTimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("expected ShardSnapshotTimeoutError, got %T: %v", err, err)
	}
	if timeoutErr.ShardID != 6 {
		t.Fatalf("expected ShardID=6, got %d", timeoutErr.ShardID)
	}
}

func TestHostShardSnapshotProvider_SnapshotShard_ContextCanceledDuringPoll(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// The first poll callback the provider makes cancels ctx and answers as
	// before, so the cancel lands while the provider is polling.
	host := newMockSnapshotHost()
	host.requestFn = func(_ context.Context, _ uint64, _ quicraft.SnapshotOption) (uint64, error) {
		cancel()
		return 0, quicraft.ErrSnapshotInProgress
	}
	host.exportFn = func(_ context.Context, _ uint64, _ io.Writer) error {
		cancel()
		return quicraft.ErrSnapshotNotFound
	}

	provider := NewHostShardSnapshotProvider(host,
		WithSnapshotPollInterval(50*time.Millisecond),
		WithSnapshotPollTimeout(time.Minute),
	)

	_, err := provider.SnapshotShard(ctx, 8)
	if err == nil {
		t.Fatal("expected error when context is canceled during poll")
	}
	var snapErr *ShardSnapshotError
	if !errors.As(err, &snapErr) {
		t.Fatalf("expected ShardSnapshotError, got %T: %v", err, err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected wrapped context.Canceled, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// RestoreShard tests
// ---------------------------------------------------------------------------

func TestHostShardSnapshotProvider_RestoreShard_Success(t *testing.T) {
	host := newMockSnapshotHost()
	provider := NewHostShardSnapshotProvider(host)

	err := provider.RestoreShard(context.Background(), 2, []byte("snapshot-bytes"))
	if err != nil {
		t.Fatalf("RestoreShard returned error: %v", err)
	}
	if host.importCalls.Load() != 1 {
		t.Fatalf("expected ImportSnapshot called once, got %d", host.importCalls.Load())
	}
}

func TestHostShardSnapshotProvider_RestoreShard_Unsupported(t *testing.T) {
	host := &mockHost{}
	provider := NewHostShardSnapshotProvider(host)

	err := provider.RestoreShard(context.Background(), 2, []byte("data"))
	if err == nil {
		t.Fatal("expected error for host that does not support restore")
	}
	var unsupported *BackupUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("expected BackupUnsupportedError, got %T: %v", err, err)
	}
	if unsupported.Op != "restore" {
		t.Fatalf("expected Op=restore, got %q", unsupported.Op)
	}
}

func TestHostShardSnapshotProvider_RestoreShard_ImportError(t *testing.T) {
	host := newMockSnapshotHost()
	importErr := errors.New("import failed")
	host.importFn = func(_ context.Context, _ uint64, _ io.Reader, _ ...quicraft.ImportOption) error {
		return importErr
	}
	provider := NewHostShardSnapshotProvider(host)

	err := provider.RestoreShard(context.Background(), 2, []byte("data"))
	if err == nil {
		t.Fatal("expected error when ImportSnapshot fails")
	}
	var snapErr *ShardSnapshotError
	if !errors.As(err, &snapErr) {
		t.Fatalf("expected ShardSnapshotError, got %T: %v", err, err)
	}
	if snapErr.Op != "import" {
		t.Fatalf("expected Op=import, got %q", snapErr.Op)
	}
	if !errors.Is(err, importErr) {
		t.Fatal("expected wrapped import error to unwrap")
	}
}

// ---------------------------------------------------------------------------
// RestoreShardOnline tests
// ---------------------------------------------------------------------------

func TestHostShardSnapshotProvider_RestoreShardOnline_SystemShardRefused(t *testing.T) {
	host := newMockSnapshotHost()
	restarter := &fakeShardRestarter{}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(restarter))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), shard.ShardKV, []byte("data"))
	if err == nil {
		t.Fatal("expected error restoring the system shard online")
	}
	var sysErr *OnlineRestoreSystemShardError
	if !errors.As(err, &sysErr) {
		t.Fatalf("expected OnlineRestoreSystemShardError, got %T: %v", err, err)
	}
	if sysErr.ShardID != shard.ShardKV {
		t.Fatalf("expected ShardID=%d, got %d", shard.ShardKV, sysErr.ShardID)
	}
	// The system-shard guard must reject BEFORE any membership check, stop,
	// or import is attempted.
	if host.membershipCalls.Load() != 0 {
		t.Fatalf("expected no membership query for the system shard, got %d", host.membershipCalls.Load())
	}
	if host.importCalls.Load() != 0 {
		t.Fatalf("expected no import attempt for the system shard, got %d", host.importCalls.Load())
	}
	if restarter.stopCalls.Load() != 0 {
		t.Fatalf("expected no stop attempt for the system shard, got %d", restarter.stopCalls.Load())
	}
}

func TestHostShardSnapshotProvider_RestoreShardOnline_Unsupported_NoSnapshotExporter(t *testing.T) {
	host := &mockHost{}
	provider := NewHostShardSnapshotProvider(host)

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("data"))
	var unsupported *BackupUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("expected BackupUnsupportedError, got %T: %v", err, err)
	}
	if unsupported.Op != "restore" {
		t.Fatalf("expected Op=restore, got %q", unsupported.Op)
	}
}

// TestHostShardSnapshotProvider_RestoreShardOnline_MembershipUnreadable pins
// that the RF=1 guard fails closed: a membership that cannot be read is an
// error, never a skipped guard.
func TestHostShardSnapshotProvider_RestoreShardOnline_MembershipUnreadable(t *testing.T) {
	host := newMockExporterOnlyHost()
	host.membershipErr = errors.New("no leader")
	restarter := &fakeShardRestarter{}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(restarter))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("data"))
	var snapErr *ShardSnapshotError
	if !errors.As(err, &snapErr) || !errors.Is(err, host.membershipErr) {
		t.Fatalf("expected ShardSnapshotError wrapping the membership failure, got %T: %v", err, err)
	}
	if snapErr.ShardID != 1000 {
		t.Fatalf("expected ShardID=1000, got %d", snapErr.ShardID)
	}
	if restarter.stopCalls.Load() != 0 {
		t.Fatalf("expected no stop attempt when membership cannot be queried, got %d", restarter.stopCalls.Load())
	}
}

func TestHostShardSnapshotProvider_RestoreShardOnline_ReplicatedShardRefused(t *testing.T) {
	host := newMockSnapshotHost()
	host.membershipFn = func(_ context.Context, _ uint64) (*quicraft.Membership, error) {
		return &quicraft.Membership{
			Nodes: map[uint64]string{1: "127.0.0.1:9101", 2: "127.0.0.1:9102", 3: "127.0.0.1:9103"},
		}, nil
	}
	restarter := &fakeShardRestarter{}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(restarter))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("data"))
	var repErr *OnlineRestoreReplicatedShardError
	if !errors.As(err, &repErr) {
		t.Fatalf("expected OnlineRestoreReplicatedShardError, got %T: %v", err, err)
	}
	if repErr.VotingReplicas != 3 {
		t.Fatalf("expected VotingReplicas=3, got %d", repErr.VotingReplicas)
	}
	if host.importCalls.Load() != 0 {
		t.Fatalf("expected no import attempt for a replicated shard, got %d", host.importCalls.Load())
	}
	if restarter.stopCalls.Load() != 0 {
		t.Fatalf("expected no stop attempt for a replicated shard, got %d", restarter.stopCalls.Load())
	}
}

func TestHostShardSnapshotProvider_RestoreShardOnline_ReplicatedShard_WitnessesCountAsVoters(t *testing.T) {
	host := newMockSnapshotHost()
	host.membershipFn = func(_ context.Context, _ uint64) (*quicraft.Membership, error) {
		return &quicraft.Membership{
			Nodes:     map[uint64]string{1: "127.0.0.1:9101"},
			Witnesses: map[uint64]string{2: "127.0.0.1:9102"},
		}, nil
	}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(&fakeShardRestarter{}))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("data"))
	var repErr *OnlineRestoreReplicatedShardError
	if !errors.As(err, &repErr) {
		t.Fatalf("expected OnlineRestoreReplicatedShardError (1 node + 1 witness = 2 voters), got %T: %v", err, err)
	}
	if repErr.VotingReplicas != 2 {
		t.Fatalf("expected VotingReplicas=2, got %d", repErr.VotingReplicas)
	}
}

func TestHostShardSnapshotProvider_RestoreShardOnline_MembershipQueryError(t *testing.T) {
	host := newMockSnapshotHost()
	membershipErr := errors.New("read index failed")
	host.membershipFn = func(_ context.Context, _ uint64) (*quicraft.Membership, error) {
		return nil, membershipErr
	}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(&fakeShardRestarter{}))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("data"))
	var snapErr *ShardSnapshotError
	if !errors.As(err, &snapErr) {
		t.Fatalf("expected ShardSnapshotError, got %T: %v", err, err)
	}
	if snapErr.Op != "membership" {
		t.Fatalf("expected Op=membership, got %q", snapErr.Op)
	}
	if !errors.Is(err, membershipErr) {
		t.Fatal("expected wrapped membership error to unwrap")
	}
}

func TestHostShardSnapshotProvider_RestoreShardOnline_NoRestarterConfigured(t *testing.T) {
	host := newMockSnapshotHost()
	// No WithShardRestarter option: RF=1 (default single-node membership) but
	// nothing can safely restart the shard after stopping it.
	provider := NewHostShardSnapshotProvider(host)

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("data"))
	var unsup *OnlineRestoreUnsupportedError
	if !errors.As(err, &unsup) {
		t.Fatalf("expected OnlineRestoreUnsupportedError, got %T: %v", err, err)
	}
	if host.importCalls.Load() != 0 {
		t.Fatalf("expected no import attempt with no restarter configured, got %d", host.importCalls.Load())
	}
}

func TestHostShardSnapshotProvider_RestoreShardOnline_Success(t *testing.T) {
	host := newMockSnapshotHost()
	restarter := &fakeShardRestarter{}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(restarter))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("snapshot-bytes"))
	if err != nil {
		t.Fatalf("RestoreShardOnline returned error: %v", err)
	}
	if restarter.stopCalls.Load() != 1 {
		t.Fatalf("expected StopForRestore called once, got %d", restarter.stopCalls.Load())
	}
	if host.importCalls.Load() != 1 {
		t.Fatalf("expected ImportSnapshot called once, got %d", host.importCalls.Load())
	}
	if restarter.restartCalls.Load() != 1 {
		t.Fatalf("expected RestartAfterRestore called once, got %d", restarter.restartCalls.Load())
	}
}

func TestHostShardSnapshotProvider_RestoreShardOnline_StaleSnapshotRefusedStillRestarts(t *testing.T) {
	host := newMockSnapshotHost()
	host.importFn = func(_ context.Context, _ uint64, _ io.Reader, _ ...quicraft.ImportOption) error {
		return logdb.ErrSnapshotOutOfDate
	}
	restarter := &fakeShardRestarter{}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(restarter))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("data"))
	var stale *StaleSnapshotImportError
	if !errors.As(err, &stale) || stale.ShardID != 1000 {
		t.Fatalf("expected *StaleSnapshotImportError for shard 1000, got %v", err)
	}
	if !errors.Is(err, logdb.ErrSnapshotOutOfDate) {
		t.Fatalf("expected the refusal to wrap logdb.ErrSnapshotOutOfDate, got %v", err)
	}
	if restarter.stopCalls.Load() != 1 {
		t.Fatalf("expected StopForRestore called once, got %d", restarter.stopCalls.Load())
	}
	if restarter.restartCalls.Load() != 1 {
		t.Fatalf("expected RestartAfterRestore called once even for a refused stale import, got %d", restarter.restartCalls.Load())
	}
}

// The refusal matches logdb.ErrSnapshotOutOfDate also when it carries no cause.
func TestStaleSnapshotImportError_MatchesOutOfDateWithoutCause(t *testing.T) {
	if err := (&StaleSnapshotImportError{ShardID: 5}); !errors.Is(err, logdb.ErrSnapshotOutOfDate) {
		t.Fatalf("%v does not match logdb.ErrSnapshotOutOfDate", err)
	}
}

// A stale import whose restart also fails may have left the shard down, so it
// is the rollback error, not the refusal that promises an unchanged shard.
func TestHostShardSnapshotProvider_RestoreShardOnline_StaleSnapshotRestartFails(t *testing.T) {
	host := newMockSnapshotHost()
	host.importFn = func(context.Context, uint64, io.Reader, ...quicraft.ImportOption) error {
		return logdb.ErrSnapshotOutOfDate
	}
	restartErr := errors.New("restart failed")
	restarter := &fakeShardRestarter{restartFn: func(context.Context, uint64) error { return restartErr }}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(restarter))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("data"))
	var rollback *OnlineRestoreRollbackError
	if !errors.As(err, &rollback) || !errors.Is(rollback.RestartErr, restartErr) {
		t.Fatalf("RestoreShardOnline = %v, want OnlineRestoreRollbackError carrying the restart failure", err)
	}
}

// TestHostShardSnapshotProvider_RestoreShardOnline_CanceledRestoreStillRestarts:
// the caller's context ends while the shard is stopped. A restart under that
// context would fail and leave the shard down.
func TestHostShardSnapshotProvider_RestoreShardOnline_CanceledRestoreStillRestarts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	host := newMockSnapshotHost()
	host.importFn = func(ctx context.Context, _ uint64, _ io.Reader, _ ...quicraft.ImportOption) error {
		cancel()
		return ctx.Err()
	}
	restarter := &fakeShardRestarter{restartFn: func(ctx context.Context, _ uint64) error { return ctx.Err() }}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(restarter))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(ctx, 1000, []byte("data"))
	var snapErr *ShardSnapshotError
	if !errors.As(err, &snapErr) || snapErr.Op != "import" || !errors.Is(err, context.Canceled) {
		t.Fatalf("RestoreShardOnline = %v, want the canceled import, with the shard restarted", err)
	}
	if got := restarter.restartCalls.Load(); got != 1 {
		t.Fatalf("RestartAfterRestore calls = %d, want 1", got)
	}
}

// TestWithTenantHost_MarksTheProvider: shard ShardKV of an isolated tenant's
// own host is that tenant's data, so it is restored online; every other guard
// still holds there. Without the option the shard is refused
// (TestHostShardSnapshotProvider_RestoreShardOnline_SystemShardRefused).
func TestWithTenantHost_MarksTheProvider(t *testing.T) {
	host := newMockSnapshotHost()
	restarter := &fakeShardRestarter{}
	provider := NewHostShardSnapshotProvider(host, WithTenantHost(), WithShardRestarter(restarter))

	if err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), shard.ShardKV, []byte("data")); err != nil {
		t.Fatalf("RestoreShardOnline of a tenant host's ShardKV: %v", err)
	}
	if stops, imports, restarts := restarter.stopCalls.Load(), host.importCalls.Load(), restarter.restartCalls.Load(); stops != 1 || imports != 1 || restarts != 1 {
		t.Fatalf("stop, import, restart calls = %d, %d, %d; want one of each", stops, imports, restarts)
	}

	host.membershipFn = func(context.Context, uint64) (*quicraft.Membership, error) {
		return &quicraft.Membership{Nodes: map[uint64]string{1: "a", 2: "b"}}, nil
	}
	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), shard.ShardKV, []byte("data"))
	var replicated *OnlineRestoreReplicatedShardError
	if !errors.As(err, &replicated) {
		t.Fatalf("RestoreShardOnline of a replicated tenant shard = %v, want OnlineRestoreReplicatedShardError", err)
	}
	if got := restarter.stopCalls.Load(); got != 1 {
		t.Fatalf("StopForRestore calls = %d after a refused restore, want still 1", got)
	}
}

func TestHostShardSnapshotProvider_RestoreShardOnline_ImportFails_RollsBackAndRestarts(t *testing.T) {
	host := newMockSnapshotHost()
	importErr := errors.New("import failed")
	host.importFn = func(_ context.Context, _ uint64, _ io.Reader, _ ...quicraft.ImportOption) error {
		return importErr
	}
	restarter := &fakeShardRestarter{}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(restarter))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("data"))
	if err == nil {
		t.Fatal("expected error when ImportSnapshot fails")
	}
	var snapErr *ShardSnapshotError
	if !errors.As(err, &snapErr) {
		t.Fatalf("expected ShardSnapshotError, got %T: %v", err, err)
	}
	if snapErr.Op != "import" {
		t.Fatalf("expected Op=import, got %q", snapErr.Op)
	}
	if !errors.Is(err, importErr) {
		t.Fatal("expected wrapped import error to unwrap")
	}
	// The shard must be restarted even though the import failed: a failed
	// restore must never leave the shard down.
	if restarter.restartCalls.Load() != 1 {
		t.Fatalf("expected RestartAfterRestore called once as rollback, got %d", restarter.restartCalls.Load())
	}
}

func TestHostShardSnapshotProvider_RestoreShardOnline_ImportAndRestartBothFail(t *testing.T) {
	host := newMockSnapshotHost()
	importErr := errors.New("import failed")
	host.importFn = func(_ context.Context, _ uint64, _ io.Reader, _ ...quicraft.ImportOption) error {
		return importErr
	}
	restartErr := errors.New("restart failed")
	restarter := &fakeShardRestarter{
		restartFn: func(_ context.Context, _ uint64) error { return restartErr },
	}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(restarter))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("data"))
	var rollbackErr *OnlineRestoreRollbackError
	if !errors.As(err, &rollbackErr) {
		t.Fatalf("expected OnlineRestoreRollbackError, got %T: %v", err, err)
	}
	if !errors.Is(rollbackErr.ImportErr, importErr) {
		t.Fatalf("expected ImportErr=%v, got %v", importErr, rollbackErr.ImportErr)
	}
	if !errors.Is(rollbackErr.RestartErr, restartErr) {
		t.Fatalf("expected RestartErr=%v, got %v", restartErr, rollbackErr.RestartErr)
	}
	if !errors.Is(err, importErr) {
		t.Fatal("expected Unwrap to surface the import error")
	}
}

func TestHostShardSnapshotProvider_RestoreShardOnline_StopFails(t *testing.T) {
	host := newMockSnapshotHost()
	stopErr := errors.New("stop failed")
	restarter := &fakeShardRestarter{
		stopFn: func(_ uint64) error { return stopErr },
	}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(restarter))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("data"))
	var snapErr *ShardSnapshotError
	if !errors.As(err, &snapErr) {
		t.Fatalf("expected ShardSnapshotError, got %T: %v", err, err)
	}
	if snapErr.Op != "stop" {
		t.Fatalf("expected Op=stop, got %q", snapErr.Op)
	}
	if host.importCalls.Load() != 0 {
		t.Fatalf("expected no import attempt when stop fails, got %d", host.importCalls.Load())
	}
	if restarter.restartCalls.Load() != 0 {
		t.Fatalf("expected no restart attempt when stop itself failed, got %d", restarter.restartCalls.Load())
	}
}

func TestHostShardSnapshotProvider_RestoreShardOnline_RestartFailsAfterSuccessfulImport(t *testing.T) {
	host := newMockSnapshotHost()
	restartErr := errors.New("restart failed")
	restarter := &fakeShardRestarter{
		restartFn: func(_ context.Context, _ uint64) error { return restartErr },
	}
	provider := NewHostShardSnapshotProvider(host, WithShardRestarter(restarter))

	err := provider.(OnlineShardRestorer).RestoreShardOnline(context.Background(), 1000, []byte("data"))
	var snapErr *ShardSnapshotError
	if !errors.As(err, &snapErr) {
		t.Fatalf("expected ShardSnapshotError, got %T: %v", err, err)
	}
	if snapErr.Op != "restart" {
		t.Fatalf("expected Op=restart, got %q", snapErr.Op)
	}
	if !errors.Is(err, restartErr) {
		t.Fatal("expected wrapped restart error to unwrap")
	}
}

// ---------------------------------------------------------------------------
// AvailableShards tests
// ---------------------------------------------------------------------------

func TestHostShardSnapshotProvider_AvailableShards(t *testing.T) {
	host := newMockSnapshotHost()
	host.getNodeHostInfoFn = func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
		return &quicraft.NodeHostInfo{
			ShardInfoList: []quicraft.ShardInfo{
				{ShardID: 1},
				{ShardID: 2},
			},
		}
	}
	provider := NewHostShardSnapshotProvider(host)

	shards, err := provider.AvailableShards(context.Background())
	if err != nil {
		t.Fatalf("AvailableShards returned error: %v", err)
	}
	if len(shards) != 2 {
		t.Fatalf("expected 2 shards, got %d", len(shards))
	}
}

func TestHostShardSnapshotProvider_AvailableShards_NilInfo(t *testing.T) {
	host := newMockSnapshotHost()
	host.getNodeHostInfoFn = func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
		return nil
	}
	provider := NewHostShardSnapshotProvider(host)

	shards, err := provider.AvailableShards(context.Background())
	if err != nil {
		t.Fatalf("AvailableShards returned error: %v", err)
	}
	if shards != nil {
		t.Fatalf("expected nil shards, got %v", shards)
	}
}

// ---------------------------------------------------------------------------
// Error message tests
// ---------------------------------------------------------------------------

func TestShardSnapshotErrors_Messages(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected string
	}{
		{
			name:     "BackupUnsupportedError",
			err:      &BackupUnsupportedError{Op: "snapshot", ShardID: 5},
			expected: "service: shard snapshot for shard 5 not supported on this host (backup/restore requires a clustered Raft host)",
		},
		{
			name:     "ShardSnapshotError",
			err:      &ShardSnapshotError{Op: "export", ShardID: 5, Err: errors.New("disk full")},
			expected: "service: shard snapshot export for shard 5: disk full",
		},
		{
			name:     "ShardSnapshotTimeoutError",
			err:      &ShardSnapshotTimeoutError{ShardID: 5, Timeout: 10 * time.Second},
			expected: "service: shard snapshot export for shard 5 timed out after 10s waiting for a concurrently requested snapshot to become available",
		},
		{
			name:     "StaleSnapshotImportError",
			err:      &StaleSnapshotImportError{ShardID: 5},
			expected: "service: restore of shard 5 refused: the snapshot is not newer than the one the shard already holds",
		},
		{
			name:     "OnlineRestoreSystemShardError",
			err:      &OnlineRestoreSystemShardError{ShardID: 5},
			expected: "service: online restore of shard 5 refused: it hosts the system tenant; stopping it while serving would take down auth for every subsequent admin call, including the one that would restart it — use the offline 'qrdbd start --restore-backup-id' boot flow instead",
		},
		{
			name:     "OnlineRestoreReplicatedShardError",
			err:      &OnlineRestoreReplicatedShardError{ShardID: 5, VotingReplicas: 3},
			expected: "service: online restore of shard 5 refused: it has 3 voting replicas; an online per-replica import would be silently overwritten by the majority — restoring a replicated shard requires an offline whole-cluster procedure",
		},
		{
			name:     "OnlineRestoreUnsupportedError",
			err:      &OnlineRestoreUnsupportedError{ShardID: 5, Reason: "no shard restarter is configured for this host"},
			expected: "service: online restore of shard 5 not supported: no shard restarter is configured for this host — use the offline 'qrdbd start --restore-backup-id' boot flow instead",
		},
		{
			name: "OnlineRestoreRollbackError",
			err: &OnlineRestoreRollbackError{
				ShardID:    5,
				ImportErr:  errors.New("import failed"),
				RestartErr: errors.New("restart failed"),
			},
			expected: "service: online restore of shard 5 failed to import (import failed) AND failed to restart the shard afterward (restart failed) — the shard may be DOWN; operator intervention required",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.expected {
				t.Fatalf("expected %q, got %q", tt.expected, got)
			}
		})
	}
}

func TestShardSnapshotError_Unwrap(t *testing.T) {
	inner := errors.New("inner error")
	err := &ShardSnapshotError{Op: "export", ShardID: 1, Err: inner}
	if !errors.Is(err, inner) {
		t.Fatal("expected Unwrap to return inner error")
	}
}

func TestOnlineRestoreRollbackError_Unwrap(t *testing.T) {
	importErr := errors.New("import failed")
	restartErr := errors.New("restart failed")
	err := &OnlineRestoreRollbackError{ShardID: 1, ImportErr: importErr, RestartErr: restartErr}
	if !errors.Is(err, importErr) {
		t.Fatal("expected Unwrap to return the import error")
	}
	if errors.Is(err, restartErr) {
		t.Fatal("did not expect Unwrap to surface the restart error (available via the RestartErr field)")
	}
}

// standaloneNode is a standalone node double: a system store and one store
// per tenant, every write taken under a node-wide RW fence.
type standaloneNode struct {
	fence   sync.RWMutex
	mu      sync.Mutex
	system  storage.Storage
	tenants map[string]storage.Storage
	audit   string
}

func newStandaloneNode(t *testing.T, tenants ...string) *standaloneNode {
	t.Helper()
	n := &standaloneNode{system: memory.NewStorage(), tenants: map[string]storage.Storage{}, audit: filepath.Join(t.TempDir(), "audit.trail")}
	for _, id := range tenants {
		n.tenants[id] = memory.NewStorage()
	}
	return n
}

// dbPrefix places a database's keys under two prefixes, its records and its
// index entries, as the system store does.
func dbPrefix(db string) [][]byte { return [][]byte{[]byte(db + "/"), []byte("idx/" + db + "/")} }

func (n *standaloneNode) sources(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, u := range create {
		if u.Kind == BackupUnitTenant && n.tenants[u.TenantID] == nil {
			n.tenants[u.TenantID] = memory.NewStorage()
		}
	}
	// The tenants come in no order, and before the system unit: the order
	// is the provider's to give.
	out := make([]StandaloneUnitSource, 0, len(n.tenants)+1)
	for id, store := range n.tenants {
		out = append(out, tenantSource(id, store))
	}
	return append(out, StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitSystem, Databases: []string{"default", "second"}}, Store: n.system, DatabasePrefix: dbPrefix}), nil
}

func (n *standaloneNode) provider() *LocalUnitProvider {
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		n.fence.Lock()
		return n.fence.Unlock, nil
	})
	return NewLocalUnitProvider(fence, n.sources, n.audit)
}

// put writes one record to every named store under the fence's read side,
// as one node-wide write.
func (n *standaloneNode) put(t *testing.T, key, val string, stores ...storage.Storage) {
	t.Helper()
	n.fence.RLock()
	defer n.fence.RUnlock()
	for _, s := range stores {
		if err := s.Set([]byte(key), []byte(val)); err != nil {
			t.Errorf("Set: %v", err)
		}
	}
}

func dumpStore(t *testing.T, s storage.Storage) map[string]string {
	t.Helper()
	out := map[string]string{}
	it := s.NewIterator(&storage.IteratorOptions{})
	defer it.Close()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		out[string(it.Key())] = string(it.Value())
	}
	if err := it.Error(); err != nil {
		t.Fatalf("dump the store: %v", err)
	}
	return out
}

var errCaptureFault = errors.New("injected capture fault")

func tenantSource(id string, store storage.Storage) StandaloneUnitSource {
	return StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: id, Databases: []string{"default"}}, Store: store, DatabasePrefix: dbPrefix}
}

// faultReader is a store whose iterators end with iterErr and close with
// closeErr; closed counts the iterators closed.
type faultReader struct {
	storage.Storage
	iterErr, closeErr error
	closed            int
}

func (r *faultReader) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &faultIterator{Iterator: r.Storage.NewIterator(opts), r: r}
}

type faultIterator struct {
	storage.Iterator
	r *faultReader
}

func (it *faultIterator) Error() error { return errors.Join(it.Iterator.Error(), it.r.iterErr) }

func (it *faultIterator) Close() error {
	it.r.closed++
	return errors.Join(it.Iterator.Close(), it.r.closeErr)
}

// dumpedKeys decodes a store dump and returns its keys in the dump's order.
// It checks each value against the store's.
func dumpedKeys(t *testing.T, dump []byte, store storage.Storage) []string {
	t.Helper()
	want := dumpStore(t, store)
	keys := []string{}
	for r := bytes.NewReader(dump); r.Len() > 0; {
		key, err := readUvarintBytes(r)
		if err != nil {
			t.Fatalf("read a dumped key: %v", err)
		}
		val, err := readUvarintBytes(r)
		if err != nil {
			t.Fatalf("read the dumped value of %q: %v", key, err)
		}
		if string(val) != want[string(key)] {
			t.Errorf("dumped %q = %q, want %q", key, val, want[string(key)])
		}
		keys = append(keys, string(key))
	}
	return keys
}

func TestLocalUnitProvider_UnitsAndDumpFaults(t *testing.T) {
	ctx := context.Background()
	n := newStandaloneNode(t, "zeta", "acme", "mid")
	p := n.provider()
	units, err := p.Units(ctx)
	if err != nil {
		t.Fatalf("Units: %v", err)
	}
	names := make([]string, 0, len(units))
	for _, u := range units {
		names = append(names, u.Name())
	}
	if want := []string{"system", "tenant/acme", "tenant/mid", "tenant/zeta"}; !slices.Equal(names, want) {
		t.Errorf("Units = %v, want %v", names, want)
	}
	if want := []string{"default", "second"}; !slices.Equal(units[0].Databases, want) {
		t.Errorf("the system unit's databases = %v, want %v", units[0].Databases, want)
	}

	release, err := p.fence.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if n.fence.TryRLock() {
		t.Error("the acquired fence lets a write through")
	}
	release()
	n.put(t, "k", "v", n.system, n.tenants["acme"])

	p = NewLocalUnitProvider(p.fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return nil, errCaptureFault
	}, "")
	if units, err := p.Units(ctx); units != nil || !errors.Is(err, errCaptureFault) {
		t.Errorf("Units = %v, %v; want the sources fault", units, err)
	}

	// A dump whose context ends while it reads a unit stops there.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	whole := StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}}
	for name, tc := range map[string]struct {
		ctx  context.Context
		r    *faultReader
		want error
	}{
		"cancelled context": {cancelled, &faultReader{}, context.Canceled},
		"iterator fault":    {ctx, &faultReader{iterErr: errCaptureFault}, errCaptureFault},
		"close fault":       {ctx, &faultReader{closeErr: errCaptureFault}, errCaptureFault},
	} {
		tc.r.Storage = n.tenants["acme"]
		dump, err := dumpUnit(tc.ctx, tc.r, whole)
		if dump != nil || !errors.Is(err, tc.want) {
			t.Errorf("%s: dumpUnit = %x, %v; want %v", name, dump, err, tc.want)
		}
		if err != nil && !strings.Contains(err.Error(), "tenant/acme") {
			t.Errorf("%s: %q does not name the unit", name, err)
		}
		if tc.r.closed != 1 {
			t.Errorf("%s: %d iterators closed, want 1", name, tc.r.closed)
		}
	}
}

// TestDumpUnit_Scope checks which records a dump holds: each once, in key
// order, and none that belongs to another unit or an unselected database.
func TestDumpUnit_Scope(t *testing.T) {
	store := memory.NewStorage()
	for _, k := range []string{"a/1", "a/1/2", "a/sub/2", "ab/3", "b/4", "idx/a/5", "idx/b/6", "t/acme/7", "\xff\xff8"} {
		if err := store.Set([]byte(k), []byte("value of "+k)); err != nil {
			t.Fatal(err)
		}
	}
	for name, tc := range map[string]struct {
		databases []string
		exclude   [][]byte
		want      []string
	}{
		"whole unit":               {nil, nil, []string{"a/1", "a/1/2", "a/sub/2", "ab/3", "b/4", "idx/a/5", "idx/b/6", "t/acme/7", "\xff\xff8"}},
		"another unit's records":   {nil, [][]byte{[]byte("zz/"), []byte("t/acme/")}, []string{"a/1", "a/1/2", "a/sub/2", "ab/3", "b/4", "idx/a/5", "idx/b/6", "\xff\xff8"}},
		"one database":             {[]string{"a"}, nil, []string{"a/1", "a/1/2", "a/sub/2", "idx/a/5"}},
		"databases out of order":   {[]string{"b", "a"}, nil, []string{"a/1", "a/1/2", "a/sub/2", "b/4", "idx/a/5", "idx/b/6"}},
		"a database named twice":   {[]string{"b", "b"}, nil, []string{"b/4", "idx/b/6"}},
		"a prefix under another":   {[]string{"a/sub", "a"}, nil, []string{"a/1", "a/1/2", "a/sub/2", "idx/a/5"}},
		"two prefixes under one":   {[]string{"a/sub", "a/1", "a"}, nil, []string{"a/1", "a/1/2", "a/sub/2", "idx/a/5"}},
		"selected, partly another": {[]string{"a"}, [][]byte{[]byte("a/sub/")}, []string{"a/1", "a/1/2", "idx/a/5"}},
		"a prefix with no end":     {[]string{"\xff"}, nil, []string{"\xff\xff8"}},
	} {
		src := StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitSystem, Databases: tc.databases}, Store: store, Exclude: tc.exclude, DatabasePrefix: dbPrefix}
		if name == "a prefix with no end" {
			src.DatabasePrefix = func(db string) [][]byte { return [][]byte{[]byte(db)} }
		}
		dump, err := dumpUnit(context.Background(), src.Store, src)
		if err != nil {
			t.Errorf("%s: dumpUnit: %v", name, err)
			continue
		}
		if got := dumpedKeys(t, dump, store); !slices.Equal(got, tc.want) {
			t.Errorf("%s: dumped %q, want %q", name, got, tc.want)
		}
	}
}

// TestDumpUnit_RefusesAnUnknownScope checks that a selection the source
// cannot place is refused: a dump of it would miss records, or hold those of
// every other database.
func TestDumpUnit_RefusesAnUnknownScope(t *testing.T) {
	selected := BackupUnit{Kind: BackupUnitSystem, Databases: []string{"known", "lost"}}
	prefixes := func(lost ...[]byte) func(string) [][]byte {
		return func(db string) [][]byte {
			if db == "lost" {
				return lost
			}
			return dbPrefix(db)
		}
	}
	for name, tc := range map[string]struct {
		src  StandaloneUnitSource
		want string
	}{
		"no prefix function":      {StandaloneUnitSource{Unit: selected}, "unit system: it has no key prefixes"},
		"database without prefix": {StandaloneUnitSource{Unit: selected, DatabasePrefix: prefixes()}, `database "lost" has no key prefix`},
		"empty database prefix":   {StandaloneUnitSource{Unit: selected, DatabasePrefix: prefixes([]byte("lost/"), nil)}, `database "lost" has an empty key prefix`},
		"empty excluded prefix":   {StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitSystem}, Exclude: [][]byte{[]byte("t/"), {}}}, "empty excluded key prefix"},
	} {
		dump, err := dumpUnit(context.Background(), memory.NewStorage(), tc.src)
		if dump != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: dumpUnit = %x, %v; want an error with %q", name, dump, err, tc.want)
		}
	}
}

func TestSortUnits_SystemThenTenantsThenAudit(t *testing.T) {
	units := []BackupUnit{{Kind: backupUnitAudit}, {Kind: BackupUnitTenant, TenantID: "b"}, {Kind: BackupUnitTenant, TenantID: "a"}, {Kind: BackupUnitSystem}}
	sortUnits(units)
	names := make([]string, 0, len(units))
	for _, u := range units {
		names = append(names, u.Name())
	}
	if want := []string{"system", "tenant/a", "tenant/b", "audit"}; !slices.Equal(names, want) {
		t.Errorf("sortUnits = %v, want %v", names, want)
	}
}

func TestUnitParts_RoundTripAndRefuseMalformedEncodings(t *testing.T) {
	enc := encodeUnitParts([]byte("store"), nil, []byte("catalog"), []byte("vectors"))
	store, shard, catalog, vectors, err := decodeUnitParts(enc)
	if err != nil || string(store) != "store" || len(shard) != 0 || string(catalog) != "catalog" || string(vectors) != "vectors" {
		t.Fatalf("decodeUnitParts = %q, %q, %q, %q, %v", store, shard, catalog, vectors, err)
	}
	for name, tc := range map[string]struct {
		data []byte
		want string
	}{
		"empty":            {nil, "store part"},
		"length past data": {[]byte{0x05, 'a'}, "store part"},
		"missing shard":    {[]byte{0x01, 'a'}, "shard part"},
		"missing catalog":  {[]byte{0x00, 0x00}, "catalog part"},
		"missing vectors":  {[]byte{0x00, 0x00, 0x00}, "vector part"},
		"trailing bytes":   {append(bytes.Clone(enc), 0x00), "trailing bytes"},
	} {
		store, shard, catalog, vectors, err := decodeUnitParts(tc.data)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: decodeUnitParts(%x) = %v, want an error with %q", name, tc.data, err, tc.want)
		}
		if store != nil || shard != nil || catalog != nil || vectors != nil {
			t.Errorf("%s: a refused encoding gave parts %q, %q, %q, %q", name, store, shard, catalog, vectors)
		}
	}
}

func TestLocalUnitProvider_WithSerialSharesTheLock(t *testing.T) {
	n := newStandaloneNode(t)
	if a, b := n.provider(), n.provider(); a.serial == nil || a.serial == b.serial {
		t.Fatal("a new provider has no lock of its own")
	}
	var mu sync.Mutex
	p := n.provider()
	if got := p.WithSerial(&mu); got != p || p.serial != &mu {
		t.Fatal("WithSerial did not take the lock")
	}
}

// snapStore is a store whose snapshots are counted while open and fail as
// set: to open, to read or to close.
type snapStore struct {
	storage.Storage
	snapErr, iterErr, closeErr error
	open                       int
}

func (s *snapStore) Snapshot() (storage.Snapshot, error) {
	if s.snapErr != nil {
		return nil, s.snapErr
	}
	sn, err := s.Storage.Snapshot()
	if err != nil {
		return nil, err
	}
	s.open++
	return &countedSnapshot{Snapshot: sn, s: s}, nil
}

type countedSnapshot struct {
	storage.Snapshot
	s *snapStore
}

func (c *countedSnapshot) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &faultIterator{Iterator: c.Snapshot.NewIterator(opts), r: &faultReader{iterErr: c.s.iterErr}}
}

func (c *countedSnapshot) Close() error {
	c.s.open--
	return errors.Join(c.Snapshot.Close(), c.s.closeErr)
}

type unitSources = func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error)

func fixedSources(srcs ...StandaloneUnitSource) unitSources {
	return func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return srcs, nil }
}

// listedInTurn gives each call the next listing, and the last one again
// once they run out.
func listedInTurn(calls *int, listings ...[]StandaloneUnitSource) unitSources {
	return func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		srcs := listings[min(*calls, len(listings)-1)]
		*calls++
		return srcs, nil
	}
}

func TestLocalUnitProvider_CaptureFaults(t *testing.T) {
	ctx := context.Background()
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	acmeDB := func(dbs ...string) []BackupUnit {
		return []BackupUnit{{Kind: BackupUnitTenant, TenantID: "acme", Databases: dbs}}
	}
	trailFile := func(t *testing.T) string {
		file := filepath.Join(t.TempDir(), "audit.trail")
		if err := os.WriteFile(file, []byte("trail"), 0o600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	for name, tc := range map[string]struct {
		// first and second are the faults of the stores of tenants acme and
		// beta.
		first, second snapStore
		// sources, when set, replaces the listing of acme and beta.
		sources  func(acme, beta StandaloneUnitSource) unitSources
		fenceErr error
		audit    func(t *testing.T) string
		units    []BackupUnit
		want     error
		text     string
	}{
		"sources fail": {
			sources: func(_, _ StandaloneUnitSource) unitSources {
				return func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault }
			},
			want: errCaptureFault, text: "list the node's backup units: ",
		},
		"sources fail at the cut": {
			sources: func(acme, _ StandaloneUnitSource) unitSources {
				calls := 0
				return func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
					if calls++; calls > 1 {
						return nil, errCaptureFault
					}
					return []StandaloneUnitSource{acme}, nil
				}
			},
			want: errCaptureFault, text: "at the cut",
		},
		"unit gone at the cut": {
			sources: func(acme, beta StandaloneUnitSource) unitSources {
				return listedInTurn(new(int), []StandaloneUnitSource{acme, beta}, []StandaloneUnitSource{beta})
			},
			units: []BackupUnit{acme}, text: "holds no unit tenant/acme",
		},
		"node lists no unit": {
			sources: func(_, _ StandaloneUnitSource) unitSources { return fixedSources() },
			text:    "no unit to capture",
		},
		"unit listed twice": {
			sources: func(acme, _ StandaloneUnitSource) unitSources { return fixedSources(acme, acme) },
			text:    "lists unit tenant/acme twice",
		},
		"unit without a store": {
			sources: func(acme, _ StandaloneUnitSource) unitSources { return fixedSources(acme, tenantSource("bare", nil)) },
			text:    "unit tenant/bare has no store",
		},
		"empty request":    {units: []BackupUnit{}, text: "no unit to capture"},
		"unknown unit":     {units: []BackupUnit{acme, {Kind: BackupUnitTenant, TenantID: "nobody"}}, text: "holds no unit tenant/nobody"},
		"requested twice":  {units: []BackupUnit{acme, acme}, text: "unit tenant/acme is requested twice"},
		"unknown database": {units: acmeDB("default", "lost"), text: `unit tenant/acme holds no database "lost"`},
		"unplaced database": {
			sources: func(acme, _ StandaloneUnitSource) unitSources {
				acme.DatabasePrefix = nil
				return fixedSources(acme)
			},
			audit: trailFile, units: acmeDB("default"), text: "no key prefixes to select databases by",
		},
		"fence":          {fenceErr: errCaptureFault, want: errCaptureFault, text: "write fence"},
		"store snapshot": {second: snapStore{snapErr: errCaptureFault}, want: errCaptureFault, text: "unit tenant/beta: open its snapshot"},
		"store dump":     {first: snapStore{iterErr: errCaptureFault}, audit: trailFile, want: errCaptureFault, text: "unit tenant/acme: dump its records"},
		"snapshot close": {first: snapStore{closeErr: errCaptureFault}, want: errCaptureFault, text: "unit tenant/acme: close its snapshot"},
		"audit trail under a file": {
			audit: func(t *testing.T) string { return filepath.Join(trailFile(t), "audit.trail") },
			text:  "open the audit trail",
		},
		"audit trail not a file": {
			audit: func(t *testing.T) string { return t.TempDir() },
			text:  "is not a regular file",
		},
	} {
		t.Run(name, func(t *testing.T) {
			tc.first.Storage, tc.second.Storage = memory.NewStorage(), memory.NewStorage()
			first, second := tenantSource("acme", &tc.first), tenantSource("beta", &tc.second)
			sources := fixedSources(first, second)
			if tc.sources != nil {
				sources = tc.sources(first, second)
			}
			audit := ""
			if tc.audit != nil {
				audit = tc.audit(t)
			}
			held := 0
			p := NewLocalUnitProvider(BackupFenceFunc(func(context.Context) (func(), error) {
				if tc.fenceErr != nil {
					return nil, tc.fenceErr
				}
				held++
				return func() { held-- }, nil
			}), sources, audit)

			c, err := p.Capture(ctx, tc.units)
			if c != nil || err == nil || !strings.Contains(err.Error(), tc.text) {
				t.Fatalf("Capture = %v, %v; want an error with %q", c, err, tc.text)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("Capture error %v does not wrap its cause", err)
			}
			if held != 0 {
				t.Errorf("the failed capture left the fence held %d times", held)
			}
			if !p.serial.TryLock() {
				t.Error("the failed capture left the provider locked")
			}
			if tc.first.open != 0 || tc.second.open != 0 {
				t.Errorf("the failed capture left %d and %d snapshots open", tc.first.open, tc.second.open)
			}
		})
	}
}

// TestLocalUnitProvider_CaptureIsTheCut checks that a capture holds what the
// node held at the fence: the release itself writes to every store and to
// the trail, and replaces the trail file, before the capture reads them.
func TestLocalUnitProvider_CaptureIsTheCut(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		trail     bool
		units     []BackupUnit
		wantUnits []BackupUnit
		wantKeys  [][]string
	}{
		"whole node": {
			trail:     true,
			wantUnits: []BackupUnit{{Kind: BackupUnitSystem}, {Kind: BackupUnitTenant, TenantID: "acme"}, {Kind: BackupUnitTenant, TenantID: "zeta"}},
			wantKeys:  [][]string{{"default/1", "other/1", "second/1"}, {"default/1", "other/1", "second/1"}, {"default/1", "other/1", "second/1"}},
		},
		"named units, no trail": {
			units:     []BackupUnit{{Kind: BackupUnitTenant, TenantID: "zeta"}, {Kind: BackupUnitSystem, Databases: []string{"second"}}},
			wantUnits: []BackupUnit{{Kind: BackupUnitTenant, TenantID: "zeta"}, {Kind: BackupUnitSystem, Databases: []string{"second"}}},
			wantKeys:  [][]string{{"default/1", "other/1", "second/1"}, {"second/1"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			n := newStandaloneNode(t, "zeta", "acme")
			stores := []storage.Storage{n.system, n.tenants["zeta"], n.tenants["acme"]}
			for _, k := range []string{"default/1", "second/1", "other/1"} {
				n.put(t, k, "v", stores...)
			}
			const trail = "events before the cut"
			if tc.trail {
				if err := os.WriteFile(n.audit, []byte(trail), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			p := n.provider()
			fence := p.fence
			p.fence = BackupFenceFunc(func(ctx context.Context) (func(), error) {
				release, err := fence.Acquire(ctx)
				return func() {
					release()
					n.put(t, "default/1", "changed", stores...)
					n.put(t, "second/2", "late", stores...)
					next := n.audit + ".next"
					if err := os.WriteFile(next, []byte("EVENTS OF ANOTHER TRAIL FILE"), 0o600); err != nil {
						t.Error(err)
					}
					if err := os.Rename(next, n.audit); err != nil {
						t.Error(err)
					}
				}, err
			})

			c, err := p.Capture(ctx, tc.units)
			if err != nil {
				t.Fatalf("Capture: %v", err)
			}
			wantTrail := ""
			if tc.trail {
				wantTrail = trail
			}
			if string(c.Audit) != wantTrail || c.AuditOffset != int64(len(wantTrail)) {
				t.Errorf("captured trail = %q up to %d, want %q", c.Audit, c.AuditOffset, wantTrail)
			}
			if len(c.Units) != len(tc.wantUnits) {
				t.Fatalf("captured %d units, want %d", len(c.Units), len(tc.wantUnits))
			}
			atCut := memory.NewStorage()
			for _, k := range []string{"default/1", "second/1", "other/1"} {
				if err := atCut.Set([]byte(k), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}
			for i, u := range c.Units {
				want := tc.wantUnits[i]
				if u.Unit.Name() != want.Name() || !slices.Equal(u.Unit.Databases, want.Databases) {
					t.Errorf("unit %d = %s %v, want %s %v", i, u.Unit.Name(), u.Unit.Databases, want.Name(), want.Databases)
				}
				wantListed := []string{"default"}
				if want.Kind == BackupUnitSystem {
					wantListed = []string{"default", "second"}
				}
				if !slices.Equal(u.Listed, wantListed) {
					t.Errorf("%s: listed %v, want %v", want.Name(), u.Listed, wantListed)
				}
				store, shard, catalog, vectors, err := decodeUnitParts(u.Data)
				if err != nil || len(shard)+len(catalog)+len(vectors) != 0 {
					t.Fatalf("%s: decodeUnitParts = %q, %q, %q, %v; want only a store part", want.Name(), shard, catalog, vectors, err)
				}
				if got := dumpedKeys(t, store, atCut); !slices.Equal(got, tc.wantKeys[i]) {
					t.Errorf("%s: captured %q, want %q", want.Name(), got, tc.wantKeys[i])
				}
			}
		})
	}
}

// TestLocalUnitProvider_CaptureReadsTheSourcesAtTheCut checks that a capture
// reads the sources listed under the fence, not those listed before it: a
// tenant removed and created again has another store under the same name, and
// the system unit excludes the records of a tenant created since.
func TestLocalUnitProvider_CaptureReadsTheSourcesAtTheCut(t *testing.T) {
	stale, current, system := memory.NewStorage(), memory.NewStorage(), memory.NewStorage()
	for _, err := range []error{
		stale.Set([]byte("removed"), []byte("v")), current.Set([]byte("kept"), []byte("v")),
		system.Set([]byte("own"), []byte("v")), system.Set([]byte("t/new/secret"), []byte("v")),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	sys := StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitSystem}, Store: system}
	excluding := sys
	excluding.Exclude = [][]byte{[]byte("t/new/")}
	p := NewLocalUnitProvider(BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil }),
		listedInTurn(new(int), []StandaloneUnitSource{tenantSource("acme", stale), sys}, []StandaloneUnitSource{tenantSource("acme", current), excluding}), "")
	c, err := p.Capture(context.Background(), []BackupUnit{{Kind: BackupUnitTenant, TenantID: "acme"}, {Kind: BackupUnitSystem}})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	for i, want := range []struct {
		store storage.Storage
		keys  []string
	}{{current, []string{"kept"}}, {system, []string{"own"}}} {
		part, _, _, _, err := decodeUnitParts(c.Units[i].Data)
		if err != nil {
			t.Fatal(err)
		}
		if got := dumpedKeys(t, part, want.store); !slices.Equal(got, want.keys) {
			t.Errorf("%s: captured %q, want %q", c.Units[i].Unit.Name(), got, want.keys)
		}
	}
}

// A capture holds the mutex it shares with a restore from its first listing
// until its snapshots are open, and holds it no longer once it returns.
func TestLocalUnitProvider_CaptureHoldsSerialForTheWholeCut(t *testing.T) {
	var serial sync.Mutex
	var steps []string
	held := func(step string) {
		steps = append(steps, step)
		if serial.TryLock() {
			serial.Unlock()
			t.Errorf("%s: a restore could run during the cut", step)
		}
	}
	src := tenantSource("acme", memory.NewStorage())
	p := NewLocalUnitProvider(BackupFenceFunc(func(context.Context) (func(), error) {
		held("acquire the fence")
		return func() { held("release the fence") }, nil
	}), func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		held("list")
		return []StandaloneUnitSource{src}, nil
	}, "").WithSerial(&serial)
	if _, err := p.Capture(context.Background(), nil); err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if want := []string{"list", "acquire the fence", "list", "release the fence"}; !slices.Equal(steps, want) {
		t.Errorf("steps = %q, want %q", steps, want)
	}
	if !serial.TryLock() {
		t.Error("the capture still holds the mutex after it returned")
	}
}

// TestLocalUnitProvider_CaptureTakenAgainWhenTheUnitsChange checks the
// whole-node capture's membership: a tenant or database that appears before
// the fence has the capture taken again, a bounded number of times, and an
// order the node lists differently does not.
func TestLocalUnitProvider_CaptureTakenAgainWhenTheUnitsChange(t *testing.T) {
	tenant := func(id string, dbs ...string) StandaloneUnitSource {
		src := tenantSource(id, memory.NewStorage())
		src.Unit.Databases = dbs
		return src
	}
	a, b := tenant("a", "x", "y"), tenant("b", "x")
	one, two := []StandaloneUnitSource{a}, []StandaloneUnitSource{a, b}
	for name, tc := range map[string]struct {
		listings  [][]StandaloneUnitSource
		wantCalls int
		wantUnits int // 0: refused
	}{
		"unchanged":           {[][]StandaloneUnitSource{two}, 2, 2},
		"another order":       {[][]StandaloneUnitSource{two, {b, tenant("a", "y", "x")}}, 2, 2},
		"a tenant created":    {[][]StandaloneUnitSource{one, two}, 4, 2},
		"a database created":  {[][]StandaloneUnitSource{one, {tenant("a", "x", "y", "z")}}, 4, 1},
		"settles at the last": {[][]StandaloneUnitSource{one, two, one, two, one, one}, 6, 1},
		"never settles":       {[][]StandaloneUnitSource{one, two, one, two, one, two}, 6, 0},
	} {
		calls, held := 0, 0
		fence := BackupFenceFunc(func(context.Context) (func(), error) {
			held++
			return func() { held-- }, nil
		})
		c, err := NewLocalUnitProvider(fence, listedInTurn(&calls, tc.listings...), "").Capture(context.Background(), nil)
		if calls != tc.wantCalls || held != 0 {
			t.Errorf("%s: listed %d times with the fence held %d times after, want %d and 0", name, calls, held, tc.wantCalls)
		}
		if tc.wantUnits == 0 {
			var ce *BackupCreateError
			if c != nil || !errors.As(err, &ce) || !errors.Is(err, errUnitsChanged) {
				t.Errorf("%s: Capture = %v, %v; want the changing units refused", name, c, err)
			}
			continue
		}
		if err != nil || len(c.Units) != tc.wantUnits {
			t.Errorf("%s: Capture = %v, %v; want %d units", name, c, err, tc.wantUnits)
		}
	}
}

// TestCaptureCut_ReadRefusesAShortTrail checks that a trail cut short after
// its offset was recorded fails the capture, and that a trail file already
// closed is reported.
func TestCaptureCut_ReadRefusesAShortTrail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.trail")
	if err := os.WriteFile(path, []byte("trail"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, size, err := openTrail(path)
	if err != nil || size != 5 {
		t.Fatalf("openTrail = %d, %v; want 5 bytes", size, err)
	}
	c := &captureCut{trail: f, offset: size}
	if err := os.Truncate(path, 2); err != nil {
		t.Fatal(err)
	}
	if out, err := c.read(context.Background()); out != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("read = %v, %v; want the short trail refused", out, err)
	}
	if err := c.close(); err != nil {
		t.Errorf("close: %v", err)
	}
	if err := c.close(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("a second close = %v; want the closed trail reported, as the first close closed it", err)
	}
}

// mapSink is a BackupSink double shared by two services, so a backup taken
// on one node can be restored on another.
type mapSink struct {
	mu     sync.Mutex
	infos  map[string]BackupInfo
	shards map[string]map[uint64][]byte
	envs   map[string]*BackupEnvelope
}

func newMapSink() *mapSink {
	return &mapSink{infos: map[string]BackupInfo{}, shards: map[string]map[uint64][]byte{}, envs: map[string]*BackupEnvelope{}}
}

func (m *mapSink) Write(_ context.Context, info BackupInfo, shards map[uint64][]byte, env *BackupEnvelope) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.infos[info.ID], m.shards[info.ID], m.envs[info.ID] = info, shards, env
	return nil
}

func (m *mapSink) ReadInfo(_ context.Context, id string) (*BackupInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	info, ok := m.infos[id]
	if !ok {
		return nil, &BackupNotFoundError{ID: id}
	}
	return &info, nil
}

func (m *mapSink) ReadShards(_ context.Context, id string) (map[uint64][]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.shards[id], nil
}

func (m *mapSink) ReadEnvelope(_ context.Context, id string) (*BackupEnvelope, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.envs[id], nil
}

func (m *mapSink) List(context.Context) ([]BackupInfo, error) { return nil, nil }
func (m *mapSink) Delete(context.Context, string) error       { return nil }

// failingSink stores nothing: every write fails.
type failingSink struct{ *mapSink }

func (failingSink) Write(context.Context, BackupInfo, map[uint64][]byte, *BackupEnvelope) error {
	return errCaptureFault
}

// oneShardProvider is a raft ShardSnapshotProvider double with one shard.
type oneShardProvider struct{ data []byte }

func (p *oneShardProvider) AvailableShards(context.Context) ([]uint64, error) {
	return []uint64{1}, nil
}

func (p *oneShardProvider) SnapshotShard(context.Context, uint64) ([]byte, error) {
	return p.data, nil
}

func (p *oneShardProvider) RestoreShard(_ context.Context, _ uint64, data []byte) error {
	p.data = data
	return nil
}

// captureFunc is a StandaloneUnitProvider that only captures: it lists no
// unit and restores none.
type captureFunc func(ctx context.Context, units []BackupUnit) (*StandaloneCapture, error)

func (captureFunc) Units(context.Context) ([]BackupUnit, error) { return nil, nil }

func (f captureFunc) Capture(ctx context.Context, units []BackupUnit) (*StandaloneCapture, error) {
	return f(ctx, units)
}

func (captureFunc) RestoreUnit(context.Context, BackupUnit, []byte) error { return errCaptureFault }

func (captureFunc) CheckRestoreTargets(context.Context, []BackupUnit, bool) error {
	return errCaptureFault
}

func (captureFunc) RestoreAudit(context.Context, []byte) error { return errCaptureFault }

// failingWrap is a keywrap provider that hands a key back as it is, and
// fails from the wrap numbered failFrom on.
type failingWrap struct{ calls, failFrom int }

func (*failingWrap) ProviderID() string { return "failing" }

func (w *failingWrap) Wrap(_ context.Context, _ string, dek []byte) ([]byte, error) {
	if w.calls++; w.calls >= w.failFrom {
		return nil, errCaptureFault
	}
	return bytes.Clone(dek), nil
}

func (*failingWrap) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	return bytes.Clone(wrapped), nil
}

func standaloneOpts(t *testing.T) BackupOptions {
	t.Helper()
	return BackupOptions{Destination: "local", KeyRef: writeTestKeyFile(t, 41)}
}

// newStandaloneService is the backup service of node n, over sink when it is
// not nil.
func newStandaloneService(t *testing.T, n *standaloneNode, sink BackupSink) *BackupService {
	t.Helper()
	if sink == nil {
		return newUnitsService(t, n.provider())
	}
	return newUnitsService(t, n.provider(), WithBackupSink(sink))
}

// newUnitsService is a standalone node's backup service over units.
func newUnitsService(t *testing.T, units StandaloneUnitProvider, opts ...BackupServiceOption) *BackupService {
	t.Helper()
	return mustNewBackupService(t, nil, append([]BackupServiceOption{WithStandaloneUnits(units)}, opts...)...).(*BackupService)
}

// openStandaloneBackup authenticates backup id's manifest and decrypts every
// unit it names, by unit name: a tenant's under the unit's own key, which
// the backup's key must not stand in for, and the others under the backup's.
func openStandaloneBackup(t *testing.T, svc *BackupService, id string) (*backupManifest, map[string][]byte) {
	t.Helper()
	ctx := context.Background()
	entry, err := svc.loadEntry(ctx, id)
	if err != nil {
		t.Fatalf("loadEntry: %v", err)
	}
	backupGCM, manifest, err := svc.resolveManifest(ctx, entry, "")
	if err != nil {
		t.Fatalf("resolveManifest: %v", err)
	}
	if len(manifest.Units) != len(entry.shards) || len(manifest.Shards) != len(entry.shards) {
		t.Fatalf("the manifest names %d units and %d artifacts, the backup holds %d", len(manifest.Units), len(manifest.Shards), len(entry.shards))
	}
	provider, err := keywrap.Lookup(svc.keyWrapRegistry(), manifest.ProviderID)
	if err != nil {
		t.Fatalf("keywrap.Lookup: %v", err)
	}
	out := map[string][]byte{}
	for i, u := range manifest.Units {
		name := BackupUnit{Kind: u.Kind, TenantID: u.TenantID}.Name()
		stored := entry.shards[u.Artifact]
		if digest := shardDigest(stored); u.Digest != digest || manifest.Shards[i] != (backupManifestShard{ShardID: u.Artifact, Digest: digest}) {
			t.Errorf("unit %s: the manifest's digests do not match its artifact", name)
		}
		aad := buildShardAAD(id, entry.info.Destination, u.Artifact, entry.envelope.FormatVersion)
		gcm := backupGCM
		if isTenant := u.Kind == BackupUnitTenant; isTenant != (len(u.WrappedDEK) > 0) {
			t.Fatalf("unit %s: wrapped key of %d bytes; want one for a tenant's unit only", name, len(u.WrappedDEK))
		} else if isTenant {
			if _, err := decryptShard(backupGCM, aad, stored); err == nil {
				t.Errorf("unit %s opens under the backup's key", name)
			}
			dek, err := provider.Unwrap(ctx, manifest.KeyRef, u.WrappedDEK)
			if err != nil {
				t.Fatalf("unit %s: unwrap its key: %v", name, err)
			}
			if gcm, err = newShardGCM(dek); err != nil {
				t.Fatal(err)
			}
		}
		data, err := decryptShard(gcm, aad, stored)
		if err != nil {
			t.Fatalf("unit %s: decrypt it: %v", name, err)
		}
		if _, dup := out[name]; dup {
			t.Errorf("unit %s is in the backup twice", name)
		}
		out[name] = data
	}
	return manifest, out
}

// unitRecords is the records of a unit's store part.
func unitRecords(t *testing.T, unit []byte) map[string]string {
	t.Helper()
	storePart, _, _, _, err := decodeUnitParts(unit)
	if err != nil {
		t.Fatalf("decodeUnitParts: %v", err)
	}
	out := map[string]string{}
	for r := bytes.NewReader(storePart); r.Len() > 0; {
		key, err := readUvarintBytes(r)
		if err != nil {
			t.Fatalf("read a record's key: %v", err)
		}
		val, err := readUvarintBytes(r)
		if err != nil {
			t.Fatalf("read the value of %q: %v", key, err)
		}
		out[string(key)] = string(val)
	}
	return out
}

func TestStandaloneBackup_ConsistentPointUnderWriters(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme", "globex")
	svc := newStandaloneService(t, src, nil)
	stores := []storage.Storage{src.system, src.tenants["acme"], src.tenants["globex"]}

	stop := make(chan struct{})
	started := make(chan struct{})
	done := make(chan int)
	go func() {
		i := 0
		for ; ; i++ {
			select {
			case <-stop:
				done <- i
				return
			default:
			}
			src.put(t, fmt.Sprintf("default/k%06d", i), fmt.Sprintf("v%d", i), stores...)
			if i == 50 {
				close(started)
			}
		}
	}()
	<-started
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	close(stop)
	written := <-done
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	_, units := openStandaloneBackup(t, svc, info.ID)
	sys := unitRecords(t, units["system"])
	if len(sys) < 51 || len(sys) > written {
		t.Fatalf("the backup holds %d records, want the 51 written before it and at most the %d ever written", len(sys), written)
	}
	for i := range len(sys) {
		if k := fmt.Sprintf("default/k%06d", i); sys[k] != fmt.Sprintf("v%d", i) {
			t.Fatalf("the system unit is not a prefix of the acknowledged writes at %s", k)
		}
	}
	for _, name := range []string{"tenant/acme", "tenant/globex"} {
		if got := unitRecords(t, units[name]); !maps.Equal(got, sys) {
			t.Errorf("%s holds %d records, system %d: not one consistent point", name, len(got), len(sys))
		}
	}
	if len(units) != 3 {
		t.Errorf("the backup holds %d units, want 3: the node has no audit trail", len(units))
	}

	dst := newStandaloneNode(t)
	dsvc := newStandaloneService(t, dst, nil)
	dsvc.backups = svc.backups
	if _, err := dsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, ValidateFirst: true}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	for name, store := range map[string]storage.Storage{"system": dst.system, "acme": dst.tenants["acme"], "globex": dst.tenants["globex"]} {
		if got := dumpStore(t, store); !maps.Equal(got, sys) {
			t.Errorf("%s holds %d records once restored, the backup %d", name, len(got), len(sys))
		}
	}
}

func TestStandaloneBackup_TenantDEKIsolation(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/a", "secret-a", src.tenants["acme"])
	src.put(t, "default/b", "secret-b", src.tenants["globex"])
	svc := newStandaloneService(t, src, nil)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	entry, err := svc.loadEntry(ctx, info.ID)
	if err != nil {
		t.Fatalf("loadEntry: %v", err)
	}
	_, manifest, err := svc.resolveManifest(ctx, entry, "")
	if err != nil {
		t.Fatalf("resolveManifest: %v", err)
	}
	var a, b backupManifestUnit
	for _, mu := range manifest.Units {
		switch mu.TenantID {
		case "acme":
			a = mu
		case "globex":
			b = mu
		}
	}
	if bytes.Equal(a.WrappedDEK, b.WrappedDEK) || len(a.WrappedDEK) == 0 {
		t.Fatal("tenant units must carry distinct wrapped DEKs")
	}
	aEntry := *entry
	env := *entry.envelope
	env.WrappedDEK = a.WrappedDEK
	aEntry.envelope = &env
	aGCM, err := svc.resolveDEK(ctx, &aEntry, "")
	if err != nil {
		t.Fatalf("unwrap tenant A DEK: %v", err)
	}
	aad := buildShardAAD(info.ID, info.Destination, b.Artifact, envelopeFormatVersion)
	if _, err := decryptShard(aGCM, aad, entry.shards[b.Artifact]); err == nil {
		t.Fatal("tenant B's unit opened under tenant A's DEK")
	}
	aad = buildShardAAD(info.ID, info.Destination, a.Artifact, envelopeFormatVersion)
	if _, err := decryptShard(aGCM, aad, entry.shards[a.Artifact]); err != nil {
		t.Fatalf("tenant A's unit does not open under its own DEK: %v", err)
	}
}

func TestStandaloneBackup_TamperedUnitRefusedBeforeImport(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	svc := newStandaloneService(t, src, sink)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	last := uint64(len(sink.shards[info.ID]) - 1)
	sink.shards[info.ID][last][0] ^= 0xff

	dst := newStandaloneNode(t)
	_, err = newStandaloneService(t, dst, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID})
	var vf *BackupVerificationFailedError
	if !errors.As(err, &vf) {
		t.Fatalf("RestoreBackup = %v, want *BackupVerificationFailedError", err)
	}
	if len(dumpStore(t, dst.system)) != 0 || len(dst.tenants) != 0 {
		t.Fatal("a unit was imported before every unit verified")
	}

	// The artifact is put back before the manifest is tampered with, so the
	// refusal below is the manifest's own.
	sink.shards[info.ID][last][0] ^= 0xff
	sink.envs[info.ID].SealedManifest[0] ^= 0xff
	dst = newStandaloneNode(t)
	_, err = newStandaloneService(t, dst, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID})
	var mi *BackupManifestInvalidError
	if !errors.As(err, &mi) {
		t.Fatalf("RestoreBackup of a tampered manifest = %v, want *BackupManifestInvalidError", err)
	}
	if len(dumpStore(t, dst.system)) != 0 || len(dst.tenants) != 0 {
		t.Fatal("a unit was imported under a tampered manifest")
	}

	sink.envs[info.ID].SealedManifest[0] ^= 0xff
	dst = newStandaloneNode(t)
	if _, err := newStandaloneService(t, dst, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("RestoreBackup of the repaired backup: %v", err)
	}
}

// TestStandaloneBackup_VerifyAuthenticatesManifest: the stored checksum
// covers only the unit artifacts, so VerifyBackup on a standalone node
// must also open the sealed manifest under the wrapped DEK and check
// every unit digest; a backup whose wrapped key or manifest alone is
// corrupted is not valid.
func TestStandaloneBackup_VerifyAuthenticatesManifest(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	svc := newStandaloneService(t, src, sink)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if vr, err := svc.VerifyBackup(ctx, info.ID); err != nil || !vr.Valid {
		t.Fatalf("intact VerifyBackup = %+v, %v; want valid", vr, err)
	}

	env := sink.envs[info.ID]
	for name, field := range map[string][]byte{"wrapped DEK": env.WrappedDEK, "sealed manifest": env.SealedManifest} {
		field[len(field)/2] ^= 0xff
		vr, err := svc.VerifyBackup(ctx, info.ID)
		if err != nil {
			t.Fatalf("%s: VerifyBackup: %v", name, err)
		}
		if vr.Valid || len(vr.Errors) == 0 {
			t.Fatalf("%s corrupted: VerifyBackup = %+v, want invalid with a reason", name, vr)
		}
		if !vr.ChecksumMatch {
			t.Fatalf("%s corrupted: the artifact checksum should still match", name)
		}
		field[len(field)/2] ^= 0xff
	}
	if vr, err := svc.VerifyBackup(ctx, info.ID); err != nil || !vr.Valid {
		t.Fatalf("restored VerifyBackup = %+v, %v; want valid", vr, err)
	}
}

// TestStandaloneBackup_RunModeMismatchBothWays: neither run mode restores
// the other's backup.
func TestStandaloneBackup_RunModeMismatchBothWays(t *testing.T) {
	ctx := context.Background()
	sink := newMapSink()
	node := newStandaloneNode(t)
	node.put(t, "default/x", "1", node.system)
	standalone := newStandaloneService(t, node, sink)
	shards := &oneShardProvider{data: []byte("shard")}
	raft := mustNewBackupService(t, shards, WithBackupSink(sink)).(*BackupService)

	sInfo, err := standalone.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("standalone CreateBackup: %v", err)
	}
	rInfo, err := raft.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("raft CreateBackup: %v", err)
	}

	var mm *BackupRunModeMismatchError
	if _, err := raft.RestoreBackup(ctx, RestoreOptions{BackupID: sInfo.ID}); !errors.As(err, &mm) || *mm != (BackupRunModeMismatchError{sInfo.ID, BackupRunModeStandalone, BackupRunModeRaft}) {
		t.Fatalf("raft restore of a standalone backup = %v, want a run mode mismatch", err)
	}
	if want := "service: backup " + sInfo.ID + " was taken in mode standalone and cannot be restored on a node in mode raft"; mm.Error() != want {
		t.Errorf("Error() = %q, want %q", mm.Error(), want)
	}
	if string(shards.data) != "shard" {
		t.Fatalf("the refused restore imported %q", shards.data)
	}
	// The offline raft boot restore reads shards through DecryptBackupShard:
	// a standalone backup is refused there too, whether or not it has an
	// artifact of the shard's number.
	for _, shardID := range []uint64{0, 1} {
		mm = nil
		if data, err := raft.DecryptBackupShard(ctx, sInfo.ID, shardID, "", false); data != nil || !errors.As(err, &mm) {
			t.Fatalf("offline raft decrypt of a standalone backup's artifact %d = %d bytes, %v; want a run mode mismatch", shardID, len(data), err)
		}
	}
	if data, err := raft.DecryptBackupShard(ctx, rInfo.ID, 1, "", false); err != nil || string(data) != "shard" {
		t.Fatalf("offline raft decrypt of a raft backup = %q, %v; want the shard", data, err)
	}
	if _, err := raft.RestoreBackup(ctx, RestoreOptions{BackupID: rInfo.ID}); err != nil {
		t.Fatalf("raft restore of a raft backup: %v", err)
	}
	// Online too, a full restore of a raft backup names the mode mismatch,
	// not the boot-only rule: no selection makes it restorable here.
	for _, online := range []bool{false, true} {
		mm = nil
		if _, err := standalone.RestoreBackup(ctx, RestoreOptions{BackupID: rInfo.ID, Online: online}); !errors.As(err, &mm) || *mm != (BackupRunModeMismatchError{rInfo.ID, BackupRunModeRaft, BackupRunModeStandalone}) {
			t.Fatalf("standalone restore of a raft backup (online %t) = %v, want a run mode mismatch", online, err)
		}
	}
}

// TestStandaloneBackup_RaftNodeVerifyAuthenticatesManifest: a raft node
// asked to verify a standalone backup opens its sealed manifest too, so a
// corrupted manifest is invalid there as it is on a standalone node, and an
// intact one is valid.
func TestStandaloneBackup_RaftNodeVerifyAuthenticatesManifest(t *testing.T) {
	ctx := context.Background()
	sink := newMapSink()
	node := newStandaloneNode(t)
	node.put(t, "default/x", "1", node.system)
	standalone := newStandaloneService(t, node, sink)
	raft := mustNewBackupService(t, &oneShardProvider{data: []byte("shard")}, WithBackupSink(sink))
	info, err := standalone.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("standalone CreateBackup: %v", err)
	}
	if vr, err := raft.VerifyBackup(ctx, info.ID); err != nil || !vr.Valid {
		t.Fatalf("raft VerifyBackup of an intact standalone backup = %+v, %v; want valid", vr, err)
	}
	manifest := sink.envs[info.ID].SealedManifest
	manifest[len(manifest)/2] ^= 0xff
	vr, err := raft.VerifyBackup(ctx, info.ID)
	if err != nil {
		t.Fatalf("raft VerifyBackup: %v", err)
	}
	if vr.Valid || !vr.ChecksumMatch || len(vr.Errors) == 0 {
		t.Fatalf("raft VerifyBackup of a corrupted standalone manifest = %+v; want invalid with a reason, checksum matching", vr)
	}
}

// TestStandaloneBackup_SelectionRefusals: a selection the node's run mode or
// its units do not have is refused.
func TestStandaloneBackup_SelectionRefusals(t *testing.T) {
	ctx := context.Background()
	node := newStandaloneNode(t, "acme")
	svc := newStandaloneService(t, node, nil)
	var encReq *BackupEncryptionRequiredError
	if _, err := svc.CreateBackup(ctx, BackupOptions{Destination: "local", Encryption: EncryptionNone}); !errors.As(err, &encReq) {
		t.Fatalf("Encryption none = %v, want *BackupEncryptionRequiredError", err)
	}
	if _, err := svc.CreateBackup(ctx, BackupOptions{Destination: "local"}); !errors.As(err, &encReq) {
		t.Fatalf("no key = %v, want *BackupEncryptionRequiredError", err)
	}
	var addr *BackupAddressingModeError
	opts := standaloneOpts(t)
	opts.ShardIDs = []uint64{1}
	if _, err := svc.CreateBackup(ctx, opts); !errors.As(err, &addr) || addr.Mode != BackupRunModeStandalone {
		t.Fatalf("ShardIDs on standalone = %v, want addressing error", err)
	}
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: "x", TargetShards: []uint64{1}}); !errors.As(err, &addr) {
		t.Fatalf("TargetShards on standalone = %v, want addressing error", err)
	}
	var nf *BackupUnitNotFoundError
	opts = standaloneOpts(t)
	opts.Tenants = []string{"nobody"}
	if _, err := svc.CreateBackup(ctx, opts); !errors.As(err, &nf) {
		t.Fatalf("unknown tenant = %v, want *BackupUnitNotFoundError", err)
	}

	raft := mustNewBackupService(t, &oneShardProvider{data: []byte("s")})
	opts = standaloneOpts(t)
	opts.Tenants = []string{"acme"}
	if _, err := raft.CreateBackup(ctx, opts); !errors.As(err, &addr) || addr.Mode != BackupRunModeRaft {
		t.Fatalf("Tenants on raft = %v, want addressing error", err)
	}
	if _, err := raft.RestoreBackup(ctx, RestoreOptions{BackupID: "x", Databases: []string{"d"}}); !errors.As(err, &addr) {
		t.Fatalf("Databases on raft = %v, want addressing error", err)
	}
}

func TestStandaloneBackup_FullAndSelectiveRestore(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/s1", "sys", src.system)
	src.put(t, "second/s2", "sys2", src.system)
	src.put(t, "idx/second/i2", "sys2-index", src.system)
	// A key outside every database: a full backup and restore carry the
	// whole unit, not only its databases' prefixes.
	src.put(t, "catalog/users/u1", "user", src.system)
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	src.put(t, "default/g1", "globex", src.tenants["globex"])
	trail := []byte("record-1\nrecord-2\n")
	if err := os.WriteFile(src.audit, trail, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	sink := newMapSink()
	info, err := newStandaloneService(t, src, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	// Records after the fence point are not in the backup.
	if err := os.WriteFile(src.audit, append(trail, "late\n"...), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	full := newStandaloneNode(t)
	fsvc := newStandaloneService(t, full, sink)
	if _, err := fsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("full RestoreBackup: %v", err)
	}
	assertSameStore(t, "system", src.system, full.system)
	for _, id := range []string{"acme", "globex"} {
		assertSameStore(t, id, src.tenants[id], full.tenants[id])
	}
	got, err := os.ReadFile(full.audit)
	if err != nil || !bytes.Equal(got, trail) {
		t.Fatalf("audit trail = %q, %v; want the captured prefix %q", got, err, trail)
	}

	var notEmpty *RestoreTargetNotEmptyError
	if _, err := fsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); !errors.As(err, &notEmpty) {
		t.Fatalf("restore onto a non-empty unit = %v, want *RestoreTargetNotEmptyError", err)
	}

	sel := newStandaloneNode(t)
	if _, err := newStandaloneService(t, sel, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("selective RestoreBackup: %v", err)
	}
	assertSameStore(t, "acme", src.tenants["acme"], sel.tenants["acme"])
	if _, ok := sel.tenants["globex"]; ok || len(dumpStore(t, sel.system)) != 0 {
		t.Fatal("a selective restore of one tenant imported another unit")
	}
	if _, err := os.Stat(sel.audit); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a selective restore wrote the audit trail")
	}

	db := newStandaloneNode(t)
	if _, err := newStandaloneService(t, db, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Databases: []string{"second"}}); err != nil {
		t.Fatalf("database RestoreBackup: %v", err)
	}
	if got := dumpStore(t, db.system); len(got) != 2 || got["second/s2"] != "sys2" || got["idx/second/i2"] != "sys2-index" {
		t.Fatalf("database restore = %v, want only second/s2 and idx/second/i2", got)
	}
}

// TestStandaloneBackup_FullBackupHoldsTheUnitsAtTheFence creates a tenant
// after the backup lists the node's units but before its fence: the whole
// node backup holds the units at the cut, the new tenant's and its databases
// among them, and the audit trail up to the cut, so a full restore brings
// the tenant back.
func TestStandaloneBackup_FullBackupHoldsTheUnitsAtTheFence(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/s1", "sys", src.system)
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	if err := os.WriteFile(src.audit, []byte("trail"), 0o600); err != nil {
		t.Fatal(err)
	}
	created := false
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		if !created {
			created = true
			late := memory.NewStorage()
			src.put(t, "default/l1", "late", late)
			src.mu.Lock()
			src.tenants["late"] = late
			src.mu.Unlock()
		}
		src.fence.Lock()
		return src.fence.Unlock, nil
	})
	sink := newMapSink()
	svc := newUnitsService(t, NewLocalUnitProvider(fence, src.sources, src.audit), WithBackupSink(sink))
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	// Another service over the same sink reads it: the backup is whole in
	// the repository, not only in the memory of the node that took it.
	reader := newStandaloneService(t, newStandaloneNode(t), sink)
	manifest, units := openStandaloneBackup(t, reader, info.ID)
	if manifest.RunMode != BackupRunModeStandalone || !manifest.WholeNode || manifest.AuditOffset != 5 {
		t.Errorf("manifest = mode %q, whole node %t, audit offset %d; want standalone, true, 5", manifest.RunMode, manifest.WholeNode, manifest.AuditOffset)
	}
	var names []string
	for _, u := range manifest.Units {
		names = append(names, BackupUnit{Kind: u.Kind, TenantID: u.TenantID}.Name()+" "+strings.Join(u.Databases, ","))
	}
	if want := []string{"system default,second", "tenant/acme default", "tenant/late default", "audit "}; !slices.Equal(names, want) {
		t.Errorf("the manifest's units = %q, want %q", names, want)
	}
	for name, store := range map[string]storage.Storage{"system": src.system, "tenant/acme": src.tenants["acme"], "tenant/late": src.tenants["late"]} {
		if got, want := unitRecords(t, units[name]), dumpStore(t, store); !maps.Equal(got, want) {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	if got := string(units["audit"]); got != "trail" {
		t.Errorf("the audit unit = %q, want the trail", got)
	}
	if bytes.Equal(manifest.Units[1].WrappedDEK, manifest.Units[2].WrappedDEK) {
		t.Error("two tenants' units share one key")
	}
	if info.Status != BackupStatusComplete || info.Encryption != EncryptionAES256 || info.ShardCount != 4 {
		t.Errorf("info = %+v; want a complete aes256 backup of 4 artifacts", info)
	}
	if vr, err := reader.VerifyBackup(ctx, info.ID); err != nil || !vr.Valid {
		t.Errorf("VerifyBackup = %+v, %v; want valid", vr, err)
	}

	full := newStandaloneNode(t)
	fsvc := newStandaloneService(t, full, sink)
	if _, err := fsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("full RestoreBackup: %v", err)
	}
	if full.tenants["late"] == nil {
		t.Fatal("the tenant created before the fence is not in the full backup")
	}
	for _, id := range []string{"acme", "late"} {
		assertSameStore(t, id, src.tenants[id], full.tenants[id])
	}
	assertSameStore(t, "system", src.system, full.system)

	sel := newStandaloneNode(t)
	if _, err := newStandaloneService(t, sel, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"late"}, Databases: []string{"default"}}); err != nil {
		t.Fatalf("database RestoreBackup of the late tenant: %v", err)
	}
	assertSameStore(t, "late", src.tenants["late"], sel.tenants["late"])
}

// TestStandaloneBackup_RestoreByPart: a boot restore imports the audit
// trail, the system unit and the tenant units at three points of the boot;
// each part imports only itself, and together they equal a full restore.
func TestStandaloneBackup_RestoreByPart(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/s1", "sys", src.system)
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	trail := []byte("record-1\n")
	if err := os.WriteFile(src.audit, trail, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	sink := newMapSink()
	info, err := newStandaloneService(t, src, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst := newStandaloneNode(t)
	svc := newStandaloneService(t, dst, sink)
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: RestorePartAudit}); err != nil {
		t.Fatalf("audit part: %v", err)
	}
	if got, err := os.ReadFile(dst.audit); err != nil || !bytes.Equal(got, trail) {
		t.Fatalf("audit trail = %q, %v; want %q", got, err, trail)
	}
	if len(dumpStore(t, dst.system)) != 0 || len(dst.tenants) != 0 {
		t.Fatal("the audit part imported a unit")
	}
	// The node writes its own boot records after the restored prefix; the
	// unit parts no longer look at the trail.
	if err := os.WriteFile(dst.audit, append(trail, "boot\n"...), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: RestorePartSystem}); err != nil {
		t.Fatalf("system part: %v", err)
	}
	assertSameStore(t, "system", src.system, dst.system)
	if len(dst.tenants) != 0 {
		t.Fatal("the system part imported a tenant unit")
	}
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: RestorePartTenants}); err != nil {
		t.Fatalf("tenant part: %v", err)
	}
	assertSameStore(t, "acme", src.tenants["acme"], dst.tenants["acme"])

	var notEmpty *RestoreTargetNotEmptyError
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: RestorePartAudit}); !errors.As(err, &notEmpty) {
		t.Fatalf("audit part onto a written trail = %v; want *RestoreTargetNotEmptyError", err)
	}
}

// TestStandaloneBackup_FullRestoreChecksEveryUnitFirst: a full restore onto
// a node where only a later unit holds data is refused before the first
// import, so neither the audit trail nor the earlier units are written.
func TestStandaloneBackup_FullRestoreChecksEveryUnitFirst(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/s1", "sys", src.system)
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	src.put(t, "default/g1", "globex", src.tenants["globex"])
	if err := os.WriteFile(src.audit, []byte("record-1\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	sink := newMapSink()
	info, err := newStandaloneService(t, src, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst := newStandaloneNode(t, "globex")
	dst.put(t, "default/g0", "already", dst.tenants["globex"])
	_, err = newStandaloneService(t, dst, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID})
	var notEmpty *RestoreTargetNotEmptyError
	if !errors.As(err, &notEmpty) || notEmpty.Unit != (BackupUnit{Kind: BackupUnitTenant, TenantID: "globex"}).Name() {
		t.Fatalf("full restore onto a node with a non-empty globex = %v, want *RestoreTargetNotEmptyError for globex", err)
	}
	if got := dumpStore(t, dst.system); len(got) != 0 {
		t.Fatalf("system unit = %v after a refused restore, want empty", got)
	}
	if _, ok := dst.tenants["acme"]; ok {
		t.Fatal("a refused restore created tenant acme")
	}
	if _, err := os.Stat(dst.audit); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a refused restore wrote the audit trail")
	}
}

// memShardUnit is a shard-backed unit: its snapshot stream is the shard's
// whole content, as a tenant host's export is.
type memShardUnit struct {
	data      []byte
	importErr error
	// kv is the shard's keyspace as its database-scoped reads and writes
	// see it.
	kv map[string]string
	// onImport, when set, runs after ImportSnapshot stored the data.
	onImport func()
}

func (m *memShardUnit) ReadPrefixes(_ context.Context, prefixes [][]byte) ([]ShardKeyValue, error) {
	var out []ShardKeyValue
	for k, v := range m.kv {
		for _, p := range prefixes {
			if bytes.HasPrefix([]byte(k), p) {
				out = append(out, ShardKeyValue{Key: []byte(k), Value: []byte(v)})
				break
			}
		}
	}
	return out, nil
}

func (m *memShardUnit) WriteKeys(_ context.Context, kvs []ShardKeyValue) error {
	if m.importErr != nil {
		return m.importErr
	}
	if m.kv == nil {
		m.kv = map[string]string{}
	}
	for _, kv := range kvs {
		m.kv[string(kv.Key)] = string(kv.Value)
	}
	return nil
}

func (m *memShardUnit) ExportSnapshot(context.Context) ([]byte, error) {
	return append([]byte(nil), m.data...), nil
}

func (m *memShardUnit) ImportSnapshot(_ context.Context, data []byte) error {
	if m.importErr != nil {
		return m.importErr
	}
	m.data = append([]byte(nil), data...)
	if m.onImport != nil {
		m.onImport()
	}
	return nil
}

// TestStandaloneBackup_ShardUnitRoundTrip: a tenant unit held on a tenant
// host's shard is captured through its snapshot export inside the fence,
// restored through its import, refused when the target shard holds data,
// and cannot select databases.
func TestStandaloneBackup_ShardUnitRoundTrip(t *testing.T) {
	ctx := context.Background()
	newProvider := func(shards map[string]*memShardUnit, fenced *bool) *LocalUnitProvider {
		fence := BackupFenceFunc(func(context.Context) (func(), error) {
			*fenced = true
			return func() { *fenced = false }, nil
		})
		return NewLocalUnitProvider(fence, func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
			created := map[string]bool{}
			for _, u := range create {
				if u.Kind == BackupUnitTenant && shards[u.TenantID] == nil {
					// A fresh tenant host writes its own bootstrap records.
					shards[u.TenantID] = &memShardUnit{data: []byte("bootstrap")}
					created[u.TenantID] = true
				}
			}
			out := []StandaloneUnitSource{}
			for id, sh := range shards {
				out = append(out, StandaloneUnitSource{
					Unit:           BackupUnit{Kind: BackupUnitTenant, TenantID: id, Databases: []string{"default", "other"}},
					Shard:          fenceChecked{sh, fenced, t},
					DatabasePrefix: func(db string) [][]byte { return [][]byte{[]byte(id + "/" + db + "/")} },
					Created:        created[id],
				})
			}
			return out, nil
		}, "")
	}
	var srcFenced, dstFenced bool
	src := map[string]*memShardUnit{"acme": {data: []byte("acme-snapshot"), kv: map[string]string{
		"acme/default/k": "default-value",
		"acme/other/k":   "other-value",
	}}}
	sink := newMapSink()
	svc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(src, &srcFenced)), WithBackupSink(sink)).(*BackupService)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst := map[string]*memShardUnit{}
	dsvc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(dst, &dstFenced)), WithBackupSink(sink)).(*BackupService)
	if _, err := dsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if got := string(dst["acme"].data); got != "acme-snapshot" {
		t.Fatalf("restored shard = %q, want acme-snapshot", got)
	}
	var notEmpty *RestoreTargetNotEmptyError
	if _, err := dsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); !errors.As(err, &notEmpty) {
		t.Fatalf("restore onto a non-empty shard = %v, want *RestoreTargetNotEmptyError", err)
	}
	var notFound *BackupUnitNotFoundError
	if _, err := newProvider(map[string]*memShardUnit{}, &dstFenced).Capture(ctx, []BackupUnit{{Kind: BackupUnitTenant, TenantID: "nobody"}}); !errors.As(err, &notFound) {
		t.Fatalf("Capture of an unknown unit = %v, want *BackupUnitNotFoundError", err)
	}
	if _, err := dsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}, Databases: []string{"missing"}}); !errors.As(err, &notFound) {
		t.Fatalf("selection of a database the tenant does not hold = %v, want *BackupUnitNotFoundError", err)
	}

	// A database-selective backup of a shard unit captures only the named
	// database's keys, and restores them onto a fresh tenant without
	// replacing its shard.
	opts := standaloneOpts(t)
	opts.Tenants, opts.Databases = []string{"acme"}, []string{"default"}
	dbInfo, err := svc.CreateBackup(ctx, opts)
	if err != nil {
		t.Fatalf("CreateBackup(tenant acme, database default): %v", err)
	}
	fresh := map[string]*memShardUnit{}
	fsvc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(fresh, &dstFenced)), WithBackupSink(sink)).(*BackupService)
	if _, err := fsvc.RestoreBackup(ctx, RestoreOptions{BackupID: dbInfo.ID, Tenants: []string{"acme"}, Databases: []string{"default"}}); err != nil {
		t.Fatalf("RestoreBackup(tenant acme, database default): %v", err)
	}
	if got := fresh["acme"].kv; len(got) != 1 || got["acme/default/k"] != "default-value" {
		t.Fatalf("restored keys = %v, want only acme/default/k", got)
	}
	if got := string(fresh["acme"].data); got != "bootstrap" {
		t.Fatalf("database restore replaced the shard: %q", got)
	}

	// A database is selected from a whole-tenant backup, and one database
	// from a backup of two: keys of the others are skipped, not refused.
	opts = standaloneOpts(t)
	opts.Tenants, opts.Databases = []string{"acme"}, []string{"default", "other"}
	twoInfo, err := svc.CreateBackup(ctx, opts)
	if err != nil {
		t.Fatalf("CreateBackup(tenant acme, databases default+other): %v", err)
	}
	for name, id := range map[string]string{"whole": info.ID, "two databases": twoInfo.ID} {
		sel := map[string]*memShardUnit{}
		ssvc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(sel, &dstFenced)), WithBackupSink(sink)).(*BackupService)
		if _, err := ssvc.RestoreBackup(ctx, RestoreOptions{BackupID: id, Tenants: []string{"acme"}, Databases: []string{"default"}}); err != nil {
			t.Fatalf("%s: RestoreBackup(tenant acme, database default): %v", name, err)
		}
		if got := sel["acme"].kv; len(got) != 1 || got["acme/default/k"] != "default-value" {
			t.Fatalf("%s: restored keys = %v, want only acme/default/k", name, got)
		}
		if got := string(sel["acme"].data); got != "bootstrap" {
			t.Fatalf("%s: database restore replaced the shard: %q", name, got)
		}
	}
}

// TestStandaloneBackup_ShardUnitEmptyIsExistence: a shard unit's emptiness
// is whether the tenant exists on the target. A tenant that already exists
// is refused even when its shard holds nothing; a tenant the restore creates
// is empty even though its fresh host wrote bootstrap records.
func TestStandaloneBackup_ShardUnitEmptyIsExistence(t *testing.T) {
	ctx := context.Background()
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	provider := func(shards map[string]*memShardUnit) *LocalUnitProvider {
		return NewLocalUnitProvider(fence, func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
			created := map[string]bool{}
			for _, u := range create {
				if shards[u.TenantID] == nil {
					shards[u.TenantID] = &memShardUnit{data: []byte("bootstrap")}
					created[u.TenantID] = true
				}
			}
			out := []StandaloneUnitSource{}
			for id, sh := range shards {
				out = append(out, StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: id}, Shard: sh, Created: created[id]})
			}
			return out, nil
		}, "")
	}
	acme := []BackupUnit{{Kind: BackupUnitTenant, TenantID: "acme"}}

	existing := provider(map[string]*memShardUnit{"acme": {}})
	var notEmpty *RestoreTargetNotEmptyError
	if err := existing.CheckRestoreTargets(ctx, acme, false); !errors.As(err, &notEmpty) {
		t.Fatalf("CheckRestoreTargets on an existing tenant with an empty shard = %v, want *RestoreTargetNotEmptyError", err)
	}
	if err := existing.RestoreUnit(ctx, acme[0], encodeUnitParts(nil, []byte("snap"), nil, nil)); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit on an existing tenant = %v, want *RestoreTargetNotEmptyError", err)
	}

	shards := map[string]*memShardUnit{}
	fresh := provider(shards)
	if err := fresh.CheckRestoreTargets(ctx, acme, false); err != nil {
		t.Fatalf("CheckRestoreTargets on an absent tenant: %v", err)
	}
	if err := fresh.RestoreUnit(ctx, acme[0], encodeUnitParts(nil, []byte("snap"), nil, nil)); err != nil {
		t.Fatalf("RestoreUnit creating the tenant: %v", err)
	}
	if got := string(shards["acme"].data); got != "snap" {
		t.Fatalf("restored shard = %q, want snap", got)
	}
}

// TestStandaloneBackup_TwoPartTenantUnit: an isolated tenant is one unit of
// two parts, its home store and its tenant host's shard. Both restore
// together, and when the shard part fails nothing of the tenant the restore
// created is left behind: the home store part is not committed and the
// tenant is discarded.
func TestStandaloneBackup_TwoPartTenantUnit(t *testing.T) {
	ctx := context.Background()
	type tenant struct {
		home  storage.Storage
		shard *memShardUnit
	}
	newProvider := func(tenants map[string]*tenant, importErr error) *LocalUnitProvider {
		fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
		return NewLocalUnitProvider(fence, func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
			created := map[string]bool{}
			for _, u := range create {
				if u.Kind == BackupUnitTenant && tenants[u.TenantID] == nil {
					tenants[u.TenantID] = &tenant{home: memory.NewStorage(), shard: &memShardUnit{data: []byte("bootstrap"), importErr: importErr}}
					created[u.TenantID] = true
				}
			}
			out := []StandaloneUnitSource{}
			for id, tn := range tenants {
				out = append(out, StandaloneUnitSource{
					Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: id}, Store: tn.home, Shard: tn.shard,
					Created: created[id],
					Discard: func(context.Context) error { delete(tenants, id); return nil },
				})
			}
			return out, nil
		}, "")
	}
	home := memory.NewStorage()
	if err := home.Set([]byte("home/key"), []byte("home-value")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	src := map[string]*tenant{"acme": {home: home, shard: &memShardUnit{data: []byte("acme-snapshot")}}}
	sink := newMapSink()
	svc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(src, nil)), WithBackupSink(sink)).(*BackupService)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst := map[string]*tenant{}
	dsvc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(dst, nil)), WithBackupSink(sink)).(*BackupService)
	if _, err := dsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if got := string(dst["acme"].shard.data); got != "acme-snapshot" {
		t.Fatalf("restored shard part = %q, want acme-snapshot", got)
	}
	assertSameStore(t, "acme home", home, dst["acme"].home)

	failing := map[string]*tenant{}
	importErr := &StaleSnapshotImportError{ShardID: 1}
	fsvc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(failing, importErr)), WithBackupSink(sink)).(*BackupService)
	if _, err := fsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); !errors.As(err, &importErr) {
		t.Fatalf("restore with a failing shard part = %v, want the shard part's error", err)
	}
	if _, ok := failing["acme"]; ok {
		t.Fatal("a unit whose shard part failed left its created tenant behind")
	}
}

// TestStandaloneBackup_CreatedTenantDiscardedWhenFenceFails pins that a
// tenant the sources call created is removed when the restore fails before
// the import -- the fence's Acquire refusing, or the request's context being
// cancelled -- with a context that is not cancelled, and that a retry then
// restores onto an empty target.
func TestStandaloneBackup_CreatedTenantDiscardedWhenFenceFails(t *testing.T) {
	ctx := context.Background()
	acquireErr := errors.New("fence refused")
	failAcquire := true
	fence := BackupFenceFunc(func(ctx context.Context) (func(), error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if failAcquire {
			return nil, acquireErr
		}
		return func() {}, nil
	})
	tenants := map[string]storage.Storage{}
	var discardCtxErr error
	discards := 0
	provider := NewLocalUnitProvider(fence, func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
		created := map[string]bool{}
		for _, u := range create {
			if u.Kind == BackupUnitTenant && tenants[u.TenantID] == nil {
				tenants[u.TenantID] = memory.NewStorage()
				created[u.TenantID] = true
			}
		}
		out := []StandaloneUnitSource{}
		for id, home := range tenants {
			out = append(out, StandaloneUnitSource{
				Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: id}, Store: home,
				Created: created[id],
				Discard: func(dctx context.Context) error {
					discards++
					discardCtxErr = dctx.Err()
					delete(tenants, id)
					return nil
				},
			})
		}
		return out, nil
	}, "")

	home := memory.NewStorage()
	if err := home.Set([]byte("home/key"), []byte("home-value")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	storePart, err := dumpUnit(ctx, home, StandaloneUnitSource{Store: home})
	if err != nil {
		t.Fatalf("dumpUnit: %v", err)
	}
	data := encodeUnitParts(storePart, nil, nil, nil)
	unit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}

	if err := provider.RestoreUnit(ctx, unit, data); !errors.Is(err, acquireErr) {
		t.Fatalf("RestoreUnit with a refusing fence = %v, want the fence's error", err)
	}
	if _, ok := tenants["acme"]; ok || discards != 1 {
		t.Fatalf("refused fence: tenant left registered=%v, discards=%d", ok, discards)
	}

	failAcquire = false
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := provider.RestoreUnit(cctx, unit, data); !errors.Is(err, context.Canceled) {
		t.Fatalf("RestoreUnit with a cancelled context = %v, want context.Canceled", err)
	}
	if _, ok := tenants["acme"]; ok || discards != 2 {
		t.Fatalf("cancelled restore: tenant left registered=%v, discards=%d", ok, discards)
	}
	if discardCtxErr != nil {
		t.Fatalf("Discard ran with a done context: %v", discardCtxErr)
	}

	if err := provider.RestoreUnit(ctx, unit, data); err != nil {
		t.Fatalf("retry RestoreUnit: %v", err)
	}
	assertSameStore(t, "acme home", home, tenants["acme"])
}

// TestStandaloneBackup_AuditRestoreRefusesSymlinkOutsideTrailDir pins that
// the audit part is written, and its emptiness checked, only inside the
// trail's own directory: a dangling audit-events.ndjson symlink to a path
// outside it is refused, and the outside file is never created.
func TestStandaloneBackup_AuditRestoreRefusesSymlinkOutsideTrailDir(t *testing.T) {
	ctx := context.Background()
	dir, outside := t.TempDir(), t.TempDir()
	target := filepath.Join(outside, "planted.ndjson")
	trail := filepath.Join(dir, "audit-events.ndjson")
	if err := os.Symlink(target, trail); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	provider := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return nil, nil
	}, trail)

	var restoreErr *BackupRestoreError
	if err := provider.CheckRestoreTargets(ctx, nil, true); !errors.As(err, &restoreErr) {
		t.Fatalf("CheckRestoreTargets over an escaping symlink = %v, want a BackupRestoreError", err)
	}
	if err := provider.RestoreAudit(ctx, []byte("{\"event\":1}\n")); !errors.As(err, &restoreErr) {
		t.Fatalf("RestoreAudit over an escaping symlink = %v, want a BackupRestoreError", err)
	}
	if _, err := os.Lstat(target); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the file outside the trail directory exists (Lstat err %v)", err)
	}

	// A regular trail file inside the directory restores, and a second
	// restore onto it is refused as not empty.
	if err := os.Remove(trail); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if err := provider.CheckRestoreTargets(ctx, nil, true); err != nil {
		t.Fatalf("CheckRestoreTargets on a missing trail: %v", err)
	}
	if err := provider.RestoreAudit(ctx, []byte("{\"event\":1}\n")); err != nil {
		t.Fatalf("RestoreAudit: %v", err)
	}
	var notEmpty *RestoreTargetNotEmptyError
	if err := provider.CheckRestoreTargets(ctx, nil, true); !errors.As(err, &notEmpty) {
		t.Fatalf("CheckRestoreTargets on a written trail = %v, want RestoreTargetNotEmptyError", err)
	}
	if err := provider.RestoreAudit(ctx, []byte("x\n")); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreAudit onto a written trail = %v, want RestoreTargetNotEmptyError", err)
	}
}

// TestStandaloneBackup_CaptureWaitsForRestore: a restore holds the
// provider's serial lock from its first import to its batch commit, so a
// CreateBackup started between the tenant's shard import and its home
// batch commit waits for the restore and captures both parts.
func TestStandaloneBackup_CaptureWaitsForRestore(t *testing.T) {
	ctx := context.Background()
	type tenant struct {
		home  storage.Storage
		shard *memShardUnit
	}
	var tenantsMu sync.Mutex
	newProvider := func(tenants map[string]*tenant, onImport func()) *LocalUnitProvider {
		fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
		return NewLocalUnitProvider(fence, func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
			tenantsMu.Lock()
			defer tenantsMu.Unlock()
			created := map[string]bool{}
			for _, u := range create {
				if u.Kind == BackupUnitTenant && tenants[u.TenantID] == nil {
					tenants[u.TenantID] = &tenant{home: memory.NewStorage(), shard: &memShardUnit{onImport: onImport}}
					created[u.TenantID] = true
				}
			}
			out := []StandaloneUnitSource{}
			for id, tn := range tenants {
				out = append(out, StandaloneUnitSource{
					Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: id}, Store: tn.home, Shard: tn.shard,
					Created: created[id],
				})
			}
			return out, nil
		}, "")
	}
	home := memory.NewStorage()
	if err := home.Set([]byte("home/key"), []byte("home-value")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	src := map[string]*tenant{"acme": {home: home, shard: &memShardUnit{data: []byte("acme-snapshot")}}}
	sink := newMapSink()
	svc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(src, nil)), WithBackupSink(sink)).(*BackupService)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	type created struct {
		info *BackupInfo
		err  error
	}
	captured := make(chan created, 1)
	held := true
	dst := map[string]*tenant{}
	var dsvc *BackupService
	var dprov *LocalUnitProvider
	dprov = newProvider(dst, func() {
		// Between the shard import and the home batch commit.
		if dprov.serial.TryLock() {
			dprov.serial.Unlock()
			held = false
		}
		go func() {
			ci, cerr := dsvc.CreateBackup(ctx, standaloneOpts(t))
			captured <- created{ci, cerr}
		}()
	})
	dsvc = mustNewBackupService(t, nil, WithStandaloneUnits(dprov), WithBackupSink(sink)).(*BackupService)
	if _, err := dsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if !held {
		t.Fatal("the restore did not hold the capture lock across its import")
	}
	c := <-captured
	if c.err != nil {
		t.Fatalf("concurrent CreateBackup: %v", c.err)
	}

	again := map[string]*tenant{}
	asvc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(again, nil)), WithBackupSink(sink)).(*BackupService)
	if _, err := asvc.RestoreBackup(ctx, RestoreOptions{BackupID: c.info.ID}); err != nil {
		t.Fatalf("RestoreBackup of the concurrent capture: %v", err)
	}
	if got := string(again["acme"].shard.data); got != "acme-snapshot" {
		t.Fatalf("captured shard part = %q, want acme-snapshot", got)
	}
	assertSameStore(t, "acme home", home, again["acme"].home)
}

// heldCatalog is a tenant unit's catalog record; onRestore runs as a restore
// is about to write the record, onRead as a capture reads it.
type heldCatalog struct {
	mu        sync.Mutex
	record    []byte
	onRestore func()
	onRead    func()
}

func (c *heldCatalog) ReadRecord(context.Context) ([]byte, error) {
	if c.onRead != nil {
		c.onRead()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.record...), nil
}

func (c *heldCatalog) RestoreRecord(_ context.Context, record []byte) error {
	if c.onRestore != nil {
		c.onRestore()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.record = append([]byte(nil), record...)
	return nil
}

// TestStandaloneBackup_CaptureListsNoTenantBeforeItsRecord pins Codex round 5
// finding 2: an online restore creates a tenant (its barrier is registered,
// so the node lists it) and is held before it writes the tenant's catalog
// record. A --tenant capture started in that window waits for the restore
// before it lists units or reads catalog records, so the unit it captures
// carries the restored record, never a nil one.
func TestStandaloneBackup_CaptureListsNoTenantBeforeItsRecord(t *testing.T) {
	ctx := context.Background()
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}

	home := memory.NewStorage()
	if err := home.Set([]byte("home/key"), []byte("home-value")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	srcCatalog := &heldCatalog{record: []byte("acme-record")}
	srcProv := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return []StandaloneUnitSource{{Unit: acme, Store: home, Catalog: srcCatalog}}, nil
	}, "")
	seed, err := srcProv.Capture(ctx, []BackupUnit{acme})
	if err != nil {
		t.Fatalf("source Capture: %v", err)
	}

	var mu sync.Mutex
	var dstHome storage.Storage
	dstCatalog := &heldCatalog{}
	dprov := NewLocalUnitProvider(fence, func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
		mu.Lock()
		defer mu.Unlock()
		created := false
		if len(create) > 0 && dstHome == nil {
			dstHome, created = memory.NewStorage(), true
		}
		if dstHome == nil {
			return nil, nil
		}
		return []StandaloneUnitSource{{Unit: acme, Store: dstHome, Catalog: dstCatalog, Created: created}}, nil
	}, "")

	readDuringRestore := make(chan struct{}, 1)
	waiting := make(chan struct{}, 1)
	restoring := true
	dstCatalog.onRead = func() {
		mu.Lock()
		defer mu.Unlock()
		if restoring {
			readDuringRestore <- struct{}{}
		}
	}
	dprov.onCaptureWait = func() { waiting <- struct{}{} }
	type captured struct {
		out *StandaloneCapture
		err error
	}
	done := make(chan captured, 1)
	dstCatalog.onRestore = func() {
		// The tenant exists on the node; its record is not in yet.
		go func() {
			out, cerr := dprov.Capture(ctx, []BackupUnit{acme})
			done <- captured{out, cerr}
		}()
		<-waiting
		select {
		case <-readDuringRestore:
			t.Error("the capture read the tenant's catalog record while the restore was writing it")
		default:
		}
		mu.Lock()
		restoring = false
		mu.Unlock()
	}
	if err := dprov.RestoreUnit(ctx, acme, seed.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	c := <-done
	if c.err != nil {
		t.Fatalf("concurrent Capture: %v", c.err)
	}
	if len(c.out.Units) != 1 {
		t.Fatalf("concurrent Capture units = %d, want 1", len(c.out.Units))
	}
	_, _, record, _, err := decodeUnitParts(c.out.Units[0].Data)
	if err != nil {
		t.Fatalf("decodeUnitParts: %v", err)
	}
	if string(record) != "acme-record" {
		t.Fatalf("captured catalog record = %q, want acme-record", record)
	}
}

// fenceChecked fails the test when a shard unit is exported outside the
// provider's write fence.
type fenceChecked struct {
	*memShardUnit
	fenced *bool
	t      *testing.T
}

func (f fenceChecked) ExportSnapshot(ctx context.Context) ([]byte, error) {
	if !*f.fenced {
		f.t.Error("shard unit exported outside the write fence")
	}
	return f.memShardUnit.ExportSnapshot(ctx)
}

func assertSameStore(t *testing.T, name string, want, got storage.Storage) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s: unit not restored", name)
	}
	w, g := dumpStore(t, want), dumpStore(t, got)
	if fmt.Sprint(w) != fmt.Sprint(g) {
		t.Fatalf("%s: restored %v, want %v", name, g, w)
	}
}

// renamingShard is a shard whose WriteKeys renames lease ownership records.
type renamingShard struct{ *memShardUnit }

func (renamingShard) RenamesLeaseOwners() bool { return true }

// TestStandaloneBackup_ShardSelectionCarriesLeaseOwners: a database
// selection of a shard that renames lease ownership records reads and
// restores the selected databases' records with them, so a restored lease
// still belongs to its database (#1777); a shard that does not rename them
// is never given them.
func TestStandaloneBackup_ShardSelectionCarriesLeaseOwners(t *testing.T) {
	src := StandaloneUnitSource{
		Unit:           BackupUnit{Databases: []string{"sales"}},
		DatabasePrefix: func(db string) [][]byte { return [][]byte{[]byte("t1/" + db + "/")} },
	}
	owner := []byte(LeaseOwnerKeyPrefix + "t1/sales/")
	other := []byte(LeaseOwnerKeyPrefix + "t1/hr/")

	src.Shard = renamingShard{&memShardUnit{}}
	got := shardPrefixes(src)
	if !hasAnyKeyPrefix(append(bytes.Clone(owner), '7'), got) {
		t.Fatalf("the selection %q leaves out the database's lease ownership records", got)
	}
	if hasAnyKeyPrefix(append(bytes.Clone(other), '7'), got) {
		t.Fatalf("the selection %q carries another database's lease ownership records", got)
	}

	src.Shard = &memShardUnit{}
	if got := shardPrefixes(src); hasAnyKeyPrefix(append(bytes.Clone(owner), '7'), got) {
		t.Fatalf("a shard that does not rename ownership records is given them: %q", got)
	}
}

// A database restored from a whole unit's dump brings that database's
// compaction floor only: the dump holds every database's floors, and a floor
// of a database the selection leaves out never reaches the target.
func TestStandaloneBackup_SelectionFromWholeDumpStagesOnlyItsFloors(t *testing.T) {
	ctx := context.Background()
	sink := newMapSink()
	src := newLeaseSource(t)
	mustSet(t, src.store, "floor/db1/", "5")
	mustSet(t, src.store, "floor/db2/", "9")
	whole, err := src.service(t, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup(whole): %v", err)
	}

	dst := newLeaseTarget(t)
	mustSet(t, dst.store, "floor/db2/", "3")
	if _, err := dst.service(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: whole.ID, Databases: []string{"db1"}}); err != nil {
		t.Fatalf("RestoreBackup(db1): %v", err)
	}
	if got, _ := getString(t, dst.store, "floor/db2/"); got != "3" {
		t.Fatalf("floor/db2/ = %q after restoring db1 only, want the target's own 3", got)
	}
	if _, ok := getString(t, dst.store, "floor/db1/"); !ok {
		t.Fatal("restoring db1 staged no floor for db1")
	}
}

// trailNode serves n's system unit through a provider whose node keeps the
// audit trail file at trail.
func trailNode(t *testing.T, n *leaseNode, sink *mapSink, trail string) *BackupService {
	t.Helper()
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	p := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return []StandaloneUnitSource{{
			Unit:           BackupUnit{Kind: BackupUnitSystem, Databases: []string{"db1", "db2"}},
			Store:          n.store,
			DatabasePrefix: leaseDBPrefix,
			Watermark:      n.watermark(),
			LeaseTable:     true,
			LeaseRef:       n.leaseRef,
		}}, nil
	}, trail)
	return mustNewBackupService(t, nil, WithStandaloneUnits(p), WithBackupSink(sink)).(*BackupService)
}

// A full restore of a source that kept no audit trail onto a target whose
// trail holds records is refused, as one from a source with a trail is: the
// target's unrelated trail never stays beside the restored data.
func TestStandaloneBackup_FullRestoreWithoutSourceTrailRefusesTargetTrail(t *testing.T) {
	ctx := context.Background()
	sink := newMapSink()
	src := newLeaseSource(t)
	info, err := src.service(t, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	trail := filepath.Join(t.TempDir(), "audit-events.ndjson")
	if err := os.WriteFile(trail, []byte("{\"event\":\"unrelated\"}\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	dst := &leaseNode{store: memory.NewStorage()}
	var notEmpty *RestoreTargetNotEmptyError
	for _, part := range []RestorePart{RestorePartAll, RestorePartAudit} {
		_, err := trailNode(t, dst, sink, trail).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: part})
		if !errors.As(err, &notEmpty) || notEmpty.Unit != "audit" {
			t.Fatalf("part %v: RestoreBackup onto a written trail = %v, want RestoreTargetNotEmptyError for the audit trail", part, err)
		}
	}
	if _, ok := getString(t, dst.store, "db1/plain"); ok {
		t.Fatal("a refused restore imported the system unit")
	}

	// The same restore onto an empty trail goes through.
	if err := os.Truncate(trail, 0); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	if _, err := trailNode(t, dst, sink, trail).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("RestoreBackup onto an empty trail: %v", err)
	}
	if got, _ := getString(t, dst.store, "db1/plain"); got != "v" {
		t.Fatalf("db1/plain = %q, want v", got)
	}
}

// A tenant unit's catalog record is read at the cut: a settings change that
// lands before the fence holds writes is in the capture, beside the data.
func TestStandaloneBackup_TenantCatalogRecordReadUnderTheFence(t *testing.T) {
	ctx := context.Background()
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	home := memory.NewStorage()
	mustSet(t, home, "k", "v")
	catalog := &heldCatalog{record: []byte("settings-before")}
	fenced := false
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		// The last settings write before the fence holds writes.
		catalog.mu.Lock()
		catalog.record = []byte("settings-at-cut")
		catalog.mu.Unlock()
		fenced = true
		return func() { fenced = false }, nil
	})
	var readFenced []bool
	catalog.onRead = func() { readFenced = append(readFenced, fenced) }
	prov := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return []StandaloneUnitSource{{Unit: acme, Store: home, Catalog: catalog}}, nil
	}, "")
	capt, err := prov.Capture(ctx, []BackupUnit{acme})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if len(capt.Units) != 1 {
		t.Fatalf("captured %d units, want 1", len(capt.Units))
	}
	_, _, record, _, err := decodeUnitParts(capt.Units[0].Data)
	if err != nil {
		t.Fatalf("decodeUnitParts: %v", err)
	}
	if !bytes.Equal(record, []byte("settings-at-cut")) {
		t.Fatalf("captured catalog record = %q, want the record at the cut", record)
	}
	if len(readFenced) != 1 || !readFenced[0] {
		t.Fatalf("catalog reads under the fence = %v, want one fenced read", readFenced)
	}
}

// strictTenantKeys is a node's tenant barriers as the backup sees them: a
// strict tenant's key wraps and unwraps a unit DEK, a tenant absent from
// the map is not strict.
type strictTenantKeys map[string]*TenantUnitKey

func (k strictTenantKeys) key(_ context.Context, tenantID string) (*TenantUnitKey, error) {
	return k[tenantID], nil
}

// newTestTenantKey stands in for a tenant barrier: an AES-GCM key only the
// tenant's unseal yields, never the operator's keywrap key.
func newTestTenantKey(t *testing.T, id string) *TenantUnitKey {
	t.Helper()
	raw := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, raw); err != nil {
		t.Fatalf("rand: %v", err)
	}
	block, err := aes.NewCipher(raw)
	if err != nil {
		t.Fatalf("aes: %v", err)
	}
	// A random-nonce AEAD, the only GCM FIPS 140-only mode allows: Seal
	// generates the nonce and prefixes it, Open reads it back.
	gcm, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatalf("gcm: %v", err)
	}
	return &TenantUnitKey{
		KeyID: id,
		Wrap: func(p []byte) ([]byte, error) {
			return gcm.Seal(nil, nil, p, nil), nil
		},
		Unwrap: func(c []byte) ([]byte, error) {
			return gcm.Open(nil, nil, c, nil)
		},
	}
}

func newStrictService(t *testing.T, n *standaloneNode, sink BackupSink, keys strictTenantKeys) *BackupService {
	t.Helper()
	opts := []BackupServiceOption{WithStandaloneUnits(n.provider().WithTenantKeys(keys.key))}
	if sink != nil {
		opts = append(opts, WithBackupSink(sink))
	}
	return mustNewBackupService(t, nil, opts...).(*BackupService)
}

// DS-11434: a strict-isolation tenant's unit is held under the tenant's own
// key, never under the operator's keywrap key alone, and restores only
// through that tenant's key.
func TestStandaloneTenantBackup_StrictTenantStaysUnderTenantKey(t *testing.T) {
	ctx := context.Background()
	const marker = "strict-marker-5c1e9a"
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/a1", marker, src.tenants["acme"])
	src.put(t, "default/g1", "globex", src.tenants["globex"])
	keys := strictTenantKeys{"acme": newTestTenantKey(t, "acme/shamir")}
	sink := newMapSink()
	svc := newStrictService(t, src, sink, keys)
	opts := standaloneOpts(t)
	info, err := svc.CreateBackup(ctx, opts)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	entry, err := svc.loadEntry(ctx, info.ID)
	if err != nil {
		t.Fatalf("loadEntry: %v", err)
	}
	for idx, stored := range entry.shards {
		if bytes.Contains(stored, []byte(marker)) {
			t.Fatalf("artifact %d carries the strict tenant's plaintext", idx)
		}
	}
	_, manifest, err := svc.resolveManifest(ctx, entry, "")
	if err != nil {
		t.Fatalf("resolveManifest: %v", err)
	}
	var acme, globex backupManifestUnit
	for _, mu := range manifest.Units {
		switch mu.TenantID {
		case "acme":
			acme = mu
		case "globex":
			globex = mu
		}
	}
	if acme.KeyHolder != UnitKeyHolderTenant || acme.KeyID != "acme/shamir" || len(acme.WrappedDEK) == 0 {
		t.Fatalf("strict unit key holder = %q/%q, want %q naming the tenant key", acme.KeyHolder, acme.KeyID, UnitKeyHolderTenant)
	}
	if globex.KeyHolder != "" || globex.KeyID != "" {
		t.Fatalf("non-strict unit key holder = %q/%q, want the operator envelope", globex.KeyHolder, globex.KeyID)
	}

	// The operator key alone cannot open the strict unit's DEK.
	opEntry := *entry
	env := *entry.envelope
	env.WrappedDEK = acme.WrappedDEK
	opEntry.envelope = &env
	if _, err := svc.resolveDEK(ctx, &opEntry, ""); err == nil {
		t.Fatal("the strict unit's DEK unwrapped under the operator key")
	}

	// Restore through the tenant's key round-trips, whole and selective.
	full := newStandaloneNode(t)
	if _, err := newStrictService(t, full, sink, keys).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("full RestoreBackup: %v", err)
	}
	assertSameStore(t, "acme", src.tenants["acme"], full.tenants["acme"])
	assertSameStore(t, "globex", src.tenants["globex"], full.tenants["globex"])
	sel := newStandaloneNode(t)
	if _, err := newStrictService(t, sel, sink, keys).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("selective RestoreBackup: %v", err)
	}
	assertSameStore(t, "acme", src.tenants["acme"], sel.tenants["acme"])

	// A node that does not hold the tenant's key (another key, or none)
	// refuses the unit before any import.
	for name, k := range map[string]strictTenantKeys{
		"no key":    {},
		"other key": {"acme": newTestTenantKey(t, "acme/shamir")},
	} {
		dst := newStandaloneNode(t)
		_, err := newStrictService(t, dst, sink, k).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID})
		var unavailable *BackupTenantKeyUnavailableError
		if !errors.As(err, &unavailable) || unavailable.TenantID != "acme" {
			t.Fatalf("%s: restore = %v, want *BackupTenantKeyUnavailableError for acme", name, err)
		}
		if len(dst.tenants) != 0 || len(dumpStore(t, dst.system)) != 0 {
			t.Fatalf("%s: a refused restore imported a unit", name)
		}
	}
}

// TestStandaloneTenantBackup_PolicyTightenedBeforeTheCut proves a tenant
// unit is sealed under the key its policy names at the capture's fenced
// cut: a tenant made strict after the backup's first policy read, but
// before its data is captured, is held under its own key, never under the
// operator envelope a cached pre-capture read would pick (DS-11434).
func TestStandaloneTenantBackup_PolicyTightenedBeforeTheCut(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	key := newTestTenantKey(t, "acme/shamir")
	var strict atomic.Bool
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		// The policy write lands just before the fence holds writes.
		strict.Store(true)
		src.fence.Lock()
		return src.fence.Unlock, nil
	})
	provider := NewLocalUnitProvider(fence, src.sources, src.audit).WithTenantKeys(func(_ context.Context, id string) (*TenantUnitKey, error) {
		if id == "acme" && strict.Load() {
			return key, nil
		}
		return nil, nil
	})
	sink := newMapSink()
	svc := mustNewBackupService(t, nil, WithStandaloneUnits(provider), WithBackupSink(sink)).(*BackupService)
	for name, opts := range map[string]BackupOptions{"whole": standaloneOpts(t), "tenant": func() BackupOptions {
		o := standaloneOpts(t)
		o.Tenants = []string{"acme"}
		return o
	}()} {
		t.Run(name, func(t *testing.T) {
			strict.Store(false)
			info, err := svc.CreateBackup(ctx, opts)
			if err != nil {
				t.Fatalf("CreateBackup: %v", err)
			}
			entry, err := svc.loadEntry(ctx, info.ID)
			if err != nil {
				t.Fatalf("loadEntry: %v", err)
			}
			_, manifest, err := svc.resolveManifest(ctx, entry, "")
			if err != nil {
				t.Fatalf("resolveManifest: %v", err)
			}
			for _, mu := range manifest.Units {
				if mu.TenantID == "acme" && (mu.KeyHolder != UnitKeyHolderTenant || mu.KeyID != "acme/shamir") {
					t.Fatalf("acme unit key holder = %q/%q; want the tenant key its policy named at the cut", mu.KeyHolder, mu.KeyID)
				}
			}
		})
	}
}

// DS-11434: no request takes a strict tenant's unit to plaintext.
func TestStandaloneTenantBackup_StrictTenantPlaintextRefused(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	src.put(t, "default/g1", "globex", src.tenants["globex"])
	keys := strictTenantKeys{"acme": newTestTenantKey(t, "acme/shamir")}
	sink := newMapSink()
	svc := newStrictService(t, src, sink, keys)

	for name, opts := range map[string]BackupOptions{
		"encryption none":    {Destination: "local", Encryption: EncryptionNone},
		"no encryption":      {Destination: "local"},
		"tenant scoped none": {Destination: "local", Encryption: EncryptionNone, Tenants: []string{"acme"}},
	} {
		_, err := svc.CreateBackup(ctx, opts)
		var refused *BackupStrictTenantPlaintextError
		if !errors.As(err, &refused) || refused.TenantID != "acme" {
			t.Fatalf("%s: CreateBackup = %v, want *BackupStrictTenantPlaintextError for acme", name, err)
		}
	}
	// A plaintext request that holds no strict tenant keeps its own error.
	var required *BackupEncryptionRequiredError
	if _, err := svc.CreateBackup(ctx, BackupOptions{Destination: "local", Encryption: EncryptionNone, Tenants: []string{"globex"}}); !errors.As(err, &required) {
		t.Fatalf("non-strict plaintext CreateBackup = %v, want *BackupEncryptionRequiredError", err)
	}

	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	for name, ro := range map[string]RestoreOptions{
		"whole":  {BackupID: info.ID, AllowPlaintext: true},
		"tenant": {BackupID: info.ID, AllowPlaintext: true, Tenants: []string{"acme"}},
	} {
		dst := newStandaloneNode(t)
		_, err := newStrictService(t, dst, sink, keys).RestoreBackup(ctx, ro)
		var refused *BackupStrictTenantPlaintextError
		if !errors.As(err, &refused) || refused.TenantID != "acme" {
			t.Fatalf("%s: RestoreBackup = %v, want *BackupStrictTenantPlaintextError for acme", name, err)
		}
		if len(dst.tenants) != 0 {
			t.Fatalf("%s: a refused restore imported a unit", name)
		}
	}
	// A plaintext opt-in on a restore of non-strict units only is not the
	// strict refusal.
	dst := newStandaloneNode(t)
	if _, err := newStrictService(t, dst, sink, keys).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, AllowPlaintext: true, Tenants: []string{"globex"}}); err != nil {
		t.Fatalf("non-strict RestoreBackup with AllowPlaintext: %v", err)
	}
}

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

func TestStandaloneBackupErrors_NameTheirSubject(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want []string
	}{
		{&BackupDedicatedStoreError{Unit: "tenant/acme", Database: "vault"}, []string{"tenant/acme", `"vault"`, "dedicated"}},
		{&BackupRunModeMismatchError{BackupID: "b1", BackupMode: BackupRunModeRaft, NodeMode: BackupRunModeStandalone}, []string{"b1", "raft", "standalone"}},
		{&RestoreTargetNotEmptyError{Unit: "system"}, []string{"system", "not empty"}},
		{&BackupAddressingModeError{Field: "shard_ids", Mode: BackupRunModeStandalone}, []string{"shard_ids", "standalone"}},
		{&BackupUnitNotFoundError{Unit: "tenant/gone"}, []string{"tenant/gone", "not found"}},
	} {
		msg := tc.err.Error()
		for _, w := range tc.want {
			if !strings.Contains(msg, w) {
				t.Errorf("%T.Error() = %q; want it to name %q", tc.err, msg, w)
			}
		}
	}
}

func TestBackupService_PlaintextRestoreGateAndSettleAreAudited(t *testing.T) {
	logger := &spyAuditLogger{}
	svc := mustNewBackupService(t, newMockSnapshotProvider(), WithAuditLogger(logger))
	bs := svc.(*BackupService)
	if err := bs.GatePlaintextRestore(context.Background(), "b1", "/backups/b1"); err != nil {
		t.Fatalf("GatePlaintextRestore: %v", err)
	}
	bs.SettlePlaintextRestore(context.Background(), "b1", "/backups/b1", &BackupRestoreError{BackupID: "b1", Err: errors.New("boom")})
	if logger.emitCalls != 2 {
		t.Fatalf("audit records = %d; want gate + settle", logger.emitCalls)
	}

	logger.emitErr = errors.New("disk full")
	var gateErr *audit.GateError
	if err := bs.GatePlaintextRestore(context.Background(), "b2", "/backups/b2"); !errors.As(err, &gateErr) {
		t.Fatalf("GatePlaintextRestore with an unrecordable audit = %v; want *audit.GateError", err)
	}
}

func TestPlaintextAuditReason_ClassifiesTheFailure(t *testing.T) {
	for want, err := range map[string]error{
		"create-failed":       &BackupCreateError{Err: errors.New("x")},
		"restore-failed":      &BackupRestoreError{Err: errors.New("x")},
		"verification-failed": &BackupVerificationFailedError{Err: errors.New("x")},
		"shard-not-found":     &BackupShardNotFoundError{},
		"checksum-mismatch":   &BackupChecksumMismatchError{},
		"metadata-mismatch":   &BackupMetadataMismatchError{},
		"operation-failed":    errors.New("x"),
	} {
		if got := plaintextAuditReason(err); got != want {
			t.Errorf("plaintextAuditReason(%T) = %q; want %q", err, got, want)
		}
	}
}

func TestStandaloneSelection_ExcludesOtherUnitsAndRefusesDedicated(t *testing.T) {
	prefix := func(db string) [][]byte { return [][]byte{[]byte(db + "/")} }
	src := StandaloneUnitSource{
		Unit:           BackupUnit{Kind: BackupUnitSystem, Databases: []string{"orders"}},
		DatabasePrefix: prefix,
		Exclude:        [][]byte{[]byte("orders/tenant-x/")},
	}
	keep := leaseSelects(src)
	if !keep([]byte("orders/a")) || keep([]byte("orders/tenant-x/a")) || keep([]byte("users/a")) {
		t.Fatal("leaseSelects kept the wrong keys")
	}

	scan, sel := selection(src, false)
	if len(scan) != 1 || string(scan[0]) != "orders/" {
		t.Fatalf("scan = %q; want the database prefix", scan)
	}
	if !sel([]byte("orders/a")) || sel([]byte("orders/tenant-x/a")) || sel([]byte("users/a")) {
		t.Fatal("selection kept the wrong keys")
	}

	// Through StoreKey: a stored record of no single key is kept by the
	// exclusion, and selected only if the inner selection takes it.
	src.StoreKey = func(stored []byte) ([]byte, bool) {
		if len(stored) == 0 || stored[0] != '#' {
			return nil, false
		}
		return stored[1:], true
	}
	scan, sel = selection(src, false)
	if len(scan) != 1 || scan[0] != nil {
		t.Fatalf("scan through StoreKey = %q; want the whole store", scan)
	}
	if !sel([]byte("#orders/a")) || sel([]byte("#orders/tenant-x/a")) || sel([]byte("orders/a")) {
		t.Fatal("selection through StoreKey kept the wrong keys")
	}

	if err := refuseDedicated(src); err != nil {
		t.Fatalf("refuseDedicated with no dedicated databases = %v", err)
	}
	src.Dedicated = []string{"vault", "ledger"}
	if err := refuseDedicated(src); err != nil {
		t.Fatalf("refuseDedicated outside the selection = %v", err)
	}
	src.Unit.Databases = nil
	var ded *BackupDedicatedStoreError
	if err := refuseDedicated(src); !errors.As(err, &ded) || ded.Database != "ledger" {
		t.Fatalf("refuseDedicated over a whole unit = %v; want the first dedicated database refused", err)
	}
}

type databaseShard struct {
	StandaloneShardUnit
	StandaloneShardDatabases
}

func TestSelectsDatabases_NeedsPrefixesAndADatabaseAwareShard(t *testing.T) {
	prefix := func(db string) [][]byte { return [][]byte{[]byte(db + "/")} }
	for name, tc := range map[string]struct {
		src  StandaloneUnitSource
		want bool
	}{
		"no prefixes":          {StandaloneUnitSource{}, false},
		"store only":           {StandaloneUnitSource{DatabasePrefix: prefix}, true},
		"whole-unit shard":     {StandaloneUnitSource{DatabasePrefix: prefix, Shard: struct{ StandaloneShardUnit }{}}, false},
		"database-aware shard": {StandaloneUnitSource{DatabasePrefix: prefix, Shard: databaseShard{}}, true},
	} {
		if got := selectsDatabases(tc.src); got != tc.want {
			t.Errorf("selectsDatabases(%s) = %v; want %v", name, got, tc.want)
		}
	}
}

func TestStandaloneBackup_VerifyNamesATamperedOrMissingUnit(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	svc := newStandaloneService(t, src, sink)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	artifacts := sink.shards[info.ID]
	var id uint64
	for k := range artifacts {
		id = k
		break
	}
	verifyFails := func(name, want string) {
		t.Helper()
		vr, err := svc.VerifyBackup(ctx, info.ID)
		if err != nil {
			t.Fatalf("%s: VerifyBackup: %v", name, err)
		}
		found := false
		for _, e := range vr.Errors {
			found = found || strings.Contains(e, want)
		}
		if vr.Valid || !found {
			t.Fatalf("%s: VerifyBackup = %+v; want invalid naming %q", name, vr, want)
		}
	}

	stored := artifacts[id]
	artifacts[id] = append(append([]byte(nil), stored...), 0x00)
	verifyFails("tampered unit", "digest mismatch")

	delete(artifacts, id)
	verifyFails("missing unit", "not found")
	artifacts[id] = stored
}

// leaseNode is a standalone node whose system store holds two databases and
// the lease table of the engine over it, with a revision watermark and
// compaction floors beside them: the parts a database-selective backup
// carries and restores besides the databases' own records.
type leaseNode struct {
	store   storage.Storage
	reloads int

	// Faults injected into the restore path, one per test case.
	leaseRefErr   error
	stageFloorErr error
	stageErr      error
	reloadErr     error
	openErr       error

	// opened lists the databases a restore brought into service.
	opened []string
}

func leaseDBPrefix(db string) [][]byte { return [][]byte{[]byte(db + "/")} }

func (n *leaseNode) watermark() *StandaloneStoreWatermark {
	return &StandaloneStoreWatermark{
		Of: func(key, _ []byte) (int64, bool, error) {
			if bytes.HasPrefix(key, []byte("db")) {
				return int64(len(key)), true, nil
			}
			return 0, false, nil
		},
		Stage: func(_ storage.Storage, batch storage.Batch, highest int64) error {
			if n.stageErr != nil {
				return n.stageErr
			}
			return batch.Set([]byte("meta/rev"), []byte(strconv.FormatInt(highest, 10)))
		},
		Reload: func() error {
			n.reloads++
			return n.reloadErr
		},
		Floors: func(_ storage.Reader, prefixes [][]byte, emit func(key, value []byte)) error {
			for _, p := range prefixes {
				emit(append([]byte("floor/"), p...), []byte("7"))
			}
			return nil
		},
		StageFloor: func(_ storage.Storage, batch storage.Batch, key, value []byte) (bool, error) {
			if !bytes.HasPrefix(key, []byte("floor/")) {
				return false, nil
			}
			if n.stageFloorErr != nil {
				return false, n.stageFloorErr
			}
			return true, batch.Set(key, value)
		},
	}
}

// leaseRef rewrites a value "L:<id>" through rebind, as an engine rewrites
// the lease id a stored key's metadata names.
func (n *leaseNode) leaseRef(_, value []byte, rebind func(old int64) int64) ([]byte, error) {
	if n.leaseRefErr != nil {
		return nil, n.leaseRefErr
	}
	s := string(value)
	if !strings.HasPrefix(s, "L:") {
		return value, nil
	}
	id, err := strconv.ParseInt(strings.TrimPrefix(s, "L:"), 10, 64)
	if err != nil {
		return nil, err
	}
	return []byte("L:" + strconv.FormatInt(rebind(id), 10)), nil
}

func (n *leaseNode) service(t *testing.T, sink *mapSink) *BackupService {
	t.Helper()
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	p := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return []StandaloneUnitSource{{
			Unit:           BackupUnit{Kind: BackupUnitSystem, Databases: []string{"db1", "db2"}},
			Store:          n.store,
			DatabasePrefix: leaseDBPrefix,
			Watermark:      n.watermark(),
			LeaseTable:     true,
			LeaseRef:       n.leaseRef,
			OpenDatabases: func(_ context.Context, dbs []string) error {
				if n.openErr != nil {
					return n.openErr
				}
				n.opened = append(n.opened, dbs...)
				return nil
			},
		}}, nil
	}, "")
	return mustNewBackupService(t, nil, WithStandaloneUnits(p), WithBackupSink(sink)).(*BackupService)
}

func mustSet(t *testing.T, st storage.Storage, key, value string) {
	t.Helper()
	if err := st.Set([]byte(key), []byte(value)); err != nil {
		t.Fatalf("Set(%s): %v", key, err)
	}
}

func getString(t *testing.T, st storage.Storage, key string) (string, bool) {
	t.Helper()
	v, err := st.Get([]byte(key))
	if err != nil || v == nil {
		return "", false
	}
	return string(v), true
}

// newLeaseSource builds the source node: lease 1 binds db1/a, lease 2 binds
// db2/b, and db1/c names a lease id the table does not hold.
func newLeaseSource(t *testing.T) *leaseNode {
	t.Helper()
	st := memory.NewStorage()
	lr := lease.NewLessor()
	l1, err := lr.Grant(st, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	l2, err := lr.Grant(st, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if err := lr.Bind(st, []byte("db1/a"), l1.ID); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if err := lr.Bind(st, []byte("db2/b"), l2.ID); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	mustSet(t, st, "db1/a", "L:"+strconv.FormatInt(l1.ID, 10))
	mustSet(t, st, "db1/c", "L:9")
	mustSet(t, st, "db1/plain", "v")
	mustSet(t, st, "db2/b", "L:"+strconv.FormatInt(l2.ID, 10))
	return &leaseNode{store: st}
}

// newLeaseTarget builds a target whose own lease table already holds lease
// 1 (binding db2/x), so a restored lease must take a new id above it.
func newLeaseTarget(t *testing.T) *leaseNode {
	t.Helper()
	st := memory.NewStorage()
	lr := lease.NewLessor()
	l, err := lr.Grant(st, 30)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if err := lr.Bind(st, []byte("db2/x"), l.ID); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	mustSet(t, st, "db2/x", "L:"+strconv.FormatInt(l.ID, 10))
	return &leaseNode{store: st}
}

// TestStandaloneBackup_DatabaseSelectionCarriesLeasesAndFloors backs up one
// database of a store that holds a lease table, a revision watermark and
// compaction floors, and restores it onto a target with leases of its own:
// the database's records, its keys' lease bindings (under new ids above the
// target's sequence, every lease reference rewritten), its floors and the
// watermark all arrive, and nothing of the other database does.
func TestStandaloneBackup_DatabaseSelectionCarriesLeasesAndFloors(t *testing.T) {
	ctx := context.Background()
	sink := newMapSink()
	src := newLeaseSource(t)

	sel := standaloneOpts(t)
	sel.Databases = []string{"db1"}
	selInfo, err := src.service(t, sink).CreateBackup(ctx, sel)
	if err != nil {
		t.Fatalf("CreateBackup(db1): %v", err)
	}
	whole, err := src.service(t, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup(whole): %v", err)
	}

	for name, id := range map[string]string{"selection backup": selInfo.ID, "whole backup": whole.ID} {
		dst := newLeaseTarget(t)
		if _, err := dst.service(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: id, Databases: []string{"db1"}}); err != nil {
			t.Fatalf("%s: RestoreBackup(db1): %v", name, err)
		}
		if got, _ := getString(t, dst.store, "db1/a"); got != "L:2" {
			t.Fatalf("%s: db1/a = %q, want its lease under the new id L:2", name, got)
		}
		if got, _ := getString(t, dst.store, "db1/c"); got != "L:"+strconv.FormatInt(lease.NoLease, 10) {
			t.Fatalf("%s: db1/c = %q, want a lease the restore did not bring to be no lease", name, got)
		}
		if got, _ := getString(t, dst.store, "db1/plain"); got != "v" {
			t.Fatalf("%s: db1/plain = %q, want v", name, got)
		}
		if got, _ := getString(t, dst.store, "db2/x"); got != "L:1" {
			t.Fatalf("%s: target's own db2/x = %q, want it untouched", name, got)
		}
		if _, ok := getString(t, dst.store, "db2/b"); ok {
			t.Fatalf("%s: restore of db1 brought db2/b", name)
		}
		if got, ok := getString(t, dst.store, "floor/db1/"); name == "selection backup" && (!ok || got != "7") {
			t.Fatalf("%s: floor/db1/ = %q (%v), want the selection's compaction floor", name, got, ok)
		}
		if _, ok := getString(t, dst.store, "meta/rev"); !ok {
			t.Fatalf("%s: restore staged no revision watermark", name)
		}
		if dst.reloads != 1 {
			t.Fatalf("%s: watermark reloads = %d, want 1", name, dst.reloads)
		}
		if len(dst.opened) != 1 || dst.opened[0] != "db1" {
			t.Fatalf("%s: databases brought into service = %v, want [db1]", name, dst.opened)
		}
		recs, err := lease.SelectedRecords(dst.store, func(k []byte) bool { return bytes.HasPrefix(k, []byte("db1/")) })
		if err != nil {
			t.Fatalf("%s: SelectedRecords: %v", name, err)
		}
		if len(recs) == 0 {
			t.Fatalf("%s: the target holds no lease binding for db1/a", name)
		}

		// The database is now in: a second restore of it is refused.
		var notEmpty *RestoreTargetNotEmptyError
		if _, err := dst.service(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: id, Databases: []string{"db1"}}); !errors.As(err, &notEmpty) {
			t.Fatalf("%s: second restore = %v, want *RestoreTargetNotEmptyError", name, err)
		}
	}
}

// TestStandaloneBackup_DatabaseSelectionRestoreFaults: a fault in any of the
// staged parts (lease reference, compaction floor, watermark, reload) fails
// the restore with a BackupRestoreError and leaves none of the database's
// records on the target: a fault after the commit takes them back out.
func TestStandaloneBackup_DatabaseSelectionRestoreFaults(t *testing.T) {
	ctx := context.Background()
	sink := newMapSink()
	src := newLeaseSource(t)
	sel := standaloneOpts(t)
	sel.Databases = []string{"db1"}
	info, err := src.service(t, sink).CreateBackup(ctx, sel)
	if err != nil {
		t.Fatalf("CreateBackup(db1): %v", err)
	}
	boom := errors.New("boom")
	cases := []struct {
		name      string
		set       func(n *leaseNode)
		committed bool
	}{
		{"lease reference", func(n *leaseNode) { n.leaseRefErr = boom }, false},
		{"compaction floor", func(n *leaseNode) { n.stageFloorErr = boom }, false},
		{"watermark stage", func(n *leaseNode) { n.stageErr = boom }, false},
		{"watermark reload", func(n *leaseNode) { n.reloadErr = boom }, false},
		{"open databases", func(n *leaseNode) { n.openErr = boom }, false},
	}
	for _, tc := range cases {
		dst := newLeaseTarget(t)
		tc.set(dst)
		_, err := dst.service(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Databases: []string{"db1"}})
		var rerr *BackupRestoreError
		if !errors.As(err, &rerr) || !errors.Is(err, boom) {
			t.Fatalf("%s: RestoreBackup = %v, want a *BackupRestoreError wrapping the fault", tc.name, err)
		}
		if _, ok := getString(t, dst.store, "db1/plain"); ok != tc.committed {
			t.Fatalf("%s: db1/plain on the target = %v, want %v", tc.name, ok, tc.committed)
		}
	}
}

// TestBackupTenantKeyErrors pins the messages and wrapping of the strict
// tenant's backup-key errors (DS-11434): the unit stays under the tenant's
// key, never plaintext.
func TestBackupTenantKeyErrors(t *testing.T) {
	plain := (&BackupStrictTenantPlaintextError{TenantID: "acme"}).Error()
	if !strings.Contains(plain, "acme") || !strings.Contains(plain, "never plaintext") {
		t.Fatalf("BackupStrictTenantPlaintextError = %q", plain)
	}
	cause := errors.New("sealed")
	unavail := &BackupTenantKeyUnavailableError{TenantID: "acme", Err: cause}
	if !strings.Contains(unavail.Error(), "acme") || !strings.Contains(unavail.Error(), "sealed") {
		t.Fatalf("BackupTenantKeyUnavailableError = %q", unavail.Error())
	}
	if !errors.Is(unavail, cause) {
		t.Fatal("BackupTenantKeyUnavailableError does not unwrap to its cause")
	}
	if bare := (&BackupTenantKeyUnavailableError{TenantID: "acme"}).Error(); strings.Contains(bare, "sealed") {
		t.Fatalf("BackupTenantKeyUnavailableError without a cause = %q", bare)
	}
}

// TestStandaloneSelection_SystemEnvelopeLeavesOtherUnitsLeaseBindings: the
// system unit's whole-store dump (StoreKey mvcc.StoredSelectionKey, the
// lease table on) leaves out the lease binding of a key another unit
// carries -- a strict barrier tenant's key name would otherwise sit under
// the system envelope -- and keeps the binding of its own key and the
// lease table's other records.
func TestStandaloneSelection_SystemEnvelopeLeavesOtherUnitsLeaseBindings(t *testing.T) {
	tenantKey := []byte("t/strict-a/default/secret-name")
	ownKey := []byte("t/__sys/default/k")
	src := StandaloneUnitSource{
		Unit: BackupUnit{Kind: BackupUnitSystem},
		// mvcc.StoredSelectionKey returns a lease-table key as stored (this
		// package cannot import mvcc).
		StoreKey:   func(stored []byte) ([]byte, bool) { return stored, true },
		Exclude:    [][]byte{[]byte("t/strict-a/")},
		LeaseTable: true,
	}
	_, keep := storeSelection(src)

	binding := func(k []byte) []byte { return append([]byte(lease.TablePrefix+"b/"), k...) }
	if keep(binding(tenantKey)) {
		t.Fatal("the system unit kept the lease binding of a key the strict tenant's unit carries")
	}
	if !keep(binding(ownKey)) {
		t.Fatal("the system unit dropped the lease binding of its own key")
	}
	if !keep([]byte(lease.TablePrefix + "l/\x00\x00\x00\x00\x00\x00\x00\x01")) {
		t.Fatal("the system unit dropped a lease record")
	}
	if bound, ok := lease.BoundKey(binding(tenantKey)); !ok || string(bound) != string(tenantKey) {
		t.Fatalf("BoundKey = %q, %v; want the bound key", bound, ok)
	}
	if _, ok := lease.BoundKey(ownKey); ok {
		t.Fatal("BoundKey took a key outside the lease table for a binding")
	}
}

// snapFailStore is a store whose snapshot cannot be opened.
type snapFailStore struct{ *memory.MemoryStorage }

func (snapFailStore) Snapshot() (storage.Snapshot, error) { return nil, errCaptureFault }

// faultShard is a shard part whose export, prefix read or pin fails as set.
type faultShard struct {
	exportErr error
	readErr   error
}

func (s faultShard) ExportSnapshot(context.Context) ([]byte, error) {
	return []byte("snap"), s.exportErr
}

func (faultShard) ImportSnapshot(context.Context, []byte) error { return nil }

func (s faultShard) ReadPrefixes(context.Context, [][]byte) ([]ShardKeyValue, error) {
	return nil, s.readErr
}

func (faultShard) WriteKeys(context.Context, []ShardKeyValue) error { return nil }

// faultPinner pins a shard part, or fails to; the pinned part's export
// fails with pinnedErr.
type faultPinner struct {
	faultShard
	pinErr    error
	pinnedErr error
}

func (p faultPinner) PinExport(context.Context, bool) (StandaloneShardPin, error) {
	if p.pinErr != nil {
		return nil, p.pinErr
	}
	return faultPin{faultShard{exportErr: p.pinnedErr}}, nil
}

type faultPin struct{ faultShard }

func (faultPin) Close() error { return nil }

// faultCatalog is a unit catalog whose record cannot be read.
type faultCatalog struct{}

func (faultCatalog) ReadRecord(context.Context) ([]byte, error) { return nil, errCaptureFault }

func (faultCatalog) RestoreRecord(context.Context, []byte) error { return nil }

func openFence() BackupFence {
	return BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
}

// loadShard is a shard part for loadUnit: it records what it is given and
// fails its import, emptiness check or revert as set.
type loadShard struct {
	importErr error
	empty     bool
	emptyErr  error
	revertErr error
	reverted  *bool
	written   *[]ShardKeyValue
}

func (s loadShard) ExportSnapshot(context.Context) ([]byte, error) { return nil, nil }

func (s loadShard) ImportSnapshot(context.Context, []byte) error { return s.importErr }

func (s loadShard) ScopeEmpty(context.Context) (bool, error) { return s.empty, s.emptyErr }

func (s loadShard) ReadPrefixes(context.Context, [][]byte) ([]ShardKeyValue, error) {
	return nil, nil
}

func (s loadShard) WriteKeys(_ context.Context, kvs []ShardKeyValue) error {
	if s.written != nil {
		*s.written = append(*s.written, kvs...)
	}
	return nil
}

func (s loadShard) RevertImport(context.Context) error {
	if s.reverted != nil {
		*s.reverted = true
	}
	return s.revertErr
}

// plainShard can neither select databases nor tell its scope apart.
type plainShard struct{}

func (plainShard) ExportSnapshot(context.Context) ([]byte, error) { return nil, nil }

func (plainShard) ImportSnapshot(context.Context, []byte) error { return nil }

// keyedShard selects by the logical key behind a "s:" storage prefix and
// treats "floor:<prefix>" records as compaction floors.
type keyedShard struct{ loadShard }

func (keyedShard) SelectionKey(stored []byte) ([]byte, bool) {
	return bytes.CutPrefix(stored, []byte("s:"))
}

func (keyedShard) FloorPrefix(stored []byte) ([]byte, bool) {
	return bytes.CutPrefix(stored, []byte("floor:"))
}

// restoreCatalog restores records, failing as set.
type restoreCatalog struct{ restoreErr error }

func (restoreCatalog) ReadRecord(context.Context) ([]byte, error) { return nil, nil }

func (c restoreCatalog) RestoreRecord(context.Context, []byte) error { return c.restoreErr }

// removingCatalog also takes a record back, failing as set.
type removingCatalog struct {
	restoreCatalog
	removeErr error
}

func (c removingCatalog) RemoveRecord(context.Context, []byte) error { return c.removeErr }

func records(kv ...string) []byte {
	var buf bytes.Buffer
	for _, s := range kv {
		writeUvarintBytes(&buf, []byte(s))
	}
	return buf.Bytes()
}

func TestLoadUnit_RefusalsAndFaults(t *testing.T) {
	ctx := context.Background()
	unit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	dbUnit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}}
	storePart := records("default/k", "v")
	for name, tc := range map[string]struct {
		src   StandaloneUnitSource
		fence BackupFence
		data  []byte
		want  string
	}{
		"fence": {
			src:   StandaloneUnitSource{Unit: unit},
			fence: BackupFenceFunc(func(context.Context) (func(), error) { return nil, errCaptureFault }),
			want:  errCaptureFault.Error(),
		},
		"scope check fails": {
			src:  StandaloneUnitSource{Unit: unit, Shard: loadShard{emptyErr: errCaptureFault}},
			want: errCaptureFault.Error(),
		},
		"scope not empty": {
			src:  StandaloneUnitSource{Unit: unit, Shard: loadShard{}},
			want: "not empty",
		},
		"existing shard unit without scope check": {
			src:  StandaloneUnitSource{Unit: unit, Shard: plainShard{}},
			want: "not empty",
		},
		"existing shard unit whose store holds records": {
			src: func() StandaloneUnitSource {
				st := memory.NewStorage()
				_ = st.Set([]byte("default/k"), []byte("v"))
				return StandaloneUnitSource{Unit: unit, Shard: loadShard{empty: true}, Store: st}
			}(),
			want: "not empty",
		},
		"malformed parts": {
			src:  StandaloneUnitSource{Unit: unit},
			data: []byte{0x05},
			want: "unit tenant",
		},
		"store part without a store": {
			src:  StandaloneUnitSource{Unit: unit},
			data: encodeUnitParts(storePart, nil, nil, nil),
			want: "part the target unit does not have",
		},
		"shard unit without a shard part": {
			src:  StandaloneUnitSource{Unit: unit, Shard: loadShard{empty: true}},
			data: encodeUnitParts(nil, nil, nil, nil),
			want: "holds no shard part",
		},
		"truncated store key": {
			src:  StandaloneUnitSource{Unit: unit, Store: memory.NewStorage()},
			data: encodeUnitParts([]byte{0x05}, nil, nil, nil),
			want: "restore",
		},
		"truncated store value": {
			src:  StandaloneUnitSource{Unit: unit, Store: memory.NewStorage()},
			data: encodeUnitParts(append(records("default/k"), 0x05), nil, nil, nil),
			want: "restore",
		},
		"shard import": {
			src:  StandaloneUnitSource{Unit: unit, Store: memory.NewStorage(), Shard: loadShard{empty: true, importErr: errCaptureFault}, Created: true},
			data: encodeUnitParts(storePart, []byte("snap"), nil, nil),
			want: errCaptureFault.Error(),
		},
		"catalog restore, revert fails": {
			src: StandaloneUnitSource{Unit: unit, Shard: loadShard{revertErr: errors.New("revert fault")}, Created: true,
				Catalog: restoreCatalog{restoreErr: errCaptureFault}},
			data: encodeUnitParts(nil, []byte("snap"), []byte("record"), nil),
			want: "revert fault",
		},
		"open databases, catalog cannot remove": {
			src: StandaloneUnitSource{Unit: dbUnit, Store: memory.NewStorage(), DatabasePrefix: dbPrefix, Created: true,
				Catalog: restoreCatalog{}, OpenDatabases: func(context.Context, []string) error { return errCaptureFault }},
			data: encodeUnitParts(storePart, nil, []byte("record"), nil),
			want: "cannot remove the restored record",
		},
		"open databases, catalog remove fails": {
			src: StandaloneUnitSource{Unit: dbUnit, Store: memory.NewStorage(), DatabasePrefix: dbPrefix, Created: true,
				Catalog: removingCatalog{removeErr: errors.New("remove fault")}, OpenDatabases: func(context.Context, []string) error { return errCaptureFault }},
			data: encodeUnitParts(storePart, nil, []byte("record"), nil),
			want: "remove fault",
		},
	} {
		t.Run(name, func(t *testing.T) {
			fence := tc.fence
			if fence == nil {
				fence = openFence()
			}
			err := loadUnit(ctx, tc.src, tc.data, fence)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("loadUnit = %v, want an error naming %q", err, tc.want)
			}
		})
	}

	// A created unit whose databases fail to open takes its catalog record
	// back through a catalog that can remove it.
	err := loadUnit(ctx, StandaloneUnitSource{Unit: dbUnit, Store: memory.NewStorage(), DatabasePrefix: dbPrefix, Created: true,
		Catalog: removingCatalog{}, OpenDatabases: func(context.Context, []string) error { return errCaptureFault }},
		encodeUnitParts(storePart, nil, []byte("record"), nil), openFence())
	if !errors.Is(err, errCaptureFault) || strings.Contains(err.Error(), "remove") {
		t.Fatalf("loadUnit = %v, want only the open fault", err)
	}

	// A shard part that reverts its import does so when a later step fails.
	reverted := false
	err = loadUnit(ctx, StandaloneUnitSource{Unit: unit, Shard: loadShard{reverted: &reverted}, Created: true,
		Catalog: restoreCatalog{restoreErr: errCaptureFault}}, encodeUnitParts(nil, []byte("snap"), []byte("record"), nil), openFence())
	if !errors.Is(err, errCaptureFault) || !reverted {
		t.Fatalf("loadUnit = %v (reverted %v), want the catalog fault and a revert", err, reverted)
	}

	// A database selection from a whole-unit backup leaves the unit's
	// vector namespaces out: they belong to no database, so a target with
	// no vector destination still takes the selected database.
	if err := loadUnit(ctx, StandaloneUnitSource{Unit: dbUnit, Store: memory.NewStorage(), DatabasePrefix: dbPrefix},
		encodeUnitParts(storePart, nil, nil, []byte("vectors")), openFence()); err != nil {
		t.Fatalf("loadUnit of a selected database from a backup holding vectors = %v, want nil", err)
	}
}

func TestImportShard_RefusesAndSelects(t *testing.T) {
	ctx := context.Background()
	unit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	dbUnit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}}

	if err := importShard(ctx, StandaloneUnitSource{Unit: unit, Shard: plainShard{}}, []byte(shardWholeMarker+"\x05")); err == nil {
		t.Fatal("importShard took a truncated whole-shard snapshot")
	}
	if err := importShard(ctx, StandaloneUnitSource{Unit: dbUnit, Shard: plainShard{}, DatabasePrefix: dbPrefix}, []byte("snap")); err == nil ||
		!strings.Contains(err.Error(), "restore the tenant without databases") {
		t.Fatalf("importShard of a whole snapshot into databases = %v", err)
	}
	if err := importShard(ctx, StandaloneUnitSource{Unit: unit, Shard: plainShard{}}, []byte(shardDatabasesMarker)); err == nil ||
		!strings.Contains(err.Error(), "cannot select databases") {
		t.Fatalf("importShard of database records into a plain shard = %v", err)
	}
	for _, bad := range [][]byte{{0x05}, append(records("k"), 0x05)} {
		data := append([]byte(shardDatabasesMarker), bad...)
		if err := importShard(ctx, StandaloneUnitSource{Unit: unit, Shard: loadShard{}}, data); err == nil {
			t.Fatalf("importShard took malformed records %q", bad)
		}
	}

	// A selection keeps the records whose logical key it names, the floors
	// over its prefixes and the lease bindings of its keys.
	var written []ShardKeyValue
	shard := keyedShard{loadShard{written: &written}}
	binding := lease.TablePrefix + "b/default/k"
	data := append([]byte(shardDatabasesMarker), records(
		"s:default/k", "v1",
		"s:other/k", "v2",
		"raw", "v3",
		"floor:default/", "f1",
		"floor:other/", "f2",
		binding, "\x00\x00\x00\x00\x00\x00\x00\x01",
	)...)
	if err := importShard(ctx, StandaloneUnitSource{Unit: dbUnit, Shard: shard, DatabasePrefix: dbPrefix}, data); err != nil {
		t.Fatalf("importShard: %v", err)
	}
	got := map[string]bool{}
	for _, kv := range written {
		got[string(kv.Key)] = true
	}
	for _, k := range []string{"s:default/k", "floor:default/"} {
		if !got[k] {
			t.Fatalf("selection lost %q: %v", k, got)
		}
	}
	for _, k := range []string{"s:other/k", "raw", "floor:other/"} {
		if got[k] {
			t.Fatalf("selection kept %q: %v", k, got)
		}
	}
}

// TestStandaloneBackup_CreateTenantKeyFaults: a backup whose tenant key,
// catalog or sink fails returns the fault, and is on record as failed once
// its capture has begun.
func TestStandaloneBackup_CreateTenantKeyFaults(t *testing.T) {
	ctx := context.Background()
	unitsService := func(p *LocalUnitProvider, opts ...BackupServiceOption) *BackupService {
		return mustNewBackupService(t, nil, append([]BackupServiceOption{WithStandaloneUnits(p)}, opts...)...).(*BackupService)
	}
	acmeProvider := func() *LocalUnitProvider {
		return NewLocalUnitProvider(openFence(), fixedSources(tenantSource("acme", memory.NewStorage())), "")
	}
	ident := func(b []byte) ([]byte, error) { return append([]byte(nil), b...), nil }
	var ku *BackupTenantKeyUnavailableError
	var ce *BackupCreateError

	svc := unitsService(acmeProvider())
	opts := standaloneOpts(t)
	opts.Encryption = "rot13"
	var inv *BackupInvalidEncryptionError
	if _, err := svc.CreateBackup(ctx, opts); !errors.As(err, &inv) {
		t.Fatalf("unknown encryption = %v, want *BackupInvalidEncryptionError", err)
	}

	lookupFails := acmeProvider().WithTenantKeys(func(context.Context, string) (*TenantUnitKey, error) { return nil, errCaptureFault })
	if _, err := unitsService(lookupFails).CreateBackup(ctx, BackupOptions{Destination: "local", Encryption: EncryptionNone}); !errors.As(err, &ku) {
		t.Fatalf("plaintext backup with a failing key lookup = %v, want *BackupTenantKeyUnavailableError", err)
	}
	if _, err := unitsService(lookupFails).CreateBackup(ctx, standaloneOpts(t)); !errors.As(err, &ku) {
		t.Fatalf("backup with a failing key lookup = %v, want *BackupTenantKeyUnavailableError", err)
	}

	unlisted := NewLocalUnitProvider(openFence(), func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault }, "")
	if _, err := unitsService(unlisted).CreateBackup(ctx, standaloneOpts(t)); !errors.As(err, &ce) || !errors.Is(err, errCaptureFault) {
		t.Fatalf("backup when the units cannot be listed = %v", err)
	}

	opts = standaloneOpts(t)
	opts.KeyRef = filepath.Join(t.TempDir(), "missing.key")
	if info, err := svc.CreateBackup(ctx, opts); err == nil || info != nil {
		t.Fatalf("backup under a missing key = %v, %v", info, err)
	}

	// A capture that fails leaves a failed backup on record.
	src := tenantSource("acme", memory.NewStorage())
	src.Catalog = faultCatalog{}
	info, err := unitsService(NewLocalUnitProvider(openFence(), fixedSources(src), "")).CreateBackup(ctx, standaloneOpts(t))
	if !errors.As(err, &ce) || !errors.Is(err, errCaptureFault) || info == nil || info.Status != BackupStatusFailed || info.ErrorMessage == "" {
		t.Fatalf("backup whose capture fails = %+v, %v", info, err)
	}

	// The key resolved at the cut seals the unit; a wrap that fails there
	// fails the backup.
	wrapFails := acmeProvider().WithTenantKeys(func(context.Context, string) (*TenantUnitKey, error) {
		return &TenantUnitKey{KeyID: "k", Wrap: func([]byte) ([]byte, error) { return nil, errCaptureFault }, Unwrap: ident}, nil
	})
	info, err = unitsService(wrapFails).CreateBackup(ctx, standaloneOpts(t))
	if !errors.As(err, &ku) || info == nil || info.Status != BackupStatusFailed {
		t.Fatalf("backup whose tenant key cannot wrap = %+v, %v", info, err)
	}

	info, err = unitsService(acmeProvider(), WithBackupSink(failingSink{newMapSink()})).CreateBackup(ctx, standaloneOpts(t))
	if !errors.Is(err, errCaptureFault) || info == nil || info.Status != BackupStatusFailed {
		t.Fatalf("backup whose sink write fails = %+v, %v", info, err)
	}
}

func TestStandaloneBackup_RestoreFaults(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	svc := newStandaloneService(t, src, sink)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	target := newStandaloneService(t, newStandaloneNode(t), sink)

	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: "no-such-backup"}); err == nil {
		t.Fatal("RestoreBackup of an unknown backup succeeded")
	}

	artifacts := sink.shards[info.ID]
	var id uint64
	for k := range artifacts {
		id = k
		break
	}
	stored := artifacts[id]
	artifacts[id] = append(append([]byte(nil), stored...), 0x00)
	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, ValidateFirst: true}); err == nil {
		t.Fatal("RestoreBackup validated a tampered unit")
	}
	var vf *BackupVerificationFailedError
	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); !errors.As(err, &vf) {
		t.Fatalf("RestoreBackup of a tampered unit = %v, want *BackupVerificationFailedError", err)
	}
	delete(artifacts, id)
	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); !errors.As(err, &vf) {
		t.Fatalf("RestoreBackup of a missing unit = %v, want *BackupVerificationFailedError", err)
	}
	artifacts[id] = stored
	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("RestoreBackup of the intact backup: %v", err)
	}
}

// bareUnits hides every method of a unit provider beyond the interface, so
// the service holds no tenant keys through it.
type bareUnits struct{ StandaloneUnitProvider }

func TestLocalUnitProvider_RestoreTargetFaults(t *testing.T) {
	ctx := context.Background()
	failing := func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault }
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	fresh := BackupUnit{Kind: BackupUnitTenant, TenantID: "fresh"}

	p := NewLocalUnitProvider(openFence(), failing, "")
	if err := p.RestoreUnit(ctx, acme, []byte{0x05}); err == nil {
		t.Fatal("RestoreUnit took malformed unit parts")
	}
	if err := p.RestoreUnit(ctx, acme, encodeUnitParts(nil, nil, nil, nil)); !errors.Is(err, errCaptureFault) {
		t.Fatalf("RestoreUnit = %v, want the sources fault", err)
	}
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{acme}, false); !errors.Is(err, errCaptureFault) {
		t.Fatalf("CheckRestoreTargets = %v, want the sources fault", err)
	}

	// A tenant already on the target whose databases sat in the shared
	// store does not take a unit captured from a tenant of its own host.
	shared := tenantSource("acme", memory.NewStorage())
	shared.Unit.SharedStore = true
	p = NewLocalUnitProvider(openFence(), fixedSources(shared), "")
	var notEmpty *RestoreTargetNotEmptyError
	if err := p.RestoreUnit(ctx, acme, encodeUnitParts(nil, nil, nil, nil)); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit across store kinds = %v, want *RestoreTargetNotEmptyError", err)
	}
	var nf *BackupUnitNotFoundError
	if err := p.RestoreUnit(ctx, BackupUnit{Kind: BackupUnitSystem}, encodeUnitParts(nil, nil, nil, nil)); !errors.As(err, &nf) {
		t.Fatalf("RestoreUnit of a unit the sources lack = %v, want *BackupUnitNotFoundError", err)
	}

	// A unit the restore would create is checked against the node's claims.
	var claimed []string
	p = NewLocalUnitProvider(openFence(), fixedSources(), "").WithClaimCheck(func(_ context.Context, u BackupUnit) error {
		claimed = append(claimed, u.TenantID)
		if u.TenantID == "acme" {
			return errCaptureFault
		}
		return nil
	})
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{fresh}, false); err != nil || len(claimed) != 1 {
		t.Fatalf("CheckRestoreTargets of a free id = %v (claims %v)", err, claimed)
	}
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{fresh, acme}, false); !errors.Is(err, errCaptureFault) {
		t.Fatalf("CheckRestoreTargets of a claimed id = %v, want the claim's refusal", err)
	}

	// An existing shard unit whose scope cannot be checked is refused.
	src := tenantSource("acme", nil)
	src.Shard = loadShard{emptyErr: errCaptureFault}
	p = NewLocalUnitProvider(openFence(), fixedSources(src), "")
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{acme}, false); !errors.Is(err, errCaptureFault) {
		t.Fatalf("CheckRestoreTargets = %v, want the scope fault", err)
	}
}

func TestLocalUnitProvider_RestoreAuditRefusals(t *testing.T) {
	ctx := context.Background()
	p := NewLocalUnitProvider(openFence(), fixedSources(), "")
	if err := p.RestoreAudit(ctx, nil); err != nil {
		t.Fatalf("RestoreAudit of no trail = %v", err)
	}
	var re *BackupRestoreError
	if err := p.RestoreAudit(ctx, []byte("trail")); !errors.As(err, &re) {
		t.Fatalf("RestoreAudit on a node without a trail = %v, want *BackupRestoreError", err)
	}
	p = NewLocalUnitProvider(openFence(), fixedSources(), filepath.Join(t.TempDir(), "audit.trail"))
	if err := p.RestoreAudit(ctx, []byte("trail")); err != nil {
		t.Fatalf("RestoreAudit = %v", err)
	}
	var notEmpty *RestoreTargetNotEmptyError
	if err := p.RestoreAudit(ctx, []byte("again")); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreAudit over a trail = %v, want *RestoreTargetNotEmptyError", err)
	}
}

func TestBackupService_TenantUnitKeyRefusals(t *testing.T) {
	ctx := context.Background()
	ident := func(b []byte) ([]byte, error) { return append([]byte(nil), b...), nil }
	service := func(keys TenantUnitKeyFunc) *BackupService {
		p := NewLocalUnitProvider(openFence(), fixedSources(tenantSource("acme", memory.NewStorage())), "")
		if keys != nil {
			p = p.WithTenantKeys(keys)
		}
		return mustNewBackupService(t, nil, WithStandaloneUnits(p)).(*BackupService)
	}
	mu := backupManifestUnit{Kind: BackupUnitTenant, TenantID: "acme", WrappedDEK: make([]byte, dekLength)}
	var ku *BackupTenantKeyUnavailableError

	bare := mustNewBackupService(t, nil, WithStandaloneUnits(bareUnits{NewLocalUnitProvider(openFence(), fixedSources(), "")})).(*BackupService)
	if key, err := bare.tenantUnitKey(ctx, "acme"); key != nil || err != nil {
		t.Fatalf("tenantUnitKey without tenant keys = %v, %v", key, err)
	}

	for name, keys := range map[string]TenantUnitKeyFunc{
		"lookup fails": func(context.Context, string) (*TenantUnitKey, error) { return nil, errCaptureFault },
		"unavailable": func(context.Context, string) (*TenantUnitKey, error) {
			return nil, &BackupTenantKeyUnavailableError{TenantID: "acme"}
		},
		"no unwrap": func(context.Context, string) (*TenantUnitKey, error) {
			return &TenantUnitKey{KeyID: "k", Wrap: ident}, nil
		},
		"unwrap fails": func(context.Context, string) (*TenantUnitKey, error) {
			return &TenantUnitKey{KeyID: "k", Wrap: ident, Unwrap: func([]byte) ([]byte, error) { return nil, errCaptureFault }}, nil
		},
		"unwrapped key is no AES key": func(context.Context, string) (*TenantUnitKey, error) {
			return &TenantUnitKey{KeyID: "k", Wrap: ident, Unwrap: func([]byte) ([]byte, error) { return []byte("short"), nil }}, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			if gcm, err := service(keys).openTenantUnitKey(ctx, mu); gcm != nil || !errors.As(err, &ku) || ku.TenantID != "acme" {
				t.Fatalf("openTenantUnitKey = %v, %v; want *BackupTenantKeyUnavailableError", gcm, err)
			}
		})
	}
	strict := func(context.Context, string) (*TenantUnitKey, error) {
		return &TenantUnitKey{KeyID: "k", Wrap: ident, Unwrap: ident}, nil
	}
	if gcm, err := service(strict).openTenantUnitKey(ctx, mu); err != nil || gcm == nil {
		t.Fatalf("openTenantUnitKey = %v, %v", gcm, err)
	}

	if _, err := tenantEnvelope(&TenantUnitKey{Wrap: func([]byte) ([]byte, error) { return nil, errCaptureFault }}, "acme"); !errors.As(err, &ku) || !errors.Is(err, errCaptureFault) {
		t.Fatalf("tenantEnvelope with a failing wrap = %v", err)
	}

	// A plaintext backup is checked against every tenant it selects.
	lookupFails := func(context.Context, string) (*TenantUnitKey, error) { return nil, errCaptureFault }
	if err := service(lookupFails).refuseStrictPlaintext(ctx, BackupOptions{}); !errors.As(err, &ku) {
		t.Fatalf("refuseStrictPlaintext with a failing key lookup = %v", err)
	}
	var nf *BackupUnitNotFoundError
	if err := service(strict).refuseStrictPlaintext(ctx, BackupOptions{Tenants: []string{"nobody"}}); !errors.As(err, &nf) {
		t.Fatalf("refuseStrictPlaintext of an unknown tenant = %v", err)
	}
	failing := NewLocalUnitProvider(openFence(), func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault }, "")
	svc := mustNewBackupService(t, nil, WithStandaloneUnits(failing)).(*BackupService)
	var ce *BackupCreateError
	if err := svc.refuseStrictPlaintext(ctx, BackupOptions{}); !errors.As(err, &ce) || !errors.Is(err, errCaptureFault) {
		t.Fatalf("refuseStrictPlaintext when the units cannot be listed = %v", err)
	}
}

// steppingVectors is a vector store a write reaches between any two of its
// exports: each export call returns its tenants at the store's current
// version and a vector write then moves the version on. A vector write
// does not wait on any unit's write fence, so only one export call is one
// point of the store.
type steppingVectors struct {
	mu      sync.Mutex
	version int
}

func (v *steppingVectors) ExportTenantVectors(_ context.Context, tenantID string) ([]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := fmt.Sprintf("%s@%d", tenantID, v.version)
	v.version++
	return []byte(out), nil
}

func (v *steppingVectors) ExportTenantsVectors(_ context.Context, tenantIDs []string) ([][]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := make([][]byte, len(tenantIDs))
	for i, id := range tenantIDs {
		out[i] = []byte(fmt.Sprintf("%s@%d", id, v.version))
	}
	v.version++
	return out, nil
}

func (v *steppingVectors) ImportTenantVectors(context.Context, string, []byte) (func(context.Context) error, error) {
	return func(context.Context) error { return nil }, nil
}

// porterVectorPart binds a TenantVectorPorter to one tenant, as a node's
// units do.
type porterVectorPart struct {
	porter   TenantVectorPorter
	tenantID string
}

func (p porterVectorPart) Export(ctx context.Context) ([]byte, error) {
	return p.porter.ExportTenantVectors(ctx, p.tenantID)
}

func (p porterVectorPart) Import(ctx context.Context, data []byte) (func(context.Context) error, error) {
	return p.porter.ImportTenantVectors(ctx, p.tenantID, data)
}

func (p porterVectorPart) TenantVectors() (TenantVectorPorter, string) { return p.porter, p.tenantID }

// A capture of several units takes their vector parts at one point of the
// vector store, so a vector write between two units' exports cannot show
// in one unit's part without the writes before it in another's.
func TestStandaloneBackup_VectorPartsAreOnePointOfTheVectorStore(t *testing.T) {
	ctx := context.Background()
	vectors := &steppingVectors{}
	stores := map[string]storage.Storage{"": memory.NewStorage(), "acme": memory.NewStorage()}
	sources := func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return []StandaloneUnitSource{
			{Unit: BackupUnit{Kind: BackupUnitSystem}, Store: stores[""], VectorPart: porterVectorPart{vectors, "system"}},
			{Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}, Store: stores["acme"], VectorPart: porterVectorPart{vectors, "acme"}},
		}, nil
	}
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	p := NewLocalUnitProvider(fence, sources, filepath.Join(t.TempDir(), "audit.trail"))

	capture, err := p.Capture(ctx, []BackupUnit{{Kind: BackupUnitSystem}, {Kind: BackupUnitTenant, TenantID: "acme"}})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	got := map[string]string{}
	for _, u := range capture.Units {
		_, _, _, vectorPart, err := decodeUnitParts(u.Data)
		if err != nil {
			t.Fatalf("decode unit %s: %v", u.Unit.Name(), err)
		}
		got[u.Unit.Name()] = string(vectorPart)
	}
	want := map[string]string{BackupUnit{Kind: BackupUnitSystem}.Name(): "system@0", BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}.Name(): "acme@0"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("vector parts = %v; want %v (one point of the vector store)", got, want)
	}
}

// TestLocalUnitProvider_CapturePartFaults checks the faults of every part a
// unit is captured with: its key, catalog record, shard and store.
func TestLocalUnitProvider_CapturePartFaults(t *testing.T) {
	ctx := context.Background()
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	acmeDB := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}}
	for name, tc := range map[string]struct {
		fence   BackupFence
		sources func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error)
		keys    TenantUnitKeyFunc
		audit   func(t *testing.T) string
		units   []BackupUnit
		want    func(error) bool
	}{
		"sources fail": {
			sources: func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault },
			want:    func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"sources fail at the cut": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				calls := 0
				return func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
					calls++
					if calls > 1 {
						return nil, errCaptureFault
					}
					return []StandaloneUnitSource{tenantSource("acme", memory.NewStorage())}, nil
				}
			}(),
			want: func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"unknown unit": {
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			units:   []BackupUnit{{Kind: BackupUnitTenant, TenantID: "nobody"}},
			want: func(err error) bool {
				var nf *BackupUnitNotFoundError
				return errors.As(err, &nf)
			},
		},
		"vector namespaces": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", memory.NewStorage())
				src.Vectors = []string{"zeta", "alpha"}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acme},
			want: func(err error) bool {
				var ve *BackupVectorStoreError
				return errors.As(err, &ve) && ve.Namespace == "alpha" && strings.Contains(ve.Error(), "alpha")
			},
		},
		"catalog record": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", memory.NewStorage())
				src.Catalog = faultCatalog{}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acme},
			want:  func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"fence": {
			fence:   BackupFenceFunc(func(context.Context) (func(), error) { return nil, errCaptureFault }),
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			units:   []BackupUnit{acme},
			want:    func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"tenant key fails": {
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			keys:    func(context.Context, string) (*TenantUnitKey, error) { return nil, errCaptureFault },
			units:   []BackupUnit{acme},
			want: func(err error) bool {
				var ku *BackupTenantKeyUnavailableError
				return errors.As(err, &ku) && ku.TenantID == "acme" && errors.Is(err, errCaptureFault)
			},
		},
		"tenant key unavailable": {
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			keys: func(context.Context, string) (*TenantUnitKey, error) {
				return nil, &BackupTenantKeyUnavailableError{TenantID: "acme"}
			},
			units: []BackupUnit{acme},
			want: func(err error) bool {
				var ku *BackupTenantKeyUnavailableError
				return errors.As(err, &ku) && ku.Err == nil
			},
		},
		"tenant key without unwrap": {
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			keys: func(context.Context, string) (*TenantUnitKey, error) {
				return &TenantUnitKey{KeyID: "k", Wrap: func(b []byte) ([]byte, error) { return b, nil }}, nil
			},
			units: []BackupUnit{acme},
			want: func(err error) bool {
				var ku *BackupTenantKeyUnavailableError
				return errors.As(err, &ku)
			},
		},
		"pin": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", nil)
				src.Shard = faultPinner{pinErr: errCaptureFault}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acme},
			want:  func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"pinned export": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", nil)
				src.Shard = faultPinner{pinnedErr: errCaptureFault}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acme},
			want:  func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"shard export": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", nil)
				src.Shard = faultShard{exportErr: errCaptureFault}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acme},
			want:  func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"whole shard database keys": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", nil)
				src.Shard = faultShard{readErr: errCaptureFault}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acme},
			want:  func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"selected shard database keys": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", nil)
				src.Shard = faultShard{readErr: errCaptureFault}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acmeDB},
			want:  func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"store snapshot": {
			sources: fixedSources(tenantSource("acme", snapFailStore{memory.NewStorage()})),
			units:   []BackupUnit{acme},
			want:    func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"audit trail stat": {
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			audit: func(t *testing.T) string {
				file := filepath.Join(t.TempDir(), "file")
				if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
				return filepath.Join(file, "audit.trail")
			},
			units: []BackupUnit{acme},
			want:  func(err error) bool { return err != nil && !errors.Is(err, os.ErrNotExist) },
		},
		"audit trail read": {
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			audit: func(t *testing.T) string {
				dir := filepath.Join(t.TempDir(), "trail")
				if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o700); err != nil {
					t.Fatal(err)
				}
				return dir
			},
			units: []BackupUnit{acme},
			want:  func(err error) bool { return err != nil },
		},
	} {
		t.Run(name, func(t *testing.T) {
			fence := tc.fence
			if fence == nil {
				fence = openFence()
			}
			audit := ""
			if tc.audit != nil {
				audit = tc.audit(t)
			}
			p := NewLocalUnitProvider(fence, tc.sources, audit)
			if tc.keys != nil {
				p = p.WithTenantKeys(tc.keys)
			}
			c, err := p.Capture(ctx, tc.units)
			if c != nil || !tc.want(err) {
				t.Fatalf("Capture = %v, %v", c, err)
			}
		})
	}
}

// TestStandaloneBackup_Refusals: a request a standalone node does not take
// is refused before anything is captured or recorded.
func TestStandaloneBackup_Refusals(t *testing.T) {
	ctx := context.Background()
	svc := newUnitsService(t, captureFunc(func(context.Context, []BackupUnit) (*StandaloneCapture, error) {
		t.Error("a refused backup captured the node")
		return nil, errCaptureFault
	}))
	key := writeTestKeyFile(t, 41)
	for name, tc := range map[string]struct {
		opts BackupOptions
		want error
	}{
		"shard ids":           {BackupOptions{Destination: "local", KeyRef: key, ShardIDs: []uint64{1}}, &BackupAddressingModeError{Field: "shard_ids", Mode: BackupRunModeStandalone}},
		"plaintext":           {BackupOptions{Destination: "local", Encryption: EncryptionNone}, &BackupEncryptionRequiredError{Mode: BackupRunModeStandalone}},
		"plaintext and a key": {BackupOptions{Destination: "local", Encryption: EncryptionNone, KeyRef: key}, &BackupEncryptionRequiredError{Mode: BackupRunModeStandalone}},
		"no key":              {BackupOptions{Destination: "local"}, &BackupEncryptionRequiredError{Mode: BackupRunModeStandalone}},
		"aes256 without key":  {BackupOptions{Destination: "local", Encryption: EncryptionAES256}, &BackupEncryptionKeyRequiredError{}},
		"unknown encryption":  {BackupOptions{Destination: "local", Encryption: "rot13", KeyRef: key}, &BackupInvalidEncryptionError{Encryption: "rot13"}},
	} {
		if info, err := svc.CreateBackup(ctx, tc.opts); info != nil || !reflect.DeepEqual(err, tc.want) {
			t.Errorf("%s: CreateBackup = %+v, %v; want %v", name, info, err, tc.want)
		}
	}
	var failed *BackupDecryptionFailedError
	if info, err := svc.CreateBackup(ctx, BackupOptions{Destination: "local", KeyRef: "missing.key"}); info != nil || !errors.As(err, &failed) {
		t.Errorf("missing key: CreateBackup = %+v, %v; want *BackupDecryptionFailedError", info, err)
	}
	if list, err := svc.ListBackups(ctx); err != nil || len(list) != 0 {
		t.Errorf("ListBackups = %v, %v; want no refused backup recorded", list, err)
	}

	if got, want := (&BackupAddressingModeError{Field: "shard_ids", Mode: BackupRunModeStandalone}).Error(), "service: shard_ids is not accepted in mode standalone"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if got, want := (&BackupEncryptionRequiredError{Mode: BackupRunModeStandalone}).Error(), "service: a standalone node's backups are always encrypted (aes256); supply a key reference"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

// TestStandaloneBackup_CreateFaults: a whole-node backup that fails once it
// has begun returns the fault, and leaves a failed backup on record.
func TestStandaloneBackup_CreateFaults(t *testing.T) {
	acme := newStandaloneNode(t, "acme").provider()
	var cancel context.CancelFunc // ends the running case's request
	wrapped := func(failFrom int) BackupServiceOption {
		return WithKeyWrapProvider(&failingWrap{failFrom: failFrom})
	}
	for name, tc := range map[string]struct {
		units StandaloneUnitProvider
		opts  []BackupServiceOption
		want  error
		says  string
	}{
		"the units cannot be listed": {
			units: NewLocalUnitProvider(BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil }),
				func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault }, ""),
			want: errCaptureFault,
		},
		"the capture fails": {
			units: captureFunc(func(context.Context, []BackupUnit) (*StandaloneCapture, error) {
				return nil, &BackupCreateError{Err: errCaptureFault}
			}),
			want: errCaptureFault,
		},
		"the request ends after the capture": {
			units: captureFunc(func(ctx context.Context, units []BackupUnit) (*StandaloneCapture, error) {
				defer cancel()
				return acme.Capture(ctx, units)
			}),
			want: context.Canceled,
		},
		// The first wrap is the backup's key, the second the tenant's.
		"a tenant's key cannot be wrapped": {units: acme, opts: []BackupServiceOption{wrapped(2)}, want: errCaptureFault, says: "unit tenant/acme"},
		"the sink fails":                   {units: acme, opts: []BackupServiceOption{WithBackupSink(failingSink{newMapSink()})}, want: errCaptureFault, says: "write the backup"},
	} {
		t.Run(name, func(t *testing.T) {
			svc := newUnitsService(t, tc.units, tc.opts...)
			opts := standaloneOpts(t)
			if svc.keyWrapExtra != nil {
				opts.KeyProviderID = svc.keyWrapExtra.ProviderID()
			}
			var ctx context.Context
			ctx, cancel = context.WithCancel(context.Background())
			defer cancel()
			info, err := svc.CreateBackup(ctx, opts)
			var ce *BackupCreateError
			if !errors.As(err, &ce) || !errors.Is(err, tc.want) || !strings.Contains(err.Error(), tc.says) {
				t.Fatalf("CreateBackup = %v, want a *BackupCreateError of %v saying %q", err, tc.want, tc.says)
			}
			if strings.Count(err.Error(), "backup creation failed") != 1 {
				t.Errorf("the error repeats itself: %v", err)
			}
			if info == nil || info.Status != BackupStatusFailed || info.ErrorMessage == "" {
				t.Fatalf("info = %+v, want a failed backup", info)
			}
			svc.mu.RLock()
			entry := svc.backups[info.ID]
			svc.mu.RUnlock()
			if entry == nil || entry.info.Status != BackupStatusFailed || entry.shards != nil {
				t.Errorf("the record = %+v, want a failed backup without data", entry)
			}
		})
	}
}
