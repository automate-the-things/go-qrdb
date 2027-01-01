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
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"

	"github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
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

// memShard is a tenant shard part that cannot be pinned: its snapshot, and
// its databases' records by key.
type memShard struct {
	snapshot           string
	kv                 map[string]string
	exportErr, readErr error
	// onExport runs when an export of the shard, or of a pin of it, starts.
	onExport func()
}

func (m *memShard) ExportSnapshot(ctx context.Context) ([]byte, error) {
	if m.onExport != nil {
		m.onExport()
	}
	return []byte(m.snapshot), errors.Join(m.exportErr, ctx.Err())
}

func (m *memShard) ImportSnapshot(context.Context, []byte) error {
	return errors.New("this shard is only captured")
}

// targetShard is a tenant shard part a restore writes. An import that fails
// leaves part of its snapshot behind until it is taken back.
type targetShard struct {
	snapshot                       string
	importErr, revertErr, emptyErr error
	// onImport and onRevert run when an import, or its undoing, starts.
	onImport, onRevert func()
	imports, reverts   int
}

func (s *targetShard) ExportSnapshot(context.Context) ([]byte, error) {
	return []byte(s.snapshot), nil
}

func (s *targetShard) ImportSnapshot(ctx context.Context, data []byte) error {
	s.imports++
	if s.onImport != nil {
		s.onImport()
	}
	if err := errors.Join(s.importErr, ctx.Err()); err != nil {
		s.snapshot = string(data[:1])
		return err
	}
	s.snapshot = string(data)
	return nil
}

func (s *targetShard) ScopeEmpty(context.Context) (bool, error) {
	return s.snapshot == "", s.emptyErr
}

func (s *targetShard) RevertImport(ctx context.Context) error {
	s.reverts++
	if s.onRevert != nil {
		s.onRevert()
	}
	if err := errors.Join(s.revertErr, ctx.Err()); err != nil {
		return err
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return errors.New("the undoing of an import may hold the write fence for ever")
	}
	s.snapshot = ""
	return nil
}

// onShards is n's provider with every tenant on a shard of its own, those of
// shards and an empty one for a tenant it does not name.
func onShards(n *standaloneNode, shards map[string]*targetShard) *LocalUnitProvider {
	p := n.provider()
	p.sources = func(ctx context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
		srcs, err := n.sources(ctx, create)
		for i := range srcs {
			if id := srcs[i].Unit.TenantID; id != "" {
				if shards[id] == nil {
					shards[id] = &targetShard{}
				}
				srcs[i].Shard = shards[id]
			}
		}
		return srcs, err
	}
	return p
}

func (m *memShard) ReadPrefixes(_ context.Context, prefixes [][]byte) ([]ShardKeyValue, error) {
	var out []ShardKeyValue
	for k, v := range m.kv {
		if hasAnyKeyPrefix([]byte(k), prefixes) {
			out = append(out, ShardKeyValue{Key: []byte(k), Value: []byte(v)})
		}
	}
	return out, m.readErr
}

// pinnedShard is a tenant shard part that can be pinned. It counts its open
// pins.
type pinnedShard struct {
	memShard
	pinErr, closeErr error
	// noPin gives no pin, and blindPin one that cannot read by key.
	noPin, blindPin bool
	pins, open      int
}

func (s *pinnedShard) PinExport(_ context.Context, snapshot bool) (StandaloneShardPin, error) {
	if s.pinErr != nil || s.noPin {
		return nil, s.pinErr
	}
	s.pins++
	s.open++
	pin := &shardPin{memShard: s.memShard, s: s}
	pin.kv = maps.Clone(s.kv)
	if !snapshot {
		pin.exportErr = errors.New("the shard was pinned without its snapshot")
	}
	if s.blindPin {
		return struct{ StandaloneShardPin }{pin}, nil
	}
	return pin, nil
}

type shardPin struct {
	memShard
	s *pinnedShard
}

func (p *shardPin) Close() error {
	p.s.open--
	return p.s.closeErr
}

// shardPartOf decodes what a capture holds for a unit: its store's records,
// and its shard part.
func shardPartOf(t *testing.T, data []byte) (map[string]string, string) {
	t.Helper()
	_, shard, catalog, vectors, err := decodeUnitParts(data)
	if err != nil || len(catalog)+len(vectors) != 0 {
		t.Fatalf("decodeUnitParts = %q, %q, %v; want a store and a shard part", catalog, vectors, err)
	}
	return unitRecords(t, data), string(shard)
}

// wholeShardPart is the shard part of a snapshot and the records kv.
func wholeShardPart(snapshot string, kv ...string) string {
	return shardWholeMarker + string(storeRecords(append([]string{snapshot}, kv...)...))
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
		// shard, when set, is the shard part of tenant acme, and cancel
		// ends the capture's context when it is exported.
		shard  *pinnedShard
		cancel bool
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
			units: []BackupUnit{acme}, text: "backup unit tenant/acme not found",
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
		"unknown unit":     {units: []BackupUnit{acme, {Kind: BackupUnitTenant, TenantID: "nobody"}}, text: "backup unit tenant/nobody not found"},
		"requested twice":  {units: []BackupUnit{acme, acme}, text: "unit tenant/acme is requested twice"},
		"unknown database": {units: acmeDB("default", "lost"), text: "backup unit tenant/acme/lost not found"},
		"unplaced database": {
			sources: func(acme, _ StandaloneUnitSource) unitSources {
				acme.DatabasePrefix = nil
				return fixedSources(acme)
			},
			audit: trailFile, units: acmeDB("default"), text: "unit tenant/acme: its databases cannot be selected by key",
		},
		"fence":          {fenceErr: errCaptureFault, want: errCaptureFault, text: "write fence"},
		"store snapshot": {second: snapStore{snapErr: errCaptureFault}, want: errCaptureFault, text: "unit tenant/beta: open its snapshot"},
		"store dump":     {first: snapStore{iterErr: errCaptureFault}, audit: trailFile, want: errCaptureFault, text: "unit tenant/acme: dump its records"},
		"snapshot close": {first: snapStore{closeErr: errCaptureFault}, want: errCaptureFault, text: "unit tenant/acme: close its snapshot"},
		"pin":            {shard: &pinnedShard{pinErr: errCaptureFault}, want: errCaptureFault, text: "unit tenant/acme: pin its shard"},
		"no pin":         {shard: &pinnedShard{noPin: true}, text: "unit tenant/acme: its shard gave no pin"},
		"pin that cannot read by key": {
			shard: &pinnedShard{memShard: memShard{snapshot: "s"}, blindPin: true},
			text:  "unit tenant/acme: its pinned shard cannot read its databases by key",
		},
		"pinned export": {
			shard: &pinnedShard{memShard: memShard{snapshot: "s", exportErr: errCaptureFault}},
			want:  errCaptureFault, text: "unit tenant/acme: export its shard",
		},
		"pinned export cancelled": {
			shard: &pinnedShard{memShard: memShard{snapshot: "s"}}, cancel: true,
			want: context.Canceled, text: "unit tenant/acme: export its shard",
		},
		"pinned export empty": {shard: &pinnedShard{}, text: "unit tenant/acme: export its shard: the snapshot is empty"},
		"pinned database keys": {
			shard: &pinnedShard{memShard: memShard{snapshot: "s", readErr: errCaptureFault}},
			want:  errCaptureFault, text: "unit tenant/acme: read its shard's databases",
		},
		"pinned database without a prefix": {
			shard: &pinnedShard{memShard: memShard{snapshot: "s"}},
			sources: func(acme, _ StandaloneUnitSource) unitSources {
				acme.DatabasePrefix = func(string) [][]byte { return nil }
				return fixedSources(acme)
			},
			text: `database "default" has no key prefix`,
		},
		"pin close": {
			shard: &pinnedShard{memShard: memShard{snapshot: "s"}, closeErr: errCaptureFault},
			want:  errCaptureFault, text: "unit tenant/acme: release its shard's pin",
		},
		"store snapshot after a pin": {
			shard: &pinnedShard{memShard: memShard{snapshot: "s"}}, second: snapStore{snapErr: errCaptureFault},
			want: errCaptureFault, text: "unit tenant/beta: open its snapshot",
		},
		"audit trail after a pin": {
			shard: &pinnedShard{memShard: memShard{snapshot: "s"}},
			audit: func(t *testing.T) string { return t.TempDir() }, text: "is not a regular file",
		},
		"store dump before the pinned export": {
			shard: &pinnedShard{memShard: memShard{snapshot: "s"}}, first: snapStore{iterErr: errCaptureFault},
			want: errCaptureFault, text: "unit tenant/acme: dump its records",
		},
		"shard export": {
			sources: func(acme, beta StandaloneUnitSource) unitSources {
				beta.Shard = &memShard{snapshot: "s", exportErr: errCaptureFault}
				return fixedSources(acme, beta)
			},
			want: errCaptureFault, text: "unit tenant/beta: export its shard",
		},
		"databases of a shard without keys": {
			sources: func(acme, _ StandaloneUnitSource) unitSources {
				acme.Shard = struct{ StandaloneShardUnit }{&memShard{snapshot: "s"}}
				return fixedSources(acme)
			},
			units: acmeDB("default"), text: "unit tenant/acme: its databases cannot be selected by key",
		},
		"selected databases of a shard": {
			shard: &pinnedShard{memShard: memShard{readErr: errCaptureFault}}, units: acmeDB("default"),
			want: errCaptureFault, text: "unit tenant/acme: read its shard's databases",
		},
		"selected databases of a pin that cannot read by key": {
			shard: &pinnedShard{blindPin: true}, units: acmeDB("default"),
			text: "unit tenant/acme: its pinned shard cannot read its databases by key",
		},
		"selected database of another unit": {
			sources: func(acme, _ StandaloneUnitSource) unitSources {
				acme.Exclude = [][]byte{[]byte("default/")}
				return fixedSources(acme)
			},
			units: acmeDB("default"), text: "a selected database belongs to another unit",
		},
		"dedicated database of a whole unit": {
			sources: func(acme, _ StandaloneUnitSource) unitSources {
				acme.Dedicated = []string{"ledger"}
				return fixedSources(acme)
			},
			text: `unit tenant/acme: database "ledger" is served from a dedicated local store`,
		},
		"dedicated database selected": {
			sources: func(acme, _ StandaloneUnitSource) unitSources {
				acme.Unit.Databases, acme.Dedicated = []string{"default", "ledger"}, []string{"ledger"}
				return fixedSources(acme)
			},
			units: acmeDB("default", "ledger"), text: `database "ledger" is served from a dedicated local store`,
		},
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
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			if tc.shard != nil {
				first.Shard = tc.shard
				if tc.cancel {
					tc.shard.onExport = cancel
				}
			}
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
			if tc.shard != nil && tc.shard.open != 0 {
				t.Errorf("the failed capture left %d of %d shard pins open", tc.shard.open, tc.shard.pins)
			}
		})
	}
}

// TestStandaloneBackup_FenceCoversOnlyThePin: a capture holds its write fence
// only while it pins every unit. A write to a unit of the backup goes through
// while the first pin is streamed, no such write joins the backup, and the
// pins are held until then and released after.
func TestStandaloneBackup_FenceCoversOnlyThePin(t *testing.T) {
	var writes sync.Mutex
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		writes.Lock()
		return writes.Unlock, nil
	})
	names := []string{"acme", "beta"}
	shards := map[string]*pinnedShard{}
	stores := map[string]storage.Storage{}
	var srcs []StandaloneUnitSource
	for _, name := range names {
		shards[name] = &pinnedShard{memShard: memShard{snapshot: "before", kv: map[string]string{"default/k": "before"}}}
		stores[name] = storeWith(t, "home")
		src := tenantSource(name, stores[name])
		src.Shard = shards[name]
		srcs = append(srcs, src)
	}
	exports := 0
	for _, name := range names {
		shards[name].onExport = func() {
			exports++
			if !writes.TryLock() {
				t.Errorf("tenant %s: the write fence is held while its shard is exported", name)
				return
			}
			defer writes.Unlock()
			for _, other := range names {
				if other >= name && shards[other].open != 1 {
					t.Errorf("tenant %s: %d pins are open while %s is exported, want 1", other, shards[other].open, name)
				}
				shards[other].snapshot = "after"
				shards[other].kv["default/k"] = "after"
				shards[other].kv["default/late"] = "after"
				if err := stores[other].Set([]byte("late"), []byte("after")); err != nil {
					t.Error(err)
				}
			}
		}
	}

	c, err := NewLocalUnitProvider(fence, fixedSources(srcs...), "").Capture(context.Background(), nil)
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if exports != 2 || len(c.Units) != 2 {
		t.Fatalf("the capture exported %d shards into %d units, want 2 and 2", exports, len(c.Units))
	}
	for i, name := range names {
		records, part := shardPartOf(t, c.Units[i].Data)
		if want := wholeShardPart("before", "default/k", "before"); part != want {
			t.Errorf("tenant %s: shard part = %q, want the state at the pin, %q", name, part, want)
		}
		if want := map[string]string{"home": "v"}; !maps.Equal(records, want) {
			t.Errorf("tenant %s: store records = %v, want %v", name, records, want)
		}
		if shards[name].pins != 1 || shards[name].open != 0 {
			t.Errorf("tenant %s: %d pins taken and %d left open, want 1 and 0", name, shards[name].pins, shards[name].open)
		}
	}
}

// TestStandaloneBackup_TwoPartTenantUnit: an isolated tenant is one unit of
// two parts, its home store and its tenant host's shard, and the backup holds
// both. A restore writes both, whichever way the capture read the shard.
func TestStandaloneBackup_TwoPartTenantUnit(t *testing.T) {
	content := memShard{snapshot: "acme-snapshot", kv: map[string]string{
		"default/b": "2", "default/a": "1", "idx/default/i": "3", "second/k": "4", "internal/x": "bootstrap",
	}}
	databases := []string{"second", "default"}
	keyed := wholeShardPart("acme-snapshot", "default/a", "1", "default/b", "2", "idx/default/i", "3", "second/k", "4")
	for name, tc := range map[string]struct {
		shard  StandaloneShardUnit
		change func(*StandaloneUnitSource)
		want   string
		// noStore is a unit that is all in its shard.
		noStore bool
	}{
		"pinned":                {shard: &pinnedShard{memShard: content}, want: keyed},
		"exported in the fence": {shard: &content, want: keyed},
		"shard only":            {shard: &pinnedShard{memShard: content}, change: func(src *StandaloneUnitSource) { src.Store = nil }, noStore: true, want: keyed},
		"snapshot only":         {shard: struct{ StandaloneShardUnit }{&content}, want: wholeShardPart("acme-snapshot")},
		"no database":           {shard: &content, change: func(src *StandaloneUnitSource) { src.Unit.Databases = nil }, want: wholeShardPart("acme-snapshot")},
		"databases not by key":  {shard: &content, change: func(src *StandaloneUnitSource) { src.DatabasePrefix = nil }, want: wholeShardPart("acme-snapshot")},
	} {
		t.Run(name, func(t *testing.T) {
			src := tenantSource("acme", storeWith(t, "home/key"))
			src.Unit.Databases, src.Shard = databases, tc.shard
			if tc.change != nil {
				tc.change(&src)
			}
			system := StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitSystem}, Store: storeWith(t, "sys")}
			fenced := false
			fence := BackupFenceFunc(func(context.Context) (func(), error) {
				fenced = true
				return func() { fenced = false }, nil
			})
			exports := 0
			_, pinned := tc.shard.(StandaloneShardPinner)
			content.onExport = func() {
				exports++
				if !pinned && !fenced {
					t.Error("a shard that cannot be pinned was exported outside the write fence")
				}
			}
			if p, ok := tc.shard.(*pinnedShard); ok {
				p.onExport = content.onExport
			}
			sink := newMapSink()
			svc := newStandaloneService(t, NewLocalUnitProvider(fence, fixedSources(src, system), ""), WithBackupSink(sink))
			info, err := svc.CreateBackup(context.Background(), standaloneOpts(t))
			if err != nil {
				t.Fatalf("CreateBackup: %v", err)
			}
			_, units := openStandaloneBackup(t, svc, info.ID)
			records, part := shardPartOf(t, units["tenant/acme"])
			if part != tc.want {
				t.Errorf("shard part = %q, want %q", part, tc.want)
			}
			wantRecords := map[string]string{"home/key": "v"}
			if tc.noStore {
				wantRecords = map[string]string{}
			}
			if !maps.Equal(records, wantRecords) {
				t.Errorf("store records = %v, want %v", records, wantRecords)
			}
			if records, part := shardPartOf(t, units["system"]); part != "" || len(records) != 1 {
				t.Errorf("system unit = %v and shard part %q, want its own record alone", records, part)
			}
			if exports != 1 || fenced {
				t.Errorf("the shard was exported %d times and the fence is held: %t", exports, fenced)
			}

			shard := &targetShard{}
			target := tenantSource("acme", memory.NewStorage())
			target.Shard = shard
			store := target.Store
			if tc.noStore {
				target.Store = nil
			}
			emptySystem := StandaloneUnitSource{Unit: system.Unit, Store: memory.NewStorage()}
			restorer := newStandaloneService(t, NewLocalUnitProvider(openFence(), fixedSources(target, emptySystem), ""), WithBackupSink(sink))
			res, err := restorer.RestoreBackup(context.Background(), RestoreOptions{BackupID: info.ID})
			if err != nil || res.ShardsRestored != 2 {
				t.Fatalf("RestoreBackup = %+v, %v; want both units restored", res, err)
			}
			if shard.snapshot != "acme-snapshot" || shard.imports != 1 || shard.reverts != 0 {
				t.Errorf("restored shard = %+v, want the snapshot imported once", shard)
			}
			if got := dumpStore(t, store); !maps.Equal(got, wantRecords) {
				t.Errorf("restored store = %v, want %v", got, wantRecords)
			}
		})
	}
}

// TestStandaloneBackup_ShardPartRestoreRefused: a backup with a shard part is
// refused onto a tenant without a shard, and one without it onto a tenant on a
// shard, before any unit is written.
func TestStandaloneBackup_ShardPartRestoreRefused(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/s", "sys", src.system)
	src.put(t, "default/a", "acme", src.tenants["acme"])
	src.writeTrailFile(t, backedUpTrail)
	sharded := newMapSink()
	shards := map[string]*targetShard{"acme": {snapshot: "acme-snapshot"}}
	info, err := newStandaloneService(t, onShards(src, shards), WithBackupSink(sharded)).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	_, plain, plainID := backedUpNode(t)
	unread := newMapSink()
	unreadable := captureFunc(func(context.Context, []BackupUnit) (*StandaloneCapture, error) {
		return &StandaloneCapture{Units: []StandaloneUnitCapture{
			{Unit: BackupUnit{Kind: BackupUnitSystem}, Data: encodeUnitParts(nil, nil, nil, nil)},
			{Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}, Data: encodeUnitParts(nil, []byte(shardWholeMarker+"\x05ab"), nil, nil)},
		}}, nil
	})
	unreadInfo, err := newStandaloneService(t, unreadable, WithBackupSink(unread)).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	for name, tc := range map[string]struct {
		onShard bool
		sink    *mapSink
		id      string
		text    string
	}{
		"shard part, no shard":  {sink: sharded, id: info.ID, text: "unit tenant/acme: the backup holds a part the target unit does not have"},
		"unreadable shard part": {onShard: true, sink: unread, id: unreadInfo.ID, text: "unit tenant/acme: read its shard part"},
		"no shard part, shard":  {onShard: true, sink: plain, id: plainID, text: "unit tenant/acme: the backup holds no part for the target unit's tenant shard"},
	} {
		dst := newStandaloneNode(t, "acme")
		p := dst.provider()
		shard := &targetShard{}
		if tc.onShard {
			p = onShards(dst, map[string]*targetShard{"acme": shard})
		}
		before := dst.state(t)
		for _, part := range []RestorePart{RestorePartAll, RestorePartTenants} {
			_, err := newStandaloneService(t, p, WithBackupSink(tc.sink)).RestoreBackup(ctx, RestoreOptions{BackupID: tc.id, Part: part})
			if !hasError[*BackupRestoreError](err) || !strings.Contains(err.Error(), tc.text) {
				t.Errorf("%s, part %d: RestoreBackup = %v, want an error with %q", name, part, err, tc.text)
			}
			if after := dst.state(t); !maps.Equal(before, after) || shard.imports != 0 {
				t.Errorf("%s, part %d: the refused restore changed the target from %v to %v, with %d shard imports", name, part, before, after, shard.imports)
			}
		}
	}
}

// TestStandaloneBackup_ShardUnitRoundTrip: a restored node holds what the
// backed up one did, its tenant's shard included, and is not restored again.
func TestStandaloneBackup_ShardUnitRoundTrip(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/s", "sys", src.system)
	src.put(t, "home/a", "acme", src.tenants["acme"])
	src.writeTrailFile(t, backedUpTrail)
	sink := newMapSink()
	shards := map[string]*targetShard{"acme": {snapshot: "acme-snapshot"}}
	info, err := newStandaloneService(t, onShards(src, shards), WithBackupSink(sink)).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst, restored := newStandaloneNode(t), map[string]*targetShard{}
	svc := newStandaloneService(t, onShards(dst, restored), WithBackupSink(sink))
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if got, want := dst.state(t), src.state(t); !maps.Equal(got, want) {
		t.Errorf("restored node = %v, want %v", got, want)
	}
	if len(restored) != 1 || restored["acme"].snapshot != "acme-snapshot" {
		t.Errorf("restored shards = %+v, want acme's snapshot", restored)
	}
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: RestorePartTenants}); !hasError[*RestoreTargetNotEmptyError](err) {
		t.Errorf("a second RestoreBackup = %v, want the tenant not empty", err)
	}
	if n := restored["acme"].imports; n != 1 {
		t.Errorf("the shard was imported %d times, want 1", n)
	}
}

// TestStandaloneBackup_ShardUnitEmptyIsExistence: a tenant on a shard is
// empty when both its parts say so. A shard that cannot tell may hold the
// tenant's records, so a tenant that exists on one is not empty.
func TestStandaloneBackup_ShardUnitEmptyIsExistence(t *testing.T) {
	ctx := context.Background()
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	data := encodeUnitParts(nil, []byte(wholeShardPart("snap")), nil, nil)
	for name, tc := range map[string]struct {
		held      string
		blind     bool
		storeKeys []string
		noStore   bool
		empty     bool
	}{
		"both empty":              {empty: true},
		"all in an empty shard":   {noStore: true, empty: true},
		"shard holds a record":    {held: "theirs"},
		"store holds a record":    {storeKeys: []string{"home/a"}},
		"shard that cannot tell":  {blind: true},
		"all in a shard, blindly": {blind: true, noStore: true},
	} {
		shard := &targetShard{snapshot: tc.held}
		src := tenantSource("acme", storeWith(t, tc.storeKeys...))
		src.Shard = shard
		if tc.blind {
			src.Shard = struct{ StandaloneShardUnit }{shard}
		}
		if tc.noStore {
			src.Store = nil
		}
		p := NewLocalUnitProvider(openFence(), fixedSources(src), "")
		for step, err := range map[string]error{
			"CheckRestoreTargets": p.CheckRestoreTargets(ctx, []BackupUnit{acme}, false),
			"RestoreUnit":         p.RestoreUnit(ctx, acme, data),
		} {
			if tc.empty && err != nil || !tc.empty && !hasError[*RestoreTargetNotEmptyError](err) {
				t.Errorf("%s: %s = %v, want the target taken as empty: %t", name, step, err, tc.empty)
			}
		}
		want := tc.held
		if tc.empty {
			want = "snap"
		}
		if shard.snapshot != want {
			t.Errorf("%s: the shard holds %q, want %q", name, shard.snapshot, want)
		}
	}
}

// databaseShard is a tenant shard part that is read and written by key.
type databaseShard struct {
	memShard
	writeErr error
	// wrote is what the last WriteKeys left behind, imported the last
	// snapshot written.
	wrote    []string
	imported string
	reverts  int
}

func (s *databaseShard) ImportSnapshot(_ context.Context, data []byte) error {
	s.imported = string(data)
	return nil
}

func (s *databaseShard) WriteKeys(_ context.Context, kvs []ShardKeyValue) error {
	if s.kv == nil {
		s.kv = map[string]string{}
	}
	s.wrote = nil
	for _, kv := range kvs {
		s.kv[string(kv.Key)] = string(kv.Value)
		s.wrote = append(s.wrote, string(kv.Key))
		if s.writeErr != nil {
			return s.writeErr // a part of the write stays behind
		}
	}
	return nil
}

func (s *databaseShard) RevertImport(context.Context) error {
	s.reverts++
	for _, key := range s.wrote {
		delete(s.kv, key)
	}
	return nil
}

func (s *databaseShard) ScopeEmpty(context.Context) (bool, error) { return len(s.kv) == 0, nil }

// databasesShardPart is the shard part of a backup of selected databases.
func databasesShardPart(kv ...string) string {
	return shardDatabasesMarker + string(storeRecords(kv...))
}

// TestSelectsDatabases_NeedsPrefixesAndADatabaseAwareShard: a unit's databases
// can be selected when their keys are known, and its shard reads by key.
func TestSelectsDatabases_NeedsPrefixesAndADatabaseAwareShard(t *testing.T) {
	for name, tc := range map[string]struct {
		src  StandaloneUnitSource
		want bool
	}{
		"no prefixes":          {StandaloneUnitSource{}, false},
		"shard, no prefixes":   {StandaloneUnitSource{Shard: &databaseShard{}}, false},
		"store only":           {StandaloneUnitSource{DatabasePrefix: dbPrefix}, true},
		"whole-unit shard":     {StandaloneUnitSource{DatabasePrefix: dbPrefix, Shard: struct{ StandaloneShardUnit }{&memShard{}}}, false},
		"database-aware shard": {StandaloneUnitSource{DatabasePrefix: dbPrefix, Shard: &databaseShard{}}, true},
	} {
		if got := selectsDatabases(tc.src); got != tc.want {
			t.Errorf("selectsDatabases(%s) = %v; want %v", name, got, tc.want)
		}
	}
}

// TestStandaloneSelection_ExcludesOtherUnitsAndRefusesDedicated: a selection
// takes the selected database's records but not those of another unit under it,
// and never one that lies in another unit or in a dedicated store.
func TestStandaloneSelection_ExcludesOtherUnitsAndRefusesDedicated(t *testing.T) {
	ctx := context.Background()
	src := StandaloneUnitSource{
		Unit:           BackupUnit{Kind: BackupUnitSystem, Databases: []string{"orders"}},
		Store:          storeWith(t, "orders/a", "orders/tenant-x/a", "users/a", "idx/orders/a"),
		DatabasePrefix: dbPrefix,
		Exclude:        [][]byte{[]byte("orders/tenant-x/")},
	}
	dump, err := dumpUnit(ctx, src.Store, src)
	if err != nil {
		t.Fatalf("dumpUnit: %v", err)
	}
	if got, want := dumpedKeys(t, dump, src.Store), []string{"idx/orders/a", "orders/a"}; !slices.Equal(got, want) {
		t.Errorf("the selection holds %q, want %q", got, want)
	}

	inside := src
	inside.Exclude = [][]byte{[]byte("ord")}
	if _, err := dumpUnit(ctx, src.Store, inside); err == nil || !strings.Contains(err.Error(), "belongs to another unit") {
		t.Errorf("dumpUnit of another unit's database = %v, want it refused", err)
	}
	if empty, err := scopeEmpty(ctx, inside); err == nil || empty {
		t.Errorf("scopeEmpty of another unit's database = %v, %v; want it refused", empty, err)
	}

	src.Dedicated = []string{"vault", "ledger"}
	if err := refuseDedicated(src); err != nil {
		t.Errorf("refuseDedicated outside the selection = %v", err)
	}
	for _, dbs := range [][]string{nil, {"orders", "ledger"}} {
		src.Unit.Databases = dbs
		var ded *BackupDedicatedStoreError
		if err := refuseDedicated(src); !errors.As(err, &ded) || *ded != (BackupDedicatedStoreError{Unit: "system", Database: "ledger"}) {
			t.Errorf("refuseDedicated of %q = %v, want ledger refused", dbs, err)
		}
	}
	if !slices.Equal(src.Dedicated, []string{"vault", "ledger"}) {
		t.Errorf("refuseDedicated reordered the node's list: %q", src.Dedicated)
	}
}

// TestRestoreUnit_Selection: a restore of selected databases writes their
// records only, needs only them to be empty, and takes them back when the
// shard fails.
func TestRestoreUnit_Selection(t *testing.T) {
	store := storeRecords("default/a", "1", "home/x", "h", "second/b", "2")
	whole := wholeShardPart("snap", "default/k", "v", "idx/default/i", "x", "second/k", "w")
	acme := func(dbs ...string) BackupUnit {
		return BackupUnit{Kind: BackupUnitTenant, TenantID: "acme", Databases: dbs}
	}
	secondOnly := map[string]string{"second/old": "o"}
	for name, tc := range map[string]struct {
		unit      BackupUnit
		part      string
		shard     *databaseShard
		held      []string // keys the target's store holds before
		change    func(*StandaloneUnitSource)
		wantStore []string // keys the restore adds
		wantShard map[string]string
		imported  string
		reverts   int
		is        func(error) bool
		text      string
	}{
		"one database of a whole part": {
			unit: acme("default"), part: whole, shard: &databaseShard{memShard: memShard{kv: maps.Clone(secondOnly)}}, held: []string{"home/y", "second/y"},
			wantStore: []string{"default/a"}, wantShard: map[string]string{"second/old": "o", "default/k": "v", "idx/default/i": "x"},
		},
		"one database of a databases part": {
			unit: acme("second"), part: databasesShardPart("default/k", "v", "second/k", "w"), shard: &databaseShard{},
			wantStore: []string{"second/b"}, wantShard: map[string]string{"second/k": "w"},
		},
		"databases part into the whole unit": {
			unit: acme(), part: databasesShardPart("default/k", "v", "second/k", "w"), shard: &databaseShard{},
			wantStore: []string{"default/a", "home/x", "second/b"}, wantShard: map[string]string{"default/k": "v", "second/k": "w"},
		},
		"databases without a key": {
			unit: acme("default"), part: databasesShardPart(), shard: &databaseShard{}, wantStore: []string{"default/a"},
		},
		"whole part into the whole unit": {
			unit: acme(), part: whole, shard: &databaseShard{}, wantStore: []string{"default/a", "home/x", "second/b"}, imported: "snap",
		},
		"dropped database": {
			unit: acme("default"), part: whole, shard: &databaseShard{},
			change:    func(src *StandaloneUnitSource) { src.Unit.Databases = nil },
			wantStore: []string{"default/a"}, wantShard: map[string]string{"default/k": "v", "idx/default/i": "x"},
		},
		"database outside a dedicated store": {
			unit: acme("default"), part: whole, shard: &databaseShard{},
			change:    func(src *StandaloneUnitSource) { src.Dedicated = []string{"second"} },
			wantStore: []string{"default/a"}, wantShard: map[string]string{"default/k": "v", "idx/default/i": "x"},
		},
		"whole part without keys": {
			unit: acme("default"), part: wholeShardPart("snap"), shard: &databaseShard{}, is: hasError[*BackupRestoreError], text: "only the whole unit can be restored",
		},
		"truncated databases part": {
			unit: acme("default"), part: databasesShardPart("default/k"), shard: &databaseShard{}, is: hasError[*BackupRestoreError], text: "read a record's value",
		},
		"database held in the store": {
			unit: acme("default"), part: whole, shard: &databaseShard{}, held: []string{"idx/default/z"}, is: hasError[*RestoreTargetNotEmptyError], text: "tenant/acme is not empty",
		},
		"database held in the shard": {
			unit: acme("second"), part: whole, shard: &databaseShard{memShard: memShard{kv: maps.Clone(secondOnly)}},
			wantShard: secondOnly, is: hasError[*RestoreTargetNotEmptyError], text: "tenant/acme is not empty",
		},
		"unreadable shard": {
			unit: acme("default"), part: whole, shard: &databaseShard{memShard: memShard{kv: maps.Clone(secondOnly), readErr: errCaptureFault}},
			wantShard: secondOnly, is: func(err error) bool { return errors.Is(err, errCaptureFault) }, text: "check that it is empty: its shard's databases",
		},
		"failed write": {
			unit: acme("default"), part: whole, shard: &databaseShard{writeErr: errCaptureFault}, reverts: 1,
			is: func(err error) bool { return errors.Is(err, errCaptureFault) }, text: "import its shard",
		},
		"dedicated database selected": {
			unit: acme("default"), part: whole, shard: &databaseShard{},
			change: func(src *StandaloneUnitSource) { src.Dedicated = []string{"default"} }, is: hasError[*BackupDedicatedStoreError], text: "dedicated local store",
		},
		"dedicated database of the whole unit": {
			unit: acme(), part: whole, shard: &databaseShard{},
			change: func(src *StandaloneUnitSource) { src.Dedicated = []string{"default"} }, is: hasError[*BackupDedicatedStoreError], text: "dedicated local store",
		},
		"no prefixes": {
			unit: acme("default"), part: whole, shard: &databaseShard{},
			change: func(src *StandaloneUnitSource) { src.DatabasePrefix = nil }, is: hasError[*BackupRestoreError], text: "cannot be selected by key",
		},
		"database without a prefix": {
			unit: acme("default"), part: whole, shard: &databaseShard{},
			change: func(src *StandaloneUnitSource) { src.DatabasePrefix = func(string) [][]byte { return nil } }, is: hasError[*BackupRestoreError], text: `database "default" has no key prefix`,
		},
		"shard that is only read by key": {
			unit: acme("default"), part: whole, shard: &databaseShard{},
			change: func(src *StandaloneUnitSource) { src.Shard = &memShard{} }, is: hasError[*BackupRestoreError], text: "cannot be written by database",
		},
		"databases part for a shard that takes a snapshot": {
			unit: acme(), part: databasesShardPart("default/k", "v"), shard: &databaseShard{},
			change: func(src *StandaloneUnitSource) { src.Shard = &targetShard{} }, is: hasError[*BackupRestoreError], text: "cannot be written by database",
		},
	} {
		t.Run(name, func(t *testing.T) {
			st := storeWith(t, tc.held...)
			want := dumpStore(t, st)
			for r := bytes.NewReader(store); r.Len() > 0; {
				key, kerr := readUvarintBytes(r)
				val, verr := readUvarintBytes(r)
				if err := errors.Join(kerr, verr); err != nil {
					t.Fatal(err)
				}
				if slices.Contains(tc.wantStore, string(key)) {
					want[string(key)] = string(val)
				}
			}
			src := tenantSource("acme", st)
			src.Unit.Databases, src.Shard = []string{"default", "second"}, tc.shard
			if tc.change != nil {
				tc.change(&src)
			}
			err := NewLocalUnitProvider(openFence(), fixedSources(src), "").RestoreUnit(context.Background(), tc.unit, encodeUnitParts(store, []byte(tc.part), nil, nil))
			if tc.is == nil && err != nil || tc.is != nil && (!tc.is(err) || !strings.Contains(err.Error(), tc.text)) {
				t.Errorf("RestoreUnit = %v (%T), want an error with %q", err, err, tc.text)
			}
			if got := dumpStore(t, st); !maps.Equal(got, want) {
				t.Errorf("the store holds %v, want %v", got, want)
			}
			if !maps.Equal(tc.shard.kv, tc.wantShard) || tc.shard.imported != tc.imported || tc.shard.reverts != tc.reverts {
				t.Errorf("the shard holds %v and snapshot %q after %d reverts, want %v, %q and %d", tc.shard.kv, tc.shard.imported, tc.shard.reverts, tc.wantShard, tc.imported, tc.reverts)
			}
		})
	}
}

// TestImportShard_RefusesAndSelects: a shard part that does not read whole is
// refused before the shard is written; one that does gives its snapshot, or
// the records of the databases selected.
func TestImportShard_RefusesAndSelects(t *testing.T) {
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	for name, tc := range map[string]struct {
		part string
		want string
		text string
	}{
		"unframed":           {part: "snap", text: "does not start as a shard part"},
		"no database record": {part: wholeShardPart("snap"), want: "snap"},
		"database records":   {part: wholeShardPart("snap", "default/k", "v"), want: "snap"},
		"no part":            {text: "holds no part for the target unit's tenant shard"},
		"marker alone":       {part: shardWholeMarker, text: "read its snapshot"},
		"truncated snapshot": {part: shardWholeMarker + "\x05ab", text: "read its snapshot"},
		"empty snapshot":     {part: wholeShardPart(""), text: "its snapshot is empty"},
		"truncated key":      {part: wholeShardPart("snap") + "\x05", text: "read a record's key"},
		"missing value":      {part: wholeShardPart("snap", "default/k"), text: "read a record's value"},
	} {
		shard := &targetShard{}
		src := tenantSource("acme", memory.NewStorage())
		src.Shard = shard
		err := NewLocalUnitProvider(openFence(), fixedSources(src), "").RestoreUnit(context.Background(), acme, encodeUnitParts(storeRecords("home/a", "v"), []byte(tc.part), nil, nil))
		if tc.text == "" && err != nil || tc.text != "" && (!hasError[*BackupRestoreError](err) || !strings.Contains(err.Error(), tc.text)) {
			t.Errorf("%s: RestoreUnit = %v, want an error with %q", name, err, tc.text)
		}
		if shard.snapshot != tc.want {
			t.Errorf("%s: the shard holds %q, want %q", name, shard.snapshot, tc.want)
		}
		if n := len(dumpStore(t, src.Store)); (n == 1) != (tc.text == "") {
			t.Errorf("%s: the store holds %d records", name, n)
		}
	}

	for _, part := range []string{
		databasesShardPart("default/k", "v", "second/k", "w"),
		wholeShardPart("snap", "default/k", "v", "second/k", "w"),
	} {
		shard := &databaseShard{}
		src := tenantSource("acme", memory.NewStorage())
		src.Unit.Databases, src.Shard = []string{"default", "second"}, shard
		selected := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme", Databases: []string{"second"}}
		if err := NewLocalUnitProvider(openFence(), fixedSources(src), "").RestoreUnit(context.Background(), selected, encodeUnitParts(nil, []byte(part), nil, nil)); err != nil {
			t.Errorf("RestoreUnit of one database = %v", err)
		}
		if want := map[string]string{"second/k": "w"}; !maps.Equal(shard.kv, want) || shard.imported != "" {
			t.Errorf("the shard holds %v and snapshot %q, want %v and none", shard.kv, shard.imported, want)
		}
	}
}

// Records of selected databases are never written or read without the shard's
// keys and the databases' prefixes.
func TestShardRecords_RefusesAShardWithoutKeys(t *testing.T) {
	src := tenantSource("acme", memory.NewStorage())
	src.Shard = &memShard{}
	if err := writeShardRecords(context.Background(), src, nil); !errors.Is(err, errNoShardWriter) {
		t.Errorf("writeShardRecords into a shard that is only read = %v, want it refused", err)
	}
	shard := &databaseShard{}
	src.Shard, src.DatabasePrefix = shard, nil
	if err := writeShardRecords(context.Background(), src, storeRecords("default/k", "v")); err == nil || shard.kv != nil {
		t.Errorf("writeShardRecords without prefixes = %v, and wrote %v", err, shard.kv)
	}
	src.Shard = struct{ StandaloneShardUnit }{shard}
	if _, err := exportShard(context.Background(), src, nil); !errors.Is(err, errNotByDatabase) {
		t.Errorf("exportShard of selected databases = %v, want it refused", err)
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
			parts, err := decodeTrail(c.Audit)
			if err != nil || c.AuditOffset != int64(len(wantTrail)) {
				t.Errorf("captured trail = %q up to %d, %v; want %q", c.Audit, c.AuditOffset, err, wantTrail)
			}
			if tc.trail && (len(parts) != 1 || string(parts[0].data) != wantTrail) || !tc.trail && len(parts) != 0 {
				t.Errorf("captured trail files = %q, want only %q", parts, wantTrail)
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
	files, err := openTrail(context.Background(), path)
	if err != nil || len(files) != 1 || files[0].size != 5 {
		t.Fatalf("openTrail = %v, %v; want one file of 5 bytes", files, err)
	}
	c := &captureCut{trail: files, offset: files[0].size}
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
// on one node can be read on another.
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

// captureFunc is a StandaloneUnitProvider that only captures.
type captureFunc func(ctx context.Context, units []BackupUnit) (*StandaloneCapture, error)

func (captureFunc) Units(context.Context) ([]BackupUnit, error) { return nil, errCaptureFault }

func (f captureFunc) Capture(ctx context.Context, units []BackupUnit) (*StandaloneCapture, error) {
	return f(ctx, units)
}

func (captureFunc) RestoreUnit(context.Context, BackupUnit, []byte) error { return errCaptureFault }

func (captureFunc) RestoreAudit(context.Context, []byte) error { return errCaptureFault }

func (captureFunc) CheckRestoreTargets(context.Context, []BackupUnit, bool) error {
	return errCaptureFault
}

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

func newStandaloneService(t *testing.T, units StandaloneUnitProvider, opts ...BackupServiceOption) *BackupService {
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
	src := newStandaloneNode(t, "acme", "globex")
	svc := newStandaloneService(t, src.provider())
	stores := []storage.Storage{src.system, src.tenants["acme"], src.tenants["globex"]}

	stop := make(chan struct{})
	started := make(chan struct{})
	done := make(chan int)
	go func() {
		for i := 0; ; i++ {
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
	info, err := svc.CreateBackup(context.Background(), standaloneOpts(t))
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
}

// TestStandaloneBackup_FullBackupHoldsTheUnitsAtTheFence creates a tenant
// after the backup lists the node's units but before its fence: the whole
// node backup holds the units at the cut, the new tenant's and its databases
// among them, and the audit trail up to the cut.
func TestStandaloneBackup_FullBackupHoldsTheUnitsAtTheFence(t *testing.T) {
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
	svc := newStandaloneService(t, NewLocalUnitProvider(fence, src.sources, src.audit), WithBackupSink(sink))
	info, err := svc.CreateBackup(context.Background(), standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	// Another service over the same sink reads it: the backup is whole in
	// the repository, not only in the memory of the node that took it.
	reader := newStandaloneService(t, newStandaloneNode(t).provider(), WithBackupSink(sink))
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
	if parts, err := decodeTrail(units["audit"]); err != nil || len(parts) != 1 || string(parts[0].data) != "trail" {
		t.Errorf("the audit unit = %q, %v; want only the trail", parts, err)
	}
	if bytes.Equal(manifest.Units[1].WrappedDEK, manifest.Units[2].WrappedDEK) {
		t.Error("two tenants' units share one key")
	}
	if info.Status != BackupStatusComplete || info.Encryption != EncryptionAES256 || info.ShardCount != 4 {
		t.Errorf("info = %+v; want a complete aes256 backup of 4 artifacts", info)
	}
	if vr, err := reader.VerifyBackup(context.Background(), info.ID); err != nil || !vr.Valid {
		t.Errorf("VerifyBackup = %+v, %v; want valid", vr, err)
	}
}

// TestStandaloneBackup_RunModeMismatchBothWays: neither run mode restores
// the other's backup.
func TestStandaloneBackup_RunModeMismatchBothWays(t *testing.T) {
	ctx := context.Background()
	sink := newMapSink()
	node := newStandaloneNode(t)
	node.put(t, "default/x", "1", node.system)
	standalone := newStandaloneService(t, node.provider(), WithBackupSink(sink))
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
	var mode *BackupAddressingModeError
	if _, err := raft.RestoreBackup(ctx, RestoreOptions{BackupID: rInfo.ID, Part: RestorePartSystem}); !errors.As(err, &mode) || *mode != (BackupAddressingModeError{"part", BackupRunModeRaft}) {
		t.Errorf("raft restore of a part = %v, want the part refused", err)
	}

	for field, names := range map[string][2][]string{"tenants": {{"acme"}, {"default"}}, "databases": {nil, {"default"}}} {
		want := BackupAddressingModeError{field, BackupRunModeRaft}
		if _, err := raft.RestoreBackup(ctx, RestoreOptions{BackupID: rInfo.ID, Tenants: names[0], Databases: names[1]}); !errors.As(err, &mode) || *mode != want {
			t.Errorf("raft restore of %s = %v, want them refused", field, err)
		}
		opts := standaloneOpts(t)
		opts.Tenants, opts.Databases = names[0], names[1]
		if info, err := raft.CreateBackup(ctx, opts); info != nil || !errors.As(err, &mode) || *mode != want {
			t.Errorf("raft backup of %s = %v, %v; want them refused", field, info, err)
		}
	}

	// A plaintext backup has no manifest to name its mode; only a raft node
	// writes one, and the caller's opt-in to plaintext does not change that.
	plain, err := raft.CreateBackup(ctx, BackupOptions{Destination: "local", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("raft plaintext CreateBackup: %v", err)
	}
	fresh := newStandaloneNode(t)
	target := newStandaloneService(t, fresh.provider(), WithBackupSink(sink))
	before := fresh.state(t)
	for _, id := range []string{rInfo.ID, plain.ID} {
		mm = nil
		if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: id, AllowPlaintext: true}); !errors.As(err, &mm) || *mm != (BackupRunModeMismatchError{id, BackupRunModeRaft, BackupRunModeStandalone}) {
			t.Errorf("standalone restore of raft backup %s = %v, want a run mode mismatch", id, err)
		}
	}
	if after := fresh.state(t); !maps.Equal(before, after) {
		t.Errorf("the refused restore changed the target from %v to %v", before, after)
	}
}

// TestStandaloneBackup_Refusals: a request a standalone node does not take
// is refused before anything is captured or recorded.
func TestStandaloneBackup_Refusals(t *testing.T) {
	ctx := context.Background()
	svc := newStandaloneService(t, captureFunc(func(context.Context, []BackupUnit) (*StandaloneCapture, error) {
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

	// What the node does not hold is named, and no backup is recorded.
	svc = newStandaloneService(t, newStandaloneNode(t, "acme").provider())
	for unit, names := range map[string][2][]string{
		"tenant/nobody":    {{"acme", "nobody"}, nil},
		"tenant/system":    {{"system"}, nil},
		"tenant/acme/lost": {{"acme"}, {"default", "lost"}},
		"system/lost":      {nil, {"default", "lost"}},
	} {
		info, err := svc.CreateBackup(ctx, BackupOptions{Destination: "local", KeyRef: key, Tenants: names[0], Databases: names[1]})
		var missing *BackupUnitNotFoundError
		if info != nil || !errors.As(err, &missing) || missing.Unit != unit || err.Error() != "service: backup unit "+unit+" not found" {
			t.Errorf("CreateBackup of %q = %+v, %v; want %s not found", names, info, err, unit)
		}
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
		units   StandaloneUnitProvider
		opts    []BackupServiceOption
		tenants []string
		want    error
		says    string
	}{
		"the units to select from cannot be listed": {
			units: captureFunc(func(context.Context, []BackupUnit) (*StandaloneCapture, error) {
				t.Error("a selection was captured without the node's units")
				return nil, nil
			}),
			tenants: []string{"acme"}, want: errCaptureFault,
		},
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
			svc := newStandaloneService(t, tc.units, tc.opts...)
			opts := standaloneOpts(t)
			opts.Tenants = tc.tenants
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

	// A database in a store of its own fails the backup that covers it.
	src := tenantSource("acme", storeWith(t, "default/k"))
	src.Dedicated = []string{"ledger"}
	system := StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitSystem}, Store: storeWith(t, "sys")}
	svc := newStandaloneService(t, NewLocalUnitProvider(openFence(), fixedSources(src, system), ""))
	info, err := svc.CreateBackup(context.Background(), standaloneOpts(t))
	if !hasError[*BackupCreateError](err) || !hasError[*BackupDedicatedStoreError](err) || info == nil || info.Status != BackupStatusFailed {
		t.Errorf("CreateBackup over a dedicated store = %+v, %v; want a failed backup", info, err)
	}
	opts := standaloneOpts(t)
	opts.Tenants, opts.Databases = []string{"acme"}, []string{"default"}
	if _, err := svc.CreateBackup(context.Background(), opts); err != nil {
		t.Errorf("CreateBackup beside a dedicated store: %v", err)
	}
}

// batchStore is a store whose batches fail as set and are counted while
// open.
type batchStore struct {
	storage.Storage
	setErr, commitErr, closeErr error
	// lateCommit applies a commit before it fails.
	lateCommit bool
	// onGet runs on a read of the store itself, and fails it.
	onGet func() error
	open  int
}

func (s *batchStore) Get(key []byte) ([]byte, error) {
	if s.onGet != nil {
		if err := s.onGet(); err != nil {
			return nil, err
		}
	}
	return s.Storage.Get(key)
}

func (s *batchStore) Batch() storage.Batch {
	s.open++
	return &faultBatch{Batch: s.Storage.Batch(), s: s}
}

type faultBatch struct {
	storage.Batch
	s *batchStore
}

func (b *faultBatch) Set(key, val []byte) error {
	if b.s.setErr != nil {
		return b.s.setErr
	}
	return b.Batch.Set(key, val)
}

func (b *faultBatch) Commit() error {
	if b.s.commitErr != nil {
		if b.s.lateCommit {
			return errors.Join(b.s.commitErr, b.Batch.Commit())
		}
		return b.s.commitErr
	}
	return b.Batch.Commit()
}

func (b *faultBatch) Close() error {
	b.s.open--
	return errors.Join(b.Batch.Close(), b.s.closeErr)
}

// storeRecords encodes keys and values, in turn, as a unit's store part.
func storeRecords(kv ...string) []byte {
	var buf bytes.Buffer
	for _, b := range kv {
		writeUvarintBytes(&buf, []byte(b))
	}
	return buf.Bytes()
}

// storeWith is a memory store holding value "v" under each key.
func storeWith(t *testing.T, keys ...string) storage.Storage {
	t.Helper()
	st := memory.NewStorage()
	for _, k := range keys {
		if err := st.Set([]byte(k), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

// TestLocalUnitProvider_RestoreUnit checks that a captured unit restores
// onto a fresh node record for record, that a tenant the node lacks is
// created, and that records of another unit in the same store neither count
// as the target's nor change.
func TestLocalUnitProvider_RestoreUnit(t *testing.T) {
	ctx := context.Background()
	from := newStandaloneNode(t, "acme")
	from.put(t, "default/1", "one", from.system, from.tenants["acme"])
	from.put(t, "idx/default/1", "", from.system, from.tenants["acme"])
	c, err := from.provider().Capture(ctx, nil)
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	to := newStandaloneNode(t)
	p := to.provider()
	units := make([]BackupUnit, 0, len(c.Units))
	for _, u := range c.Units {
		units = append(units, u.Unit)
	}
	if err := p.CheckRestoreTargets(ctx, units, false); err != nil {
		t.Fatalf("CheckRestoreTargets of a fresh node: %v", err)
	}
	if len(to.tenants) != 0 {
		t.Fatal("CheckRestoreTargets created a tenant")
	}
	for _, u := range c.Units {
		if err := p.RestoreUnit(ctx, u.Unit, u.Data); err != nil {
			t.Fatalf("RestoreUnit(%s): %v", u.Unit.Name(), err)
		}
	}
	want := map[string]string{"default/1": "one", "idx/default/1": ""}
	for name, st := range map[string]storage.Storage{"system": to.system, "tenant/acme": to.tenants["acme"]} {
		if st == nil {
			t.Fatalf("%s: the restore created no store", name)
		}
		if got := dumpStore(t, st); !maps.Equal(got, want) {
			t.Errorf("%s: restored %q, want %q", name, got, want)
		}
	}
	// The restored units are not empty any more.
	for _, u := range units {
		var notEmpty *RestoreTargetNotEmptyError
		if err := p.CheckRestoreTargets(ctx, []BackupUnit{u}, false); !errors.As(err, &notEmpty) || notEmpty.Unit != u.Name() {
			t.Errorf("CheckRestoreTargets(%s) = %v, want it not empty", u.Name(), err)
		}
	}

	shared := storeWith(t, "t/acme/secret")
	sys := StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitSystem}, Store: shared, Exclude: [][]byte{[]byte("t/acme/")}}
	p = NewLocalUnitProvider(from.provider().fence, fixedSources(sys), "")
	if err := p.RestoreUnit(ctx, sys.Unit, encodeUnitParts(storeRecords("own", "v"), nil, nil, nil)); err != nil {
		t.Fatalf("RestoreUnit beside another unit's records: %v", err)
	}
	if got, want := dumpStore(t, shared), map[string]string{"own": "v", "t/acme/secret": "v"}; !maps.Equal(got, want) {
		t.Errorf("shared store = %q, want %q", got, want)
	}
}

// TestLoadUnit_RefusalsAndFaults checks that a restore that is refused or
// fails names its unit and cause, writes nothing, and leaves neither the
// fence, the lock nor a batch held.
func TestLoadUnit_RefusalsAndFaults(t *testing.T) {
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	good := encodeUnitParts(storeRecords("default/k", "v", "default/l", "v"), nil, nil, nil)
	list := func(change func(*StandaloneUnitSource)) func(StandaloneUnitSource) unitSources {
		return func(src StandaloneUnitSource) unitSources {
			change(&src)
			return fixedSources(src)
		}
	}
	for name, tc := range map[string]struct {
		unit    BackupUnit
		store   batchStore
		sources func(StandaloneUnitSource) unitSources
		// inFence runs once the fence is held.
		inFence  func(st storage.Storage, cancel func())
		fenceErr error
		data     []byte
		want     error
		text     string
		notEmpty bool
		wantKeys []string
	}{
		"fence":        {fenceErr: errCaptureFault, want: errCaptureFault, text: "write fence"},
		"unit kind":    {unit: BackupUnit{Kind: backupUnitAudit}, text: `kind "audit" cannot be restored`},
		"tenant no ID": {unit: BackupUnit{Kind: BackupUnitTenant}, text: "names no tenant"},
		"databases not selectable by key": {
			unit:    BackupUnit{Kind: BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}},
			sources: list(func(src *StandaloneUnitSource) { src.DatabasePrefix = nil }), text: "cannot be selected by key",
		},
		"malformed parts": {data: []byte{0x05}, want: io.ErrUnexpectedEOF, text: "unit tenant/acme"},
		"shard part":      {data: encodeUnitParts(nil, []byte(wholeShardPart("s")), nil, nil), text: "part the target unit does not have"},
		"catalog part":    {data: encodeUnitParts(nil, nil, []byte("c"), nil), text: "part the target unit does not have"},
		"system's catalog part": {
			unit: BackupUnit{Kind: BackupUnitSystem}, data: encodeUnitParts(nil, nil, []byte("c"), nil), text: "part the target unit does not have",
		},
		"vector part": {data: encodeUnitParts(nil, nil, nil, []byte("v")), text: "part the target unit does not have"},
		"neither store nor shard": {
			sources: list(func(src *StandaloneUnitSource) { src.Store = nil }), text: "has no store",
		},
		"shard only target for a store part": {
			data:    encodeUnitParts(storeRecords("a", "v"), []byte(wholeShardPart("s")), nil, nil),
			sources: list(func(src *StandaloneUnitSource) { src.Store, src.Shard = nil, &targetShard{} }), text: "part the target unit does not have",
		},
		"target on a shard": {
			sources: list(func(src *StandaloneUnitSource) { src.Shard = &targetShard{} }), text: "holds no part for the target unit's tenant shard",
		},
		"empty excluded prefix": {
			sources: list(func(src *StandaloneUnitSource) { src.Exclude = [][]byte{{}} }), text: "empty excluded key prefix",
		},
		"another unit's record": {
			sources: list(func(src *StandaloneUnitSource) { src.Exclude = [][]byte{[]byte("default/l")} }), text: "belongs to another unit",
		},
		"sources fail under the fence": {
			sources: func(src StandaloneUnitSource) unitSources {
				calls := 0
				return func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
					if calls++; calls > 1 {
						return nil, errCaptureFault
					}
					return []StandaloneUnitSource{src}, nil
				}
			},
			want: errCaptureFault, text: "under the fence",
		},
		"tenant removed before the fence": {
			sources: func(src StandaloneUnitSource) unitSources {
				return listedInTurn(new(int), []StandaloneUnitSource{src}, nil)
			},
			text: "holds no such unit",
		},
		"write before the fence": {
			inFence: func(st storage.Storage, _ func()) { _ = st.Set([]byte("default/k"), []byte("acknowledged")) },
			text:    "tenant/acme is not empty", notEmpty: true, wantKeys: []string{"default/k"},
		},
		"record of an unlisted database": {
			inFence: func(st storage.Storage, _ func()) { _ = st.Set([]byte("other/1"), []byte("v")) },
			text:    "is not empty", notEmpty: true, wantKeys: []string{"other/1"},
		},
		"scope check fails": {
			sources: list(func(src *StandaloneUnitSource) {
				src.Store = &faultReader{Storage: src.Store, iterErr: errCaptureFault}
			}),
			want: errCaptureFault, text: "check that it is empty",
		},
		"scope check does not close": {
			sources: list(func(src *StandaloneUnitSource) {
				src.Store = &faultReader{Storage: src.Store, closeErr: errCaptureFault}
			}),
			want: errCaptureFault, text: "check that it is empty",
		},
		"cancelled": {
			inFence: func(_ storage.Storage, cancel func()) { cancel() },
			want:    context.Canceled, text: "unit tenant/acme",
		},
		"truncated key":   {data: encodeUnitParts(append(storeRecords("a", "v"), 0x05), nil, nil, nil), want: io.ErrUnexpectedEOF, text: "record's key"},
		"truncated value": {data: encodeUnitParts(append(storeRecords("a", "v", "b"), 0x05), nil, nil, nil), want: io.ErrUnexpectedEOF, text: "record's value"},
		"stage":           {store: batchStore{setErr: errCaptureFault}, want: errCaptureFault, text: "stage a record"},
		"commit":          {store: batchStore{commitErr: errCaptureFault}, want: errCaptureFault, text: "commit its records"},
		"batch close": {
			store: batchStore{closeErr: errCaptureFault}, want: errCaptureFault, text: "close its batch",
		},
		"commit applied but failed": {
			store: batchStore{commitErr: errCaptureFault, lateCommit: true}, want: errCaptureFault, text: "commit its records",
		},
		"shard scope check fails": {
			data:    encodeUnitParts(nil, []byte(wholeShardPart("s")), nil, nil),
			sources: list(func(src *StandaloneUnitSource) { src.Shard = &targetShard{emptyErr: errCaptureFault} }),
			want:    errCaptureFault, text: "check that it is empty: its shard",
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			st := memory.NewStorage()
			tc.store.Storage = st
			src := tenantSource("acme", &tc.store)
			sources := fixedSources(src)
			if tc.sources != nil {
				sources = tc.sources(src)
			}
			held := 0
			p := NewLocalUnitProvider(BackupFenceFunc(func(context.Context) (func(), error) {
				if tc.fenceErr != nil {
					return nil, tc.fenceErr
				}
				held++
				if tc.inFence != nil {
					tc.inFence(st, cancel)
				}
				return func() { held-- }, nil
			}), sources, "")
			unit, data := acme, good
			if tc.unit.Kind != "" {
				unit = tc.unit
			}
			if tc.data != nil {
				data = tc.data
			}

			err := p.RestoreUnit(ctx, unit, data)
			if err == nil || !strings.Contains(err.Error(), tc.text) {
				t.Fatalf("RestoreUnit = %v, want an error with %q", err, tc.text)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("RestoreUnit error %v does not wrap its cause", err)
			}
			var notEmpty *RestoreTargetNotEmptyError
			var fault *BackupRestoreError
			if errors.As(err, &notEmpty) != tc.notEmpty || errors.As(err, &fault) == tc.notEmpty {
				t.Errorf("RestoreUnit error is a %T", err)
			}
			if got := slices.Sorted(maps.Keys(dumpStore(t, st))); !slices.Equal(got, tc.wantKeys) {
				t.Errorf("the store holds %q, want %q", got, tc.wantKeys)
			}
			if held != 0 || tc.store.open != 0 {
				t.Errorf("the failed restore left the fence held %d times and %d batches open", held, tc.store.open)
			}
			if !p.serial.TryLock() {
				t.Error("the failed restore left the provider locked")
			}
		})
	}
}

// TestLocalUnitProvider_RestoreUnitUsesTheSourcesUnderTheFence checks that a
// restore goes to the store its unit has once writes are held, and that both
// steps that must exclude others do: the lock from the first listing, the
// fence until the records are in.
func TestLocalUnitProvider_RestoreUnitUsesTheSourcesUnderTheFence(t *testing.T) {
	stale, current := memory.NewStorage(), memory.NewStorage()
	var serial sync.Mutex
	var steps []string
	step := func(name string) {
		steps = append(steps, name)
		if serial.TryLock() {
			serial.Unlock()
			t.Errorf("%s: a capture could run during the restore", name)
		}
	}
	listed := listedInTurn(new(int), []StandaloneUnitSource{tenantSource("acme", stale)}, []StandaloneUnitSource{tenantSource("acme", current)})
	p := NewLocalUnitProvider(BackupFenceFunc(func(context.Context) (func(), error) {
		step("acquire the fence")
		return func() {
			step("release the fence")
			if len(dumpStore(t, current)) != 1 {
				t.Error("the fence was released before the records were in")
			}
		}, nil
	}), func(ctx context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
		step(fmt.Sprintf("list, creating %d", len(create)))
		return listed(ctx, create)
	}, "").WithSerial(&serial)
	unit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	if err := p.RestoreUnit(context.Background(), unit, encodeUnitParts(storeRecords("k", "v"), nil, nil, nil)); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	if want := []string{"list, creating 1", "acquire the fence", "list, creating 0", "release the fence"}; !slices.Equal(steps, want) {
		t.Errorf("steps = %q, want %q", steps, want)
	}
	if len(dumpStore(t, stale)) != 0 {
		t.Error("the restore wrote to the store listed before the fence")
	}
	if !serial.TryLock() {
		t.Error("the restore still holds the mutex after it returned")
	}
}

func TestLocalUnitProvider_RestoreTargetFaults(t *testing.T) {
	ctx := context.Background()
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		t.Error("a refused target reached the fence")
		return func() {}, nil
	})
	system := BackupUnit{Kind: BackupUnitSystem}
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	fresh := BackupUnit{Kind: BackupUnitTenant, TenantID: "fresh"}
	empty := encodeUnitParts(nil, nil, nil, nil)
	src := tenantSource("acme", memory.NewStorage())

	failing := func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault }
	shared := src
	shared.Unit.SharedStore = true
	for name, tc := range map[string]struct {
		sources  unitSources
		unit     BackupUnit
		want     error
		text     string
		notEmpty bool
	}{
		"sources fail": {sources: failing, unit: acme, want: errCaptureFault, text: "list the node's backup units"},
		// A tenant whose databases sit in the shared store does not take a
		// unit captured from a tenant of its own host.
		"other kind of store": {sources: fixedSources(shared), unit: acme, text: "tenant/acme", notEmpty: true},
		"no system unit":      {sources: fixedSources(src), unit: system, text: "unit system: the node holds no such unit"},
		"listed twice":        {sources: fixedSources(src, src), unit: acme, text: "lists it twice"},
		"no store":            {sources: fixedSources(tenantSource("acme", nil)), unit: acme, text: "has no store"},
	} {
		p := NewLocalUnitProvider(fence, tc.sources, "")
		for verb, err := range map[string]error{
			"RestoreUnit":         p.RestoreUnit(ctx, tc.unit, empty),
			"CheckRestoreTargets": p.CheckRestoreTargets(ctx, []BackupUnit{fresh, tc.unit}, false),
		} {
			var notEmpty *RestoreTargetNotEmptyError
			if err == nil || !strings.Contains(err.Error(), tc.text) || errors.As(err, &notEmpty) != tc.notEmpty {
				t.Errorf("%s: %s = %v (%T), want an error with %q", name, verb, err, err, tc.text)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("%s: %s error %v does not wrap its cause", name, verb, err)
			}
		}
	}

	// Refused by the request alone, before the node's units are listed.
	p := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		t.Error("a malformed request reached the sources")
		return nil, nil
	}, "")
	if err := p.RestoreUnit(ctx, acme, []byte{0x05}); err == nil {
		t.Error("RestoreUnit took malformed unit parts")
	}
	for text, units := range map[string][]BackupUnit{
		"requested twice": {acme, system, acme},
		"cannot be":       {acme, {Kind: "volume"}},
		"names no tenant": {{Kind: BackupUnitTenant}},
	} {
		if err := p.CheckRestoreTargets(ctx, units, false); err == nil || !strings.Contains(err.Error(), text) {
			t.Errorf("CheckRestoreTargets(%v) = %v, want an error with %q", units, err, text)
		}
	}

	// A target whose scope cannot be read is refused, and one non-empty
	// target refuses the whole request.
	broken := src
	broken.Store = &faultReader{Storage: src.Store, iterErr: errCaptureFault}
	p = NewLocalUnitProvider(fence, fixedSources(broken), "")
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{acme}, false); !errors.Is(err, errCaptureFault) {
		t.Errorf("CheckRestoreTargets of an unreadable unit = %v, want the store's fault", err)
	}
	p = NewLocalUnitProvider(fence, fixedSources(tenantSource("acme", storeWith(t, "k"))), "")
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := p.CheckRestoreTargets(cancelled, []BackupUnit{acme}, false); !errors.Is(err, context.Canceled) {
		t.Errorf("CheckRestoreTargets with a cancelled context = %v, want its cancellation", err)
	}
	p = NewLocalUnitProvider(fence, fixedSources(src, tenantSource("held", storeWith(t, "k"))), "")
	var notEmpty *RestoreTargetNotEmptyError
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{fresh, acme, {Kind: BackupUnitTenant, TenantID: "held"}}, false); !errors.As(err, &notEmpty) || notEmpty.Unit != "tenant/held" {
		t.Errorf("CheckRestoreTargets = %v, want tenant/held not empty", err)
	}
	if !p.serial.TryLock() {
		t.Error("CheckRestoreTargets left the provider locked")
	}
}

// openFence is a write fence of a node without writers.
func openFence() BackupFence {
	return BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
}

// state is everything the node holds, by unit: a unit or an audit trail
// that does not exist has no entry.
func (n *standaloneNode) state(t *testing.T) map[string]string {
	t.Helper()
	out := map[string]string{"system": fmt.Sprintf("%q", dumpStore(t, n.system))}
	n.mu.Lock()
	defer n.mu.Unlock()
	for id, store := range n.tenants {
		out["tenant/"+id] = fmt.Sprintf("%q", dumpStore(t, store))
	}
	trail, err := os.ReadFile(n.audit)
	if err == nil {
		out["audit"] = string(trail)
	} else if !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return out
}

// writeTrailFile makes content the node's audit trail.
func (n *standaloneNode) writeTrailFile(t *testing.T, content string) {
	t.Helper()
	if err := os.WriteFile(n.audit, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// restorer is a service of node n over the backups in sink.
func (n *standaloneNode) restorer(t *testing.T, sink *mapSink) *BackupService {
	t.Helper()
	return newStandaloneService(t, n.provider(), WithBackupSink(sink))
}

const backedUpTrail = "record-1\nrecord-2\n"

// backedUpNode is a node with a record in every unit and the whole-node
// backup of it in a sink.
func backedUpNode(t *testing.T) (*standaloneNode, *mapSink, string) {
	t.Helper()
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/s1", "sys", src.system)
	src.put(t, "second/s2", "sys2", src.system)
	// Outside every database: the whole unit is carried.
	src.put(t, "catalog/users/u1", "user", src.system)
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	src.put(t, "default/g1", "globex", src.tenants["globex"])
	src.writeTrailFile(t, backedUpTrail)
	sink := newMapSink()
	info, err := src.restorer(t, sink).CreateBackup(context.Background(), standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	return src, sink, info.ID
}

// clone is a copy of m whose backups can be tampered with on their own.
func (m *mapSink) clone() *mapSink {
	out := newMapSink()
	maps.Copy(out.infos, m.infos)
	for id, shards := range m.shards {
		out.shards[id] = map[uint64][]byte{}
		for shard, data := range shards {
			out.shards[id][shard] = bytes.Clone(data)
		}
	}
	for id, env := range m.envs {
		copied := *env
		copied.SealedManifest = bytes.Clone(env.SealedManifest)
		out.envs[id] = &copied
	}
	return out
}

// editManifest changes the sealed manifest of backup id, as only a holder of
// the backup's key can.
func (m *mapSink) editManifest(t *testing.T, id string, edit func(*backupManifest)) {
	t.Helper()
	ctx := context.Background()
	svc := newStandaloneNode(t).restorer(t, m)
	entry, err := svc.loadEntry(ctx, id)
	if err != nil {
		t.Fatalf("loadEntry: %v", err)
	}
	gcm, manifest, err := svc.resolveManifest(ctx, entry, "")
	if err != nil {
		t.Fatalf("resolveManifest: %v", err)
	}
	edit(manifest)
	sealed, err := sealManifest(gcm, manifest, buildManifestAAD(id, entry.info.Destination, entry.envelope.FormatVersion))
	if err != nil {
		t.Fatalf("sealManifest: %v", err)
	}
	m.envs[id].SealedManifest = sealed
}

// hasError reports whether err is, or wraps, an E.
func hasError[E error](err error) bool {
	var want E
	return errors.As(err, &want)
}

// A full restore gives a fresh node every unit and the audit trail of the
// backup, and only what the backup holds.
func TestStandaloneBackup_FullAndSelectiveRestore(t *testing.T) {
	ctx := context.Background()
	src, sink, id := backedUpNode(t)
	want := src.state(t)
	// What is written after the backup is not in it.
	src.writeTrailFile(t, backedUpTrail+"late\n")
	src.put(t, "default/late", "late", src.system, src.tenants["acme"])

	dst := newStandaloneNode(t)
	svc := dst.restorer(t, sink)
	res, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: id, ValidateFirst: true})
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if res.BackupID != id || res.ShardsRestored != 3 || len(res.Errors) != 0 {
		t.Errorf("result = %+v, want three units restored", res)
	}
	if got := dst.state(t); !maps.Equal(got, want) {
		t.Errorf("the restored node holds %v, want %v", got, want)
	}
	if fi, err := os.Stat(dst.audit); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("the restored trail = %v, %v; want it readable by its owner only", fi, err)
	}

	// A second restore finds every unit written, and changes none.
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: id}); !hasError[*RestoreTargetNotEmptyError](err) {
		t.Errorf("a second RestoreBackup = %v, want the target not empty", err)
	}
	if got := dst.state(t); !maps.Equal(got, want) {
		t.Errorf("the refused restore left %v, want %v", got, want)
	}

	// The backup's key file has another name here: the request names it.
	moved := sink.clone()
	moved.envs[id].KeyRef = "no-such.key"
	fresh := newStandaloneNode(t)
	if _, err := fresh.restorer(t, moved).RestoreBackup(ctx, RestoreOptions{BackupID: id, DecryptionKeyRef: writeTestKeyFile(t, 41)}); err != nil {
		t.Errorf("RestoreBackup with the key's name in the request: %v", err)
	}
	if got := fresh.state(t); !maps.Equal(got, want) {
		t.Errorf("the node restored with the named key holds %v, want %v", got, want)
	}

	// A selection of the whole backup, or of a backup of just that selection,
	// writes what it names and nothing else, beside whatever the node holds.
	q := func(kv ...string) string {
		m := map[string]string{}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return fmt.Sprintf("%q", m)
	}
	for name, tc := range map[string]struct {
		tenants, databases []string
		part               RestorePart
		restored           int
		want               map[string]string
	}{
		"a tenant": {tenants: []string{"acme", "acme"}, restored: 1, want: map[string]string{
			"system": q("default/mine", "m"), "tenant/acme": q("default/a1", "acme"),
		}},
		"both tenants": {tenants: []string{"globex", "acme"}, part: RestorePartTenants, restored: 2, want: map[string]string{
			"system": q("default/mine", "m"), "tenant/acme": q("default/a1", "acme"), "tenant/globex": q("default/g1", "globex"),
		}},
		"a tenant's database": {tenants: []string{"acme"}, databases: []string{"default"}, restored: 1, want: map[string]string{
			"system": q("default/mine", "m"), "tenant/acme": q("default/a1", "acme"),
		}},
		"a system database": {databases: []string{"second", "second"}, restored: 1, want: map[string]string{
			"system": q("default/mine", "m", "second/s2", "sys2"),
		}},
	} {
		tc.want["audit"] = "own\n"
		opts := standaloneOpts(t)
		opts.Tenants, opts.Databases = tc.tenants, tc.databases
		node, whole, wholeID := backedUpNode(t)
		partial := newMapSink()
		info, err := node.restorer(t, partial).CreateBackup(ctx, opts)
		if err != nil {
			t.Fatalf("%s: CreateBackup: %v", name, err)
		}
		if info.ShardCount != tc.restored || info.Status != BackupStatusComplete {
			t.Errorf("%s: the backup is %+v, want the %d units selected and no trail", name, info, tc.restored)
		}
		for from, backup := range map[string]struct {
			sink *mapSink
			id   string
		}{"whole backup": {whole, wholeID}, "backup of it": {partial, info.ID}} {
			dst := newStandaloneNode(t)
			dst.put(t, "default/mine", "m", dst.system)
			dst.writeTrailFile(t, "own\n")
			svc, req := dst.restorer(t, backup.sink), RestoreOptions{BackupID: backup.id, Tenants: tc.tenants, Databases: tc.databases, Part: tc.part}
			res, err := svc.RestoreBackup(ctx, req)
			if err != nil || res.ShardsRestored != tc.restored {
				t.Errorf("%s from the %s: RestoreBackup = %+v, %v; want %d units", name, from, res, err, tc.restored)
			}
			if _, err := svc.RestoreBackup(ctx, req); !hasError[*RestoreTargetNotEmptyError](err) {
				t.Errorf("%s from the %s: a second RestoreBackup = %v, want the target not empty", name, from, err)
			}
			if got := dst.state(t); !maps.Equal(got, tc.want) {
				t.Errorf("%s from the %s: the node holds %v, want %v", name, from, got, tc.want)
			}
		}
	}
}

// Each part of a restore writes that part only, and looks at no other: the
// node appends its own records to the trail between the parts.
func TestStandaloneBackup_RestoreByPart(t *testing.T) {
	ctx := context.Background()
	src, sink, id := backedUpNode(t)
	from := src.state(t)
	dst := newStandaloneNode(t)
	locked := true
	provider := NewLocalUnitProvider(openFence(), func(ctx context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
		if locked {
			return nil, errCaptureFault
		}
		return dst.sources(ctx, create)
	}, dst.audit)
	svc := newStandaloneService(t, provider, WithBackupSink(sink))
	want := dst.state(t)
	step := func(part RestorePart, units int, changed ...string) {
		t.Helper()
		for _, name := range changed {
			want[name] = from[name]
		}
		res, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: id, Part: part})
		if err != nil || res.ShardsRestored != units {
			t.Fatalf("part %d: result = %+v, %v; want %d units restored", part, res, err, units)
		}
		if got := dst.state(t); !maps.Equal(got, want) {
			t.Fatalf("part %d left %v, want %v", part, got, want)
		}
	}

	// The trail is restored while the node cannot list its units yet.
	step(RestorePartAudit, 0, "audit")
	locked = false
	want["audit"] = backedUpTrail + "boot\n"
	dst.writeTrailFile(t, want["audit"])
	step(RestorePartSystem, 1, "system")
	step(RestorePartTenants, 2, "tenant/acme", "tenant/globex")

	for _, part := range []RestorePart{RestorePartAudit, RestorePartSystem, RestorePartTenants} {
		if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: id, Part: part}); !hasError[*RestoreTargetNotEmptyError](err) {
			t.Errorf("part %d again = %v, want the target not empty", part, err)
		}
	}
	if got := dst.state(t); !maps.Equal(got, want) {
		t.Errorf("the refused parts left %v, want %v", got, want)
	}
}

// One target that holds a record refuses the restore before the first
// import, whichever it is.
func TestStandaloneBackup_FullRestoreChecksEveryUnitFirst(t *testing.T) {
	_, sink, id := backedUpNode(t)
	for unit, fill := range map[string]func(*standaloneNode){
		"audit":         func(n *standaloneNode) { n.writeTrailFile(t, "own\n") },
		"system":        func(n *standaloneNode) { n.put(t, "k", "own", n.system) },
		"tenant/acme":   func(n *standaloneNode) { n.put(t, "k", "own", n.tenants["acme"]) },
		"tenant/globex": func(n *standaloneNode) { n.put(t, "k", "own", n.tenants["globex"]) },
	} {
		dst := newStandaloneNode(t, "acme", "globex")
		fill(dst)
		before := dst.state(t)
		_, err := dst.restorer(t, sink).RestoreBackup(context.Background(), RestoreOptions{BackupID: id})
		var notEmpty *RestoreTargetNotEmptyError
		if !errors.As(err, &notEmpty) || notEmpty.Unit != unit {
			t.Errorf("RestoreBackup onto a node with a written %s = %v, want it not empty", unit, err)
		}
		if after := dst.state(t); !maps.Equal(before, after) {
			t.Errorf("the restore refused for %s changed the target from %v to %v", unit, before, after)
		}
	}
}

// A unit or a manifest that was changed in the store refuses the restore,
// and each of its parts, before anything is written.
func TestStandaloneBackup_TamperedUnitRefusedBeforeImport(t *testing.T) {
	ctx := context.Background()
	_, sink, id := backedUpNode(t)
	refused := func(what string, sink *mapSink, is func(error) bool) {
		t.Helper()
		dst := newStandaloneNode(t)
		before := dst.state(t)
		for part := RestorePartAll; part <= RestorePartTenants; part++ {
			if _, err := dst.restorer(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: id, Part: part}); !is(err) {
				t.Errorf("%s: part %d = %v (%T)", what, part, err, err)
			}
		}
		if after := dst.state(t); !maps.Equal(before, after) {
			t.Errorf("%s: the refused restore changed the target from %v to %v", what, before, after)
		}
	}
	if len(sink.shards[id]) != 4 {
		t.Fatalf("the backup holds %d artifacts, want 4", len(sink.shards[id]))
	}
	for artifact := range sink.shards[id] {
		unit := fmt.Sprintf("artifact %d", artifact)
		tampered := sink.clone()
		tampered.shards[id][artifact][0] ^= 0xff
		refused(unit+" changed", tampered, func(err error) bool {
			// The digest refuses it, before its key opens it.
			var vf *BackupVerificationFailedError
			return errors.As(err, &vf) && vf.ShardID == artifact && hasError[*BackupChecksumMismatchError](err)
		})
		missing := sink.clone()
		delete(missing.shards[id], artifact)
		refused(unit+" missing", missing, func(err error) bool {
			var vf *BackupVerificationFailedError
			return errors.As(err, &vf) && vf.ShardID == artifact && hasError[*BackupShardNotFoundError](err)
		})
	}
	manifest := sink.clone()
	manifest.envs[id].SealedManifest[0] ^= 0xff
	refused("manifest changed", manifest, hasError[*BackupManifestInvalidError])

	if _, err := newStandaloneNode(t).restorer(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: id}); err != nil {
		t.Errorf("RestoreBackup of the intact backup: %v", err)
	}
}

// Whatever else is wrong with the request or the backup refuses the whole
// restore too.
func TestStandaloneBackup_RestoreFaults(t *testing.T) {
	_, sink, id := backedUpNode(t)
	edit := func(change func(*backupManifest)) func(*mapSink) {
		return func(m *mapSink) { m.editManifest(t, id, change) }
	}
	unit := func(m *backupManifest, kind BackupUnitKind) *backupManifestUnit {
		i := slices.IndexFunc(m.Units, func(u backupManifestUnit) bool { return u.Kind == kind })
		if i < 0 {
			t.Fatalf("the manifest has no %s unit", kind)
		}
		return &m.Units[i]
	}
	for name, tc := range map[string]struct {
		tamper func(*mapSink)
		opts   RestoreOptions
		is     func(error) bool
	}{
		"unknown backup": {opts: RestoreOptions{BackupID: "no-such-backup"}, is: hasError[*BackupNotFoundError]},
		"shard ids": {opts: RestoreOptions{TargetShards: []uint64{0}}, is: func(err error) bool {
			var mode *BackupAddressingModeError
			return errors.As(err, &mode) && *mode == BackupAddressingModeError{"target_shards", BackupRunModeStandalone}
		}},
		"part below the first": {opts: RestoreOptions{Part: -1}, is: hasError[*BackupRestoreError]},
		"part past the last":   {opts: RestoreOptions{Part: RestorePartTenants + 1}, is: hasError[*BackupRestoreError]},
		"changed, validated first": {
			tamper: func(m *mapSink) { m.shards[id][0][0] ^= 0xff }, opts: RestoreOptions{ValidateFirst: true},
			is: func(err error) bool {
				return hasError[*BackupChecksumMismatchError](err) && !hasError[*BackupVerificationFailedError](err)
			},
		},
		"another key": {opts: RestoreOptions{DecryptionKeyRef: writeTestKeyFile(t, 42)}, is: hasError[*BackupDecryptionFailedError]},
		"encryption denied in the metadata": {
			tamper: func(m *mapSink) {
				info := m.infos[id]
				info.Encryption = EncryptionNone
				m.infos[id] = info
			},
			opts: RestoreOptions{AllowPlaintext: true}, is: hasError[*BackupMetadataMismatchError],
		},
		"envelope removed": {tamper: func(m *mapSink) { m.envs[id] = nil }, opts: RestoreOptions{AllowPlaintext: true}, is: hasError[*BackupMetadataMismatchError]},
		"selected units":   {tamper: edit(func(m *backupManifest) { m.WholeNode = false }), is: hasError[*BackupNotWholeNodeError]},
		"selected units with a trail": {
			tamper: edit(func(m *backupManifest) { m.WholeNode = false }), opts: RestoreOptions{Tenants: []string{"acme"}}, is: hasError[*BackupManifestInvalidError],
		},
		"selected units with a trail's length": {
			tamper: edit(func(m *backupManifest) { m.WholeNode, m.Units = false, m.Units[:2] }), opts: RestoreOptions{Tenants: []string{"acme"}}, is: hasError[*BackupManifestInvalidError],
		},
		"no unit": {
			tamper: edit(func(m *backupManifest) { m.WholeNode, m.Units, m.AuditOffset = false, nil, 0 }), opts: RestoreOptions{Tenants: []string{"acme"}}, is: hasError[*BackupManifestInvalidError],
		},
		"unknown tenant": {opts: RestoreOptions{Tenants: []string{"acme", "nobody"}}, is: func(err error) bool {
			var missing *BackupUnitNotFoundError
			return errors.As(err, &missing) && missing.Unit == "tenant/nobody"
		}},
		"unknown database": {opts: RestoreOptions{Tenants: []string{"acme"}, Databases: []string{"second"}}, is: func(err error) bool {
			var missing *BackupUnitNotFoundError
			return errors.As(err, &missing) && missing.Unit == "tenant/acme/second"
		}},
		"part without the selected units": {opts: RestoreOptions{Tenants: []string{"acme"}, Part: RestorePartSystem}, is: func(err error) bool {
			return hasError[*BackupRestoreError](err) && strings.Contains(err.Error(), "holds none of the selected units")
		}},
		"selected unit changed": {
			tamper: func(m *mapSink) { m.shards[id][1][0] ^= 0xff }, opts: RestoreOptions{Tenants: []string{"acme"}}, is: hasError[*BackupVerificationFailedError],
		},
		"no system unit":   {tamper: edit(func(m *backupManifest) { m.Units = m.Units[1:] }), is: hasError[*BackupManifestInvalidError]},
		"unit named twice": {tamper: edit(func(m *backupManifest) { m.Units = append(m.Units, m.Units[1]) }), is: hasError[*BackupManifestInvalidError]},
		"unknown kind":     {tamper: edit(func(m *backupManifest) { m.Units[1].Kind = "volume" }), is: hasError[*BackupManifestInvalidError]},
		"no tenant ID":     {tamper: edit(func(m *backupManifest) { m.Units[1].TenantID = "" }), is: hasError[*BackupManifestInvalidError]},
		"audit trail left out": {
			tamper: edit(func(m *backupManifest) { m.Units = m.Units[:len(m.Units)-1] }), is: hasError[*BackupManifestInvalidError],
		},
		"audit trail of another length": {tamper: edit(func(m *backupManifest) { m.AuditOffset-- }), is: hasError[*BackupManifestInvalidError]},
		"tenants' keys swapped": {
			tamper: edit(func(m *backupManifest) {
				m.Units[1].WrappedDEK, m.Units[2].WrappedDEK = m.Units[2].WrappedDEK, m.Units[1].WrappedDEK
			}),
			is: hasError[*BackupVerificationFailedError],
		},
		"tenant's key removed": {
			tamper: edit(func(m *backupManifest) { unit(m, BackupUnitTenant).WrappedDEK = nil }), is: hasError[*BackupDecryptionFailedError],
		},
	} {
		t.Run(name, func(t *testing.T) {
			backups := sink.clone()
			if tc.tamper != nil {
				tc.tamper(backups)
			}
			if tc.opts.BackupID == "" {
				tc.opts.BackupID = id
			}
			dst := newStandaloneNode(t)
			before := dst.state(t)
			if res, err := dst.restorer(t, backups).RestoreBackup(context.Background(), tc.opts); res != nil || !tc.is(err) {
				t.Errorf("RestoreBackup = %v, %v (%T)", res, err, err)
			}
			if after := dst.state(t); !maps.Equal(before, after) {
				t.Errorf("the refused restore changed the target from %v to %v", before, after)
			}
		})
	}

	t.Run("cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		dst := newStandaloneNode(t)
		before := dst.state(t)
		if _, err := dst.restorer(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: id}); !errors.Is(err, context.Canceled) {
			t.Errorf("RestoreBackup = %v, want its cancellation", err)
		}
		if after := dst.state(t); !maps.Equal(before, after) {
			t.Errorf("the cancelled restore changed the target from %v to %v", before, after)
		}
	})
	t.Run("no trail on the target", func(t *testing.T) {
		dst := newStandaloneNode(t)
		dst.audit = ""
		before := dumpStore(t, dst.system)
		_, err := dst.restorer(t, sink).RestoreBackup(context.Background(), RestoreOptions{BackupID: id})
		if !hasError[*BackupRestoreError](err) || !strings.Contains(err.Error(), "no audit trail") {
			t.Errorf("RestoreBackup = %v, want the trail refused", err)
		}
		if len(dst.tenants) != 0 || !maps.Equal(before, dumpStore(t, dst.system)) {
			t.Error("a unit was imported without the audit trail")
		}
	})
	t.Run("import fails", func(t *testing.T) {
		// The system unit is imported, the first tenant's commit fails, and
		// the second tenant is not started.
		dst := newStandaloneNode(t)
		provider := NewLocalUnitProvider(openFence(), func(ctx context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
			srcs, err := dst.sources(ctx, create)
			for i := range srcs {
				if srcs[i].Unit.TenantID == "acme" {
					srcs[i].Store = &batchStore{Storage: srcs[i].Store, commitErr: errCaptureFault}
				}
			}
			return srcs, err
		}, dst.audit)
		res, err := newStandaloneService(t, provider, WithBackupSink(sink)).RestoreBackup(context.Background(), RestoreOptions{BackupID: id})
		if !errors.Is(err, errCaptureFault) || res == nil || res.ShardsRestored != 1 {
			t.Errorf("RestoreBackup = %+v, %v; want one unit restored and the commit's fault", res, err)
		}
		if _, started := dst.tenants["globex"]; started || len(dumpStore(t, dst.tenants["acme"])) != 0 {
			t.Error("the restore went on after the failed import")
		}
	})
}

// A backup of a node without a trail is not restored onto a node that has
// records in its own: they would read as the restored node's history.
func TestStandaloneBackup_FullRestoreWithoutSourceTrailRefusesTargetTrail(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	info, err := src.restorer(t, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst := newStandaloneNode(t)
	dst.writeTrailFile(t, "unrelated\n")
	before := dst.state(t)
	svc := dst.restorer(t, sink)
	for _, part := range []RestorePart{RestorePartAll, RestorePartAudit} {
		var notEmpty *RestoreTargetNotEmptyError
		if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: part}); !errors.As(err, &notEmpty) || notEmpty.Unit != "audit" {
			t.Errorf("part %d onto a written trail = %v, want the trail not empty", part, err)
		}
	}
	if after := dst.state(t); !maps.Equal(before, after) {
		t.Errorf("the refused restore changed the target from %v to %v", before, after)
	}

	if err := os.Remove(dst.audit); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("RestoreBackup onto a node without a trail: %v", err)
	}
	// No trail in the backup, so none is made on the target.
	if got, want := dst.state(t), src.state(t); !maps.Equal(got, want) {
		t.Errorf("the restored node holds %v, want %v", got, want)
	}
}

// The trail file is reached inside its own directory only: a link planted in
// its place writes nothing outside.
func TestStandaloneBackup_AuditRestoreRefusesSymlinkOutsideTrailDir(t *testing.T) {
	ctx := context.Background()
	dir, outside := t.TempDir(), t.TempDir()
	trail := filepath.Join(dir, "audit.trail")
	p := NewLocalUnitProvider(openFence(), fixedSources(), trail)
	refused := func(what string) {
		t.Helper()
		for verb, err := range map[string]error{
			"CheckRestoreTargets": p.CheckRestoreTargets(ctx, nil, true),
			"RestoreAudit":        p.RestoreAudit(ctx, frameTrail("", "restored")),
			"RestoreAudit(nil)":   p.RestoreAudit(ctx, nil),
		} {
			if !hasError[*BackupRestoreError](err) {
				t.Errorf("%s of %s = %v, want a BackupRestoreError", verb, what, err)
			}
		}
	}
	empty := filepath.Join(outside, "empty")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for what, target := range map[string]string{
		"a link to a missing file outside": filepath.Join(outside, "missing"),
		"a link to an empty file outside":  empty,
	} {
		if err := os.Symlink(target, trail); err != nil {
			t.Fatal(err)
		}
		refused(what)
		// The write itself is confined too, not only the check before it.
		if err := restoreTrail(trail, frameTrail("", "restored")); err == nil {
			t.Errorf("restoreTrail wrote through %s", what)
		}
		if err := os.Remove(trail); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(outside)
	if err != nil || len(entries) != 1 {
		t.Errorf("the outside directory holds %v, %v; want the empty file only", entries, err)
	}
	if data, err := os.ReadFile(empty); err != nil || len(data) != 0 {
		t.Errorf("the file outside holds %q, %v; want it empty", data, err)
	}

	if err := os.Mkdir(trail, 0o700); err != nil {
		t.Fatal(err)
	}
	refused("a directory")
	if err := os.Remove(trail); err != nil {
		t.Fatal(err)
	}
	if err := p.RestoreAudit(ctx, frameTrail("", "restored")); err != nil {
		t.Fatalf("RestoreAudit of a regular trail: %v", err)
	}
	if data, err := os.ReadFile(trail); err != nil || string(data) != "restored" {
		t.Errorf("the trail holds %q, %v; want the restored bytes", data, err)
	}
}

// faultTrail is a trail file whose verbs fail as set.
type faultTrail struct {
	bytes.Buffer
	short                          bool
	writeErr, syncErr, truncateErr error
}

func (f *faultTrail) Write(p []byte) (int, error) {
	if f.short {
		p = p[:len(p)/2]
	}
	n, _ := f.Buffer.Write(p)
	return n, f.writeErr
}

func (f *faultTrail) Sync() error { return f.syncErr }

func (f *faultTrail) Truncate(size int64) error {
	if f.truncateErr != nil {
		return f.truncateErr
	}
	f.Buffer.Truncate(int(size))
	return nil
}

func TestLocalUnitProvider_RestoreAuditRefusals(t *testing.T) {
	ctx := context.Background()
	p := NewLocalUnitProvider(openFence(), fixedSources(), "")
	if err := p.RestoreAudit(ctx, nil); err != nil {
		t.Errorf("RestoreAudit of no trail onto none = %v", err)
	}
	if err := p.RestoreAudit(ctx, frameTrail("", "trail")); !hasError[*BackupRestoreError](err) {
		t.Errorf("RestoreAudit on a node without a trail = %v, want a BackupRestoreError", err)
	}

	// A trail directory that is missing holds no trail, but takes none.
	dir := t.TempDir()
	p = NewLocalUnitProvider(openFence(), fixedSources(), filepath.Join(dir, "missing", "audit.trail"))
	if err := p.CheckRestoreTargets(ctx, nil, true); err != nil {
		t.Errorf("CheckRestoreTargets of a missing directory = %v", err)
	}
	if err := p.RestoreAudit(ctx, frameTrail("", "trail")); !errors.Is(err, os.ErrNotExist) || !hasError[*BackupRestoreError](err) {
		t.Errorf("RestoreAudit into a missing directory = %v, want it refused", err)
	}
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	p = NewLocalUnitProvider(openFence(), fixedSources(), filepath.Join(file, "audit.trail"))
	if err := p.CheckRestoreTargets(ctx, nil, true); !hasError[*BackupRestoreError](err) {
		t.Errorf("CheckRestoreTargets under a file = %v, want a BackupRestoreError", err)
	}

	// A record appended before the fence was had is kept, and refuses the
	// restore.
	trail := filepath.Join(dir, "audit.trail")
	held := 0
	p = NewLocalUnitProvider(BackupFenceFunc(func(context.Context) (func(), error) {
		held++
		return func() { held-- }, os.WriteFile(trail, []byte("own"), 0o600)
	}), fixedSources(), trail)
	var notEmpty *RestoreTargetNotEmptyError
	if err := p.RestoreAudit(ctx, frameTrail("", "restored")); !errors.As(err, &notEmpty) || notEmpty.Unit != "audit" {
		t.Errorf("RestoreAudit over a trail = %v, want it not empty", err)
	}
	if err := p.RestoreAudit(ctx, nil); !errors.As(err, &notEmpty) {
		t.Errorf("RestoreAudit of no trail over a trail = %v, want it not empty", err)
	}
	if data, err := os.ReadFile(trail); err != nil || string(data) != "own" {
		t.Errorf("the trail holds %q, %v; want its own record", data, err)
	}
	if held != 0 || !p.serial.TryLock() {
		t.Errorf("RestoreAudit left the fence held %d times, or the provider locked", held)
	}

	p = NewLocalUnitProvider(BackupFenceFunc(func(context.Context) (func(), error) { return nil, errCaptureFault }), fixedSources(), filepath.Join(dir, "other"))
	if err := p.RestoreAudit(ctx, frameTrail("", "trail")); !errors.Is(err, errCaptureFault) || !hasError[*BackupRestoreError](err) {
		t.Errorf("RestoreAudit without the fence = %v, want the fence's fault", err)
	}

	// A rotated file is a trail of the target too, beside an empty active one.
	rotated := filepath.Join(t.TempDir(), "audit.trail")
	writeTrailFiles(t, filepath.Dir(rotated), map[string]string{"audit.trail": "", "audit-1.trail": "old"})
	p = NewLocalUnitProvider(openFence(), fixedSources(), rotated)
	for verb, err := range map[string]error{
		"CheckRestoreTargets": p.CheckRestoreTargets(ctx, nil, true),
		"RestoreAudit":        p.RestoreAudit(ctx, frameTrail("", "trail")),
		"RestoreAudit(nil)":   p.RestoreAudit(ctx, nil),
	} {
		if !errors.As(err, &notEmpty) || notEmpty.Unit != "audit" {
			t.Errorf("%s over a rotated file = %v, want it not empty", verb, err)
		}
	}

	// A write that fails leaves no part of the trail behind.
	for name, f := range map[string]*faultTrail{
		"write": {short: true, writeErr: errCaptureFault},
		"sync":  {syncErr: errCaptureFault},
	} {
		if err := writeTrail(f, []byte("trail")); !errors.Is(err, errCaptureFault) || f.Len() != 0 {
			t.Errorf("%s fails: writeTrail = %v with %q left, want the fault and an empty trail", name, err, f.String())
		}
	}
	both := &faultTrail{syncErr: errCaptureFault, truncateErr: os.ErrClosed}
	if err := writeTrail(both, []byte("trail")); !errors.Is(err, errCaptureFault) || !errors.Is(err, os.ErrClosed) {
		t.Errorf("writeTrail = %v, want both faults", err)
	}
}

// creatingNode is a node whose sources create the tenants a restore asks for,
// and that can remove one again. fenced tells whether its write fence is held.
type creatingNode struct {
	mu      sync.Mutex
	tenants map[string]*StandaloneUnitSource
	// make gives the parts of a tenant the node creates.
	make func() StandaloneUnitSource
	// discard, when set, replaces the removal of a created tenant.
	discard  func(ctx context.Context) error
	discards int
	fenced   atomic.Bool
	// onAcquire, when set, runs as the fence is acquired.
	onAcquire func(ctx context.Context) error
}

func (n *creatingNode) provider(t *testing.T) *LocalUnitProvider {
	return NewLocalUnitProvider(BackupFenceFunc(func(ctx context.Context) (func(), error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if n.onAcquire != nil {
			if err := n.onAcquire(ctx); err != nil {
				return nil, err
			}
		}
		if n.fenced.Swap(true) {
			return nil, errors.New("the fence is held already")
		}
		return func() { n.fenced.Store(false) }, nil
	}), func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
		n.mu.Lock()
		defer n.mu.Unlock()
		created := map[string]bool{}
		for _, u := range create {
			if n.tenants[u.TenantID] == nil {
				src := n.make()
				n.tenants[u.TenantID], created[u.TenantID] = &src, true
			}
		}
		out := make([]StandaloneUnitSource, 0, len(n.tenants))
		for id, src := range n.tenants {
			listed := *src
			listed.Unit = BackupUnit{Kind: BackupUnitTenant, TenantID: id}
			listed.Created = created[id]
			// Set for a tenant that was there before too: Created alone
			// decides.
			listed.Discard = func(ctx context.Context) error {
				if n.fenced.Load() {
					t.Error("a tenant is removed while the write fence is held")
				}
				if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
					t.Errorf("a tenant is removed under a context that is done or has no deadline: %v", ctx.Err())
				}
				n.mu.Lock()
				defer n.mu.Unlock()
				n.discards++
				if n.discard != nil {
					return n.discard(ctx)
				}
				delete(n.tenants, id)
				return nil
			}
			out = append(out, listed)
		}
		return out, nil
	}, "")
}

// recordCatalog holds a tenant's catalog record.
type recordCatalog struct {
	mu     sync.Mutex
	record string
	// rival, when set, is the record another create writes first.
	rival string
	// writeErr fails a write of the record, which is in all the same when
	// late is set.
	readErr, writeErr, removeErr error
	late                         bool
	// onRead and onWrite run before the record is read or written.
	onRead, onWrite func()
}

func (c *recordCatalog) ReadRecord(ctx context.Context) ([]byte, error) {
	if c.onRead != nil {
		c.onRead()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := errors.Join(c.readErr, ctx.Err()); err != nil || c.record == "" {
		return nil, err
	}
	return []byte(c.record), nil
}

func (c *recordCatalog) RestoreRecord(ctx context.Context, record []byte) error {
	if c.held() != "" {
		return nil
	}
	return c.write(ctx, record)
}

func (c *recordCatalog) CreateRecord(ctx context.Context, record []byte) error {
	c.mu.Lock()
	if c.rival != "" {
		c.record = c.rival
	}
	c.mu.Unlock()
	if held := c.held(); held != "" && held != string(record) {
		return fmt.Errorf("create the tenant: %w", ErrUnitRecordHeld)
	}
	return c.write(ctx, record)
}

func (c *recordCatalog) RemoveRecord(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := errors.Join(c.removeErr, ctx.Err()); err != nil {
		return err
	}
	c.record = ""
	return nil
}

func (c *recordCatalog) write(ctx context.Context, record []byte) error {
	if c.onWrite != nil {
		c.onWrite()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	err := errors.Join(c.writeErr, ctx.Err())
	if err == nil || c.late {
		c.record = string(record)
	}
	return err
}

func (c *recordCatalog) held() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.record
}

// acmeUnit is a tenant's unit, and acmeData its data with every part a restore
// writes.
var (
	acmeUnit = BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	acmeData = encodeUnitParts(storeRecords("home/a", "v"), []byte(wholeShardPart("snap")), []byte("acme-record"), nil)
)

func TestStandaloneBackup_TenantDEKIsolation(t *testing.T) {
	ctx := context.Background()
	_, sink, id := backedUpNode(t)
	svc := newStandaloneNode(t).restorer(t, sink)
	entry, err := svc.loadEntry(ctx, id)
	if err != nil {
		t.Fatalf("loadEntry: %v", err)
	}
	_, manifest, err := svc.resolveManifest(ctx, entry, "")
	if err != nil {
		t.Fatalf("resolveManifest: %v", err)
	}
	units := map[string]backupManifestUnit{}
	for _, mu := range manifest.Units {
		units[mu.TenantID] = mu
	}
	for _, owner := range []string{"acme", "globex"} {
		envelope := *entry.envelope
		envelope.WrappedDEK = units[owner].WrappedDEK
		gcm, err := svc.resolveDEK(ctx, &backupEntry{info: entry.info, envelope: &envelope}, "")
		if err != nil {
			t.Fatalf("open %s's key: %v", owner, err)
		}
		for _, tenant := range []string{"acme", "globex"} {
			artifact := units[tenant].Artifact
			aad := buildShardAAD(id, entry.info.Destination, artifact, entry.envelope.FormatVersion)
			if _, err := decryptShard(gcm, aad, entry.shards[artifact]); (err == nil) != (owner == tenant) {
				t.Errorf("%s's unit under %s's key: %v", tenant, owner, err)
			}
		}
	}
}

// TestStandaloneBackup_CreatedTenantDiscardedWhenFenceFails: a tenant the
// restore created is removed when the restore fails before it imports, with a
// cancelled context too, and a retry then finds an empty target. A tenant that
// was there before stays, with its record.
func TestStandaloneBackup_CreatedTenantDiscardedWhenFenceFails(t *testing.T) {
	for name, cancelled := range map[string]bool{"fence refused": false, "context cancelled": true} {
		for _, before := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, there before %t", name, before), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				want := errCaptureFault
				catalog := &recordCatalog{}
				n := &creatingNode{tenants: map[string]*StandaloneUnitSource{}, onAcquire: func(context.Context) error { return errCaptureFault }}
				if cancelled {
					cancel()
					want, n.onAcquire = context.Canceled, nil
				}
				n.make = func() StandaloneUnitSource {
					return StandaloneUnitSource{Store: memory.NewStorage(), Shard: &targetShard{}, Catalog: catalog}
				}
				if before {
					src := n.make()
					n.tenants["acme"], catalog.record = &src, "own-record"
				}
				p := n.provider(t)
				if err := p.RestoreUnit(ctx, acmeUnit, acmeData); !errors.Is(err, want) {
					t.Fatalf("RestoreUnit = %v, want %v", err, want)
				}
				if left := n.tenants["acme"] != nil; left != before || (n.discards == 0) != before {
					t.Errorf("the tenant is there: %t, after %d removals", left, n.discards)
				}
				wantRecord := ""
				if before {
					wantRecord = "own-record"
				}
				if got := catalog.held(); got != wantRecord {
					t.Errorf("the catalog holds %q, want %q", got, wantRecord)
				}

				n.onAcquire = nil
				if err := p.RestoreUnit(context.Background(), acmeUnit, acmeData); err != nil {
					t.Fatalf("a second RestoreUnit: %v", err)
				}
				if !before {
					wantRecord = "acme-record"
				}
				if got := dumpStore(t, n.tenants["acme"].Store); got["home/a"] != "v" || catalog.held() != wantRecord {
					t.Errorf("the restored tenant holds %v and record %q, want record %q", got, catalog.held(), wantRecord)
				}
			})
		}
	}
}

// TestStandaloneBackup_RefusedRestoreKeepsATenantWithData: a tenant that holds
// data keeps it, and its record, when a restore onto it is refused.
func TestStandaloneBackup_RefusedRestoreKeepsATenantWithData(t *testing.T) {
	catalog := &recordCatalog{record: "own-record"}
	n := &creatingNode{tenants: map[string]*StandaloneUnitSource{
		"acme": {Store: storeWith(t, "home/own"), Shard: &targetShard{}, Catalog: catalog},
	}}
	if err := n.provider(t).RestoreUnit(context.Background(), acmeUnit, acmeData); !hasError[*RestoreTargetNotEmptyError](err) {
		t.Fatalf("RestoreUnit = %v, want the tenant not empty", err)
	}
	if n.tenants["acme"] == nil || n.discards != 0 || catalog.held() != "own-record" {
		t.Fatalf("the tenant was removed %d times and has record %q", n.discards, catalog.held())
	}
	if got := dumpStore(t, n.tenants["acme"].Store); !maps.Equal(got, map[string]string{"home/own": "v"}) {
		t.Errorf("the tenant holds %v, want its own record alone", got)
	}
}

// TestStandaloneBackup_FailedRestoreLeavesNothing: a restore that fails at its
// import or at the catalog record takes back what it wrote, and the tenant
// with it when it created it. What cannot be taken back is reported.
func TestStandaloneBackup_FailedRestoreLeavesNothing(t *testing.T) {
	refused := errors.New("refused to undo")
	type faults struct {
		n       *creatingNode
		src     *StandaloneUnitSource
		shard   *targetShard
		catalog *recordCatalog
		cancel  func()
	}
	for name, tc := range map[string]struct {
		before bool
		set    func(f faults)
		// payload, when set, is restored in place of acmeData.
		payload []byte
		want    error
		text    string
		// notEmpty is a refusal of the target, not a fault.
		notEmpty bool
		// tenant is a tenant that stays, record its record and data what it
		// is left with.
		tenant bool
		record string
		data   bool
	}{
		"import": {set: func(f faults) { f.shard.importErr = errCaptureFault }, want: errCaptureFault, text: "import its shard"},
		"import, there before": {
			before: true, set: func(f faults) { f.shard.importErr = errCaptureFault }, want: errCaptureFault, text: "import its shard", tenant: true,
		},
		"cancelled in the import": {set: func(f faults) { f.shard.onImport = f.cancel }, want: context.Canceled, text: "import its shard"},
		"record":                  {set: func(f faults) { f.catalog.writeErr = errCaptureFault }, want: errCaptureFault, text: "create its catalog record"},
		"record, there before": {
			before: true, set: func(f faults) { f.catalog.writeErr = errCaptureFault }, want: errCaptureFault, text: "restore its catalog record", tenant: true,
		},
		"cancelled at the record": {set: func(f faults) { f.catalog.onWrite = f.cancel }, want: context.Canceled, text: "create its catalog record"},
		"record in all the same": {
			set: func(f faults) { f.catalog.writeErr, f.catalog.late = errCaptureFault, true }, want: errCaptureFault, text: "create its catalog record",
		},
		"another create wins the ID": {
			set: func(f faults) { f.catalog.rival = "rival-record" }, want: ErrUnitRecordHeld, text: "is not empty", notEmpty: true, record: "rival-record",
		},
		"record that cannot be read back": {
			set:  func(f faults) { f.catalog.writeErr, f.catalog.late, f.catalog.readErr = errCaptureFault, true, refused },
			want: refused, text: "take its catalog record back", record: "acme-record",
		},
		"record that is not removed": {
			set: func(f faults) {
				f.catalog.writeErr, f.catalog.late, f.catalog.removeErr = errCaptureFault, true, refused
			},
			want: refused, text: "take its catalog record back", record: "acme-record",
		},
		"catalog that cannot remove": {
			set: func(f faults) {
				f.catalog.writeErr, f.catalog.late = errCaptureFault, true
				f.src.Catalog = struct {
					StandaloneUnitCatalog
					StandaloneUnitCatalogCreator
				}{f.catalog, f.catalog}
			},
			want: errCaptureFault, text: "the catalog cannot remove a record", record: "acme-record",
		},
		"catalog that cannot create": {
			set: func(f faults) {
				f.src.Catalog = struct{ StandaloneUnitCatalog }{f.catalog}
				f.n.onAcquire = func(context.Context) error { t.Error("a refused catalog reached the fence"); return nil }
			},
			want: errNoRecordCreator, text: "unit tenant/acme",
		},
		"no record in the backup": {
			payload: encodeUnitParts(nil, []byte(wholeShardPart("snap")), nil, nil), set: func(faults) {}, want: errNoRecord, text: "unit tenant/acme",
		},
		"no catalog": {set: func(f faults) { f.src.Catalog = nil }, text: "part the target unit does not have"},
		"tenant that is not removed": {
			set: func(f faults) {
				f.catalog.writeErr, f.n.discard = errCaptureFault, func(context.Context) error { return refused }
			},
			want: refused, text: "remove the created tenant", tenant: true,
		},
		"shard not taken back": {
			before: true, set: func(f faults) { f.catalog.writeErr, f.shard.revertErr = errCaptureFault, refused },
			want: refused, text: "take its restored data back: its shard's import", tenant: true, data: true,
		},
		"shard that cannot take back": {
			before: true,
			set: func(f faults) {
				f.catalog.writeErr = errCaptureFault
				f.src.Shard = struct {
					StandaloneShardUnit
					StandaloneShardEmpty
				}{f.shard, f.shard}
			},
			want: errCaptureFault, text: "its shard cannot take an import back", tenant: true, data: true,
		},
		"fence not held again": {
			before: true,
			set: func(f faults) {
				f.catalog.writeErr = errCaptureFault
				f.catalog.onWrite = func() { f.n.onAcquire = func(context.Context) error { return refused } }
			},
			want: refused, text: "acquire the write fence", tenant: true, data: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f := faults{n: &creatingNode{tenants: map[string]*StandaloneUnitSource{}}, shard: &targetShard{}, catalog: &recordCatalog{}, cancel: cancel}
			f.src = &StandaloneUnitSource{Store: memory.NewStorage(), Shard: f.shard, Catalog: f.catalog}
			tc.set(f)
			f.n.make = func() StandaloneUnitSource { return *f.src }
			if tc.before {
				f.n.tenants["acme"] = f.src
			}
			payload := acmeData
			if tc.payload != nil {
				payload = tc.payload
			}
			err := f.n.provider(t).RestoreUnit(ctx, acmeUnit, payload)
			if err == nil || !strings.Contains(err.Error(), tc.text) || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("RestoreUnit = %v, want %v with %q", err, tc.want, tc.text)
			}
			if hasError[*RestoreTargetNotEmptyError](err) != tc.notEmpty || hasError[*BackupRestoreError](err) == tc.notEmpty {
				t.Errorf("RestoreUnit error %v is a refusal of the target: want %t", err, tc.notEmpty)
			}
			if left := f.n.tenants["acme"] != nil; left != tc.tenant || (f.n.discards == 0) != tc.before {
				t.Errorf("the tenant is there: %t, after %d removals", left, f.n.discards)
			}
			if got := f.catalog.held(); got != tc.record {
				t.Errorf("the catalog holds %q, want %q", got, tc.record)
			}
			if data := f.shard.snapshot != ""; data != tc.data {
				t.Errorf("the shard is left with %q", f.shard.snapshot)
			}
			// The store is taken back beside a shard that is not.
			if got := dumpStore(t, f.src.Store); len(got) != 0 && name != "fence not held again" {
				t.Errorf("the store is left with %v", got)
			}
			if f.n.fenced.Load() {
				t.Error("the failed restore left the fence held")
			}
		})
	}
}

// TestStandaloneBackup_CreatedTenantTheNodeCannotRemove: a created tenant
// without a Discard stays behind, and the restore says so.
func TestStandaloneBackup_CreatedTenantTheNodeCannotRemove(t *testing.T) {
	src := tenantSource("acme", memory.NewStorage())
	src.Created, src.Catalog = true, &recordCatalog{}
	p := NewLocalUnitProvider(BackupFenceFunc(func(context.Context) (func(), error) { return nil, errCaptureFault }), fixedSources(src), "")
	err := p.RestoreUnit(context.Background(), acmeUnit, encodeUnitParts(nil, nil, []byte("acme-record"), nil))
	if !errors.Is(err, errCaptureFault) || !strings.Contains(err.Error(), "the created tenant stays behind") {
		t.Fatalf("RestoreUnit = %v, want the fence's error and the tenant left behind", err)
	}
}

// TestStandaloneBackup_FailedRecordKeepsALaterWrite: a write that lands
// between the import and a catalog record that fails is not taken back.
func TestStandaloneBackup_FailedRecordKeepsALaterWrite(t *testing.T) {
	store := memory.NewStorage()
	catalog := &recordCatalog{writeErr: errCaptureFault, onWrite: func() {
		if err := store.Set([]byte("home/a"), []byte("acknowledged")); err != nil {
			t.Error(err)
		}
	}}
	n := &creatingNode{tenants: map[string]*StandaloneUnitSource{"acme": {Store: store, Shard: &targetShard{}, Catalog: catalog}}}
	if err := n.provider(t).RestoreUnit(context.Background(), acmeUnit, acmeData); !errors.Is(err, errCaptureFault) {
		t.Fatalf("RestoreUnit = %v, want the catalog's error", err)
	}
	if got := dumpStore(t, store)["home/a"]; got != "acknowledged" {
		t.Errorf("home/a = %q after the failed restore, want the later write", got)
	}
}

// TestStandaloneBackup_CreatedTenantOnABlindShard: the shard of a tenant the
// restore created takes the import when it cannot tell whether it is empty,
// and is refused when it can tell and is not.
func TestStandaloneBackup_CreatedTenantOnABlindShard(t *testing.T) {
	shard, catalog := &targetShard{snapshot: "bootstrap"}, &recordCatalog{}
	n := &creatingNode{tenants: map[string]*StandaloneUnitSource{}, make: func() StandaloneUnitSource {
		return StandaloneUnitSource{Store: memory.NewStorage(), Shard: shard, Catalog: catalog}
	}}
	p := n.provider(t)
	if err := p.RestoreUnit(context.Background(), acmeUnit, acmeData); !hasError[*RestoreTargetNotEmptyError](err) || shard.imports != 0 {
		t.Fatalf("RestoreUnit onto a shard with records = %v after %d imports, want the tenant not empty", err, shard.imports)
	}
	n.make = func() StandaloneUnitSource {
		return StandaloneUnitSource{Store: memory.NewStorage(), Shard: struct{ StandaloneShardUnit }{shard}, Catalog: catalog}
	}
	if err := p.RestoreUnit(context.Background(), acmeUnit, acmeData); err != nil {
		t.Fatalf("RestoreUnit onto a new shard that cannot tell: %v", err)
	}
	if shard.snapshot != "snap" || catalog.held() != "acme-record" {
		t.Errorf("the shard holds %q and the catalog %q, want the restored ones", shard.snapshot, catalog.held())
	}
}

// TestStandaloneBackup_SnapshotThatStartsAsTheFrame: a shard's snapshot is
// restored as it was whatever its bytes are.
func TestStandaloneBackup_SnapshotThatStartsAsTheFrame(t *testing.T) {
	ctx := context.Background()
	snapshot := shardWholeMarker + "\x05ab"
	sink := newMapSink()
	src := newStandaloneNode(t, "acme")
	info, err := newStandaloneService(t, onShards(src, map[string]*targetShard{"acme": {snapshot: snapshot}}), WithBackupSink(sink)).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	restored := map[string]*targetShard{}
	if _, err := newStandaloneService(t, onShards(newStandaloneNode(t), restored), WithBackupSink(sink)).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if got := restored["acme"].snapshot; got != snapshot {
		t.Errorf("the restored shard holds %q, want %q", got, snapshot)
	}
}

// TestStandaloneBackup_TenantUnitKeepsItsStoreAndRecord: the sources are asked
// to create a tenant with the place of its databases and the record its backup
// names, and a manifest that gives another unit such a place is refused.
func TestStandaloneBackup_TenantUnitKeepsItsStoreAndRecord(t *testing.T) {
	ctx := context.Background()
	system := StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitSystem}, Store: memory.NewStorage()}
	acme := tenantSource("acme", storeWith(t, "home/a"))
	acme.Unit.SharedStore, acme.Catalog = true, &recordCatalog{record: "acme-record"}
	sink := newMapSink()
	info, err := newStandaloneService(t, NewLocalUnitProvider(openFence(), fixedSources(acme, system), ""), WithBackupSink(sink)).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	catalog := &recordCatalog{}
	acme.Store, acme.Catalog = memory.NewStorage(), catalog
	var asked []BackupUnit
	p := NewLocalUnitProvider(openFence(), func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
		asked = append(asked, create...)
		return []StandaloneUnitSource{system, acme}, nil
	}, "")
	svc := newStandaloneService(t, p, WithBackupSink(sink))
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: RestorePartTenants}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if len(asked) != 1 || !asked[0].SharedStore || string(asked[0].Record) != "acme-record" {
		t.Errorf("the sources were asked for %+v, want acme on the shared store with its record", asked)
	}
	if catalog.held() != "acme-record" || len(dumpStore(t, acme.Store)) != 1 {
		t.Errorf("the restored tenant has record %q", catalog.held())
	}

	sink.editManifest(t, info.ID, func(m *backupManifest) {
		for i := range m.Units {
			m.Units[i].SharedStore = m.Units[i].Kind == BackupUnitSystem
		}
	})
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); !hasError[*BackupManifestInvalidError](err) {
		t.Errorf("RestoreBackup of a system unit on the shared store = %v, want the manifest invalid", err)
	}
}

// TestStandaloneBackup_CaptureWaitsForRestore: a capture that starts while a
// restore is between the store's records and the shard's import lists nothing
// before the restore is done, and then captures both parts.
func TestStandaloneBackup_CaptureWaitsForRestore(t *testing.T) {
	captured := captureDuringRestore(t, func(src StandaloneUnitSource, during func()) {
		src.Shard.(*targetShard).onImport = during
	})
	if records, part := unitRecords(t, captured), string(captured); records["home/a"] != "v" || !strings.Contains(part, wholeShardPart("snap")) {
		t.Errorf("the capture holds %v and %q, want both restored parts", records, part)
	}
}

// TestStandaloneBackup_CaptureListsNoTenantBeforeItsRecord: a capture that
// starts when the created tenant has its data and not yet its catalog record
// waits for the record.
func TestStandaloneBackup_CaptureListsNoTenantBeforeItsRecord(t *testing.T) {
	captured := captureDuringRestore(t, func(src StandaloneUnitSource, during func()) {
		src.Catalog.(*recordCatalog).onWrite = during
	})
	if _, _, record, _, err := decodeUnitParts(captured); err != nil || string(record) != "acme-record" {
		t.Errorf("the captured record = %q, %v; want acme-record", record, err)
	}
}

// captureDuringRestore restores tenant acme onto a node that lacks it, starts
// a capture of it in the restore's step that hook sets, and returns what the
// capture took. The capture must not list the node's units in that step.
func captureDuringRestore(t *testing.T, hook func(src StandaloneUnitSource, during func())) []byte {
	t.Helper()
	ctx := context.Background()
	type result struct {
		out *StandaloneCapture
		err error
	}
	done, listed := make(chan result, 1), make(chan struct{}, 8)
	n := &creatingNode{tenants: map[string]*StandaloneUnitSource{}}
	p := n.provider(t)
	var capturing atomic.Bool
	sources := p.sources
	p.sources = func(ctx context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
		if capturing.Load() {
			listed <- struct{}{}
		}
		return sources(ctx, create)
	}
	n.make = func() StandaloneUnitSource {
		src := StandaloneUnitSource{Store: memory.NewStorage(), Shard: &targetShard{}, Catalog: &recordCatalog{}}
		hook(src, func() {
			capturing.Store(true)
			go func() {
				out, err := p.Capture(ctx, []BackupUnit{acmeUnit})
				done <- result{out, err}
			}()
			select {
			case <-listed:
				t.Error("the capture listed the node's units while the restore wrote one")
			case <-time.After(100 * time.Millisecond):
			}
		})
		return src
	}
	if err := p.RestoreUnit(ctx, acmeUnit, acmeData); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	res := <-done
	if res.err != nil || len(res.out.Units) != 1 {
		t.Fatalf("Capture = %+v, %v; want acme's unit", res.out, res.err)
	}
	return res.out.Units[0].Data
}

// TestStandaloneBackup_TenantCatalogRecordReadUnderTheFence: a change of the
// record that lands before the fence holds writes is in the capture.
func TestStandaloneBackup_TenantCatalogRecordReadUnderTheFence(t *testing.T) {
	catalog := &recordCatalog{record: "settings-before"}
	n := &creatingNode{tenants: map[string]*StandaloneUnitSource{"acme": {Store: storeWith(t, "k"), Catalog: catalog}}}
	n.onAcquire = func(context.Context) error {
		catalog.mu.Lock()
		defer catalog.mu.Unlock()
		catalog.record = "settings-at-cut"
		return nil
	}
	reads := 0
	catalog.onRead = func() {
		if reads++; !n.fenced.Load() {
			t.Error("the record was read outside the write fence")
		}
	}
	out, err := n.provider(t).Capture(context.Background(), []BackupUnit{acmeUnit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if _, _, record, _, err := decodeUnitParts(out.Units[0].Data); err != nil || string(record) != "settings-at-cut" || reads != 1 {
		t.Errorf("the captured record = %q, %v after %d reads; want the one at the cut, read once", record, err, reads)
	}

	catalog.readErr = errCaptureFault
	if _, err := n.provider(t).Capture(context.Background(), nil); !errors.Is(err, errCaptureFault) || !strings.Contains(err.Error(), "unit tenant/acme: read its catalog record") || n.fenced.Load() {
		t.Errorf("Capture with a catalog that fails = %v, want its error and the fence released", err)
	}
	system := StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitSystem}, Store: memory.NewStorage(), Catalog: catalog}
	if _, err := NewLocalUnitProvider(openFence(), fixedSources(system), "").Capture(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "only a tenant has a catalog record") {
		t.Errorf("Capture of a system unit with a catalog = %v, want it refused", err)
	}
}
