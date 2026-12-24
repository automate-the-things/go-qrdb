// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package store

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// sealableFS is a file system whose barrier has a quiesce gate and reports
// sealed once the test's seal has drained the gate.
type sealableFS struct {
	vfs.FS
	gate   *quiesce.Gate
	sealed atomic.Bool
}

func (fs *sealableFS) Quiesce() *quiesce.Gate { return fs.gate }

func (fs *sealableFS) BarrierSealed() bool { return fs.sealed.Load() }

// TestMVCCUpdate_SealBetweenCommitAndPublish proves that a seal which begins
// after an Update's batch commits, before the Update publishes it, waits for
// the publication: the Update returns nil with its read view, its committed
// revision and its watch event all published, and the seal's drain ends only
// after that. A store that released its seal lease at the commit would let
// the seal finish first and leave the batch committed but unpublished.
func TestMVCCUpdate_SealBetweenCommitAndPublish(t *testing.T) {
	var gate quiesce.Gate
	fs := &sealableFS{FS: vfs.NewMem(), gate: &gate}
	hub := watch.NewHub()
	defer hub.Close()
	s := NewMVCCStateMachine(&pebble.Options{FS: fs})
	s.SetWatchHub(hub)
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	cmd, err := protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 0)
	if err != nil {
		t.Fatal(err)
	}

	drained := make(chan error, 1)
	var hookRan atomic.Bool
	t.Cleanup(func() { updateCommittedHook = nil })
	updateCommittedHook = func() {
		hookRan.Store(true)
		// The seal begins: its gate closes after the commit.
		gate.Close()
		// While the Update's lease is held, the drain cannot end.
		if err := gate.Drain(time.Millisecond); err == nil {
			// The lease ended with the commit: the seal completes now,
			// before the publication.
			fs.sealed.Store(true)
			drained <- nil
			return
		}
		go func() {
			err := gate.Drain(time.Minute)
			if err == nil {
				fs.sealed.Store(true)
			}
			drained <- err
		}()
	}

	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update across a seal = %v; want the publication to complete", err)
	}
	if !hookRan.Load() {
		t.Fatal("the committed hook did not run")
	}
	rev := s.engine.Store().CurrentRevision()
	if got := s.engine.Store().CommittedRevision(); got != rev {
		t.Fatalf("CommittedRevision = %d; want %d", got, rev)
	}
	if v := s.view.Load(); v == nil || v.rev != rev {
		t.Fatalf("published view = %+v; want rev %d", v, rev)
	}
	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 || string(resp.Events[0].Kv.Key) != "k" {
			t.Fatalf("watch response = %+v; want one event on k", resp)
		}
	case <-time.After(time.Minute):
		t.Fatal("no watch event for the committed put")
	}
	if err := <-drained; err != nil {
		t.Fatalf("Drain after the publication = %v", err)
	}
	if !fs.sealed.Load() {
		t.Fatal("the seal did not complete after the publication")
	}

	fs.sealed.Store(false)
	gate.Reopen()
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestMVCCOpen_PublishFailureUnregistersTheSealLease proves that an Open
// refused at its first publication, because the barrier sealed after the
// last-applied read, unregisters the store's quiesce lease: a leaked lease
// would still admit once the barrier unseals.
func TestMVCCOpen_PublishFailureUnregistersTheSealLease(t *testing.T) {
	var gate quiesce.Gate
	fs := &sealableFS{FS: vfs.NewMem(), gate: &gate}
	s := NewMVCCStateMachine(&pebble.Options{FS: fs})
	t.Cleanup(func() { openPublishHook = nil })
	openPublishHook = func() { fs.sealed.Store(true) }
	var openErr *OpenError
	if _, err := s.Open(context.Background(), "sm", nil); !errors.As(err, &openErr) {
		t.Fatalf("Open with the barrier sealed before publication = %v; want an *OpenError", err)
	}
	fs.sealed.Store(false)
	adm, err := s.seals.Admit()
	if err == nil {
		adm.Done()
		t.Fatal("the failed Open left its seal lease registered: Admit admitted")
	}
	var sealed *pebbleStorage.SealedError
	if !errors.As(err, &sealed) {
		t.Fatalf("Admit after the failed Open = %v; want a *SealedError", err)
	}
	openPublishHook = nil
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
