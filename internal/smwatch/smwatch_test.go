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

package smwatch

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// command is a log entry of a key-value state machine.
func command(index uint64, op byte, key, value string) sm.Entry {
	cmd := binary.LittleEndian.AppendUint16([]byte{op}, uint16(len(key)))
	cmd = append(cmd, key...)
	return sm.Entry{Index: index, Cmd: append(cmd, value...)}
}

// apply applies one entry to a state machine.
func apply(t *testing.T, k *statemachine.KVStateMachine, e sm.Entry) {
	t.Helper()
	if err := k.Update([]sm.Entry{e}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update: %v", err)
	}
}

// next is the next event w gets.
func next(t *testing.T, w watch.Watcher) *watch.Event {
	t.Helper()
	select {
	case r, ok := <-w.Events():
		if !ok || len(r.Events) != 1 {
			t.Fatalf("got %d events (open %t), want one", len(r.Events), ok)
		}
		return r.Events[0]
	case <-time.After(30 * time.Second):
		t.Fatal("no event arrived")
		return nil
	}
}

// A put and a delete that the state machine applies reach the hub's watchers,
// each with its key. The event keeps its value when the log entry it came from
// is used again.
func TestInto_AppliedChangesReachTheHub(t *testing.T) {
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	w, err := hub.Watch(context.Background(), "a")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	k := statemachine.NewKVStateMachine(statemachine.NewStandardBackend(), Into(hub))

	put := command(1, kv.OpPut, "a", "one")
	apply(t, k, put)
	clear(put.Cmd)
	ev := next(t, w)
	if ev.Type != watch.EventPut || string(ev.Kv.Key) != "a" || string(ev.Kv.Value) != "one" {
		t.Errorf("event %v of %q = %q, want a put of \"a\" = \"one\"", ev.Type, ev.Kv.Key, ev.Kv.Value)
	}

	apply(t, k, command(2, kv.OpDelete, "a", ""))
	ev = next(t, w)
	if ev.Type != watch.EventDelete || string(ev.Kv.Key) != "a" {
		t.Errorf("event %v of %q, want a delete of \"a\"", ev.Type, ev.Kv.Key)
	}
}

// The value of an event is its own: the caller may change the bytes it gave.
func TestNotify_CopiesTheValue(t *testing.T) {
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	w, err := hub.Watch(context.Background(), "a")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	value := []byte("one")
	changes{hub}.Notify("a", value, 7, false)
	copy(value, "two")
	if ev := next(t, w); string(ev.Kv.Value) != "one" {
		t.Errorf("value = %q, want \"one\"", ev.Kv.Value)
	}
}

// Without a hub the state machine applies its entries and tells nobody.
func TestInto_NoHub(t *testing.T) {
	k := statemachine.NewKVStateMachine(statemachine.NewStandardBackend(), Into(nil))
	apply(t, k, command(1, kv.OpPut, "a", "one"))
	apply(t, k, command(2, kv.OpDelete, "a", ""))
}
