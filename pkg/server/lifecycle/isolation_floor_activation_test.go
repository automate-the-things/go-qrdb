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

package lifecycle

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// progressGate is an ActivationProgressGate whose changes the test drives:
// step is a member joining (progress), activate the features activating,
// refuse the gate's refusal.
type progressGate struct {
	mu      sync.Mutex
	changed chan struct{}
	active  bool
	refusal error
}

func newProgressGate() *progressGate {
	return &progressGate{changed: make(chan struct{})}
}

func (g *progressGate) Progress() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.changed
}

func (g *progressGate) change(apply func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	apply()
	close(g.changed)
	g.changed = make(chan struct{})
}

func (g *progressGate) step()     { g.change(func() {}) }
func (g *progressGate) activate() { g.change(func() { g.active = true }) }
func (g *progressGate) refuse(err error) {
	g.change(func() { g.refusal = err })
}

func (g *progressGate) WaitActivated(ctx context.Context, features ...feature.Feature) error {
	for {
		g.mu.Lock()
		changed, active, refusal := g.changed, g.active, g.refusal
		g.mu.Unlock()
		if refusal != nil {
			return refusal
		}
		if active {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return &featuregate.NotActivatedError{Missing: features, Cause: ctx.Err()}
		}
	}
}

// waitResult runs WaitIsolationFloorActivation in the background.
func waitResult(ctx context.Context, g ActivationProgressGate, idle, limit time.Duration) <-chan error {
	done := make(chan error, 1)
	go func() { done <- WaitIsolationFloorActivation(ctx, g, idle, limit) }()
	return done
}

// A cluster still assembling -- members joining one by one, each within the
// idle bound, the activation arriving well after it -- is waited for: a
// node that needs the floor does not give up while the cluster progresses
// towards guarded-writes (go-qrdb#2624).
func TestWaitIsolationFloorActivation_WaitsWhileTheClusterProgresses(t *testing.T) {
	const idle = 150 * time.Millisecond
	g := newProgressGate()
	start := time.Now()
	done := waitResult(context.Background(), g, idle, time.Minute)

	// Progress every idle/3 for four idle bounds, then the activation.
	for time.Since(start) < 4*idle {
		time.Sleep(idle / 3)
		g.step()
	}
	select {
	case err := <-done:
		t.Fatalf("the wait ended after %v while the cluster progressed: %v", time.Since(start), err)
	default:
	}
	g.activate()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the wait did not end at the activation")
	}
}

// A cluster that stops progressing -- a founder that never starts -- ends
// the wait after the idle bound, naming the inactive feature and the stall.
func TestWaitIsolationFloorActivation_StallEndsTheWait(t *testing.T) {
	const idle = 100 * time.Millisecond
	g := newProgressGate()
	start := time.Now()
	done := waitResult(context.Background(), g, idle, time.Minute)
	time.Sleep(idle / 2)
	g.step() // one member joins, then nothing

	var err error
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("a stalled wait did not end")
	}
	took := time.Since(start)
	require.GreaterOrEqual(t, took, idle+idle/2, "the stall was counted from the start, not from the last progress")

	var notActivated *featuregate.NotActivatedError
	require.ErrorAs(t, err, &notActivated)
	require.Equal(t, IsolationFloorFeatures(), notActivated.Missing)
	var stalled *IsolationFloorStalledError
	require.ErrorAs(t, err, &stalled)
	require.Equal(t, idle, stalled.Idle)
	require.Contains(t, err.Error(), "features not activated: "+string(featuregate.GuardedWrites))
}

// Progress without end still ends at the limit.
func TestWaitIsolationFloorActivation_LimitBoundsTheWait(t *testing.T) {
	const idle = 200 * time.Millisecond
	g := newProgressGate()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for ctx.Err() == nil {
			time.Sleep(idle / 4)
			g.step()
		}
	}()
	done := waitResult(ctx, g, idle, 3*idle)

	var err error
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the limit did not end the wait")
	}
	var notActivated *featuregate.NotActivatedError
	require.ErrorAs(t, err, &notActivated)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// The caller's context ends the wait; the gate's refusal is returned as is.
func TestWaitIsolationFloorActivation_ContextAndRefusal(t *testing.T) {
	g := newProgressGate()
	ctx, cancel := context.WithCancel(context.Background())
	done := waitResult(ctx, g, time.Minute, time.Minute)
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("the caller's context did not end the wait")
	}

	g = newProgressGate()
	refusal := &featuregate.UnsupportedFeatureError{Feature: featuregate.GuardedWrites}
	done = waitResult(context.Background(), g, time.Minute, time.Minute)
	g.refuse(refusal)
	select {
	case err := <-done:
		require.Same(t, refusal, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the refusal did not end the wait")
	}

	// Already active: no wait at all.
	g = newProgressGate()
	g.activate()
	require.NoError(t, WaitIsolationFloorActivation(context.Background(), g, time.Minute, time.Minute))
}
