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

package replica

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// Source is the change stream a Shipper reads: the source database's keys
// under one prefix, in ascending revision order, from a start revision.
type Source interface {
	// WatchFrom opens the stream at startRev (always >= 1): every change at
	// or after startRev is delivered, history first, then live.
	WatchFrom(ctx context.Context, startRev int64) (watch.Watcher, error)

	// CurrentRevision is the source store's latest committed revision.
	CurrentRevision() int64
}

// RevisionRefresher is a Source whose CurrentRevision is a cached sample of a
// remote store's revision. The shipper's poll calls RefreshRevision every
// PollInterval, so the sample keeps moving when the stream stalls: lag is
// then measured against the source, not against what the stream delivered.
// A failed sample is reported in Status.LastError, and a sample older than
// MaxLag makes Status.WithinBound false.
type RevisionRefresher interface {
	RefreshRevision(ctx context.Context) error
}

// defaultSampleTimeout bounds one RefreshRevision call when MaxLag is unset.
const defaultSampleTimeout = 5 * time.Second

// HubSource is a Source over a store's watch hub and the history replayer
// attached to it (watch.Hub.SetHistory), confined to Prefix.
type HubSource struct {
	Hub     *watch.Hub
	History watch.HistoryReplayer
	Prefix  string
}

// WatchFrom opens a prefix watch replaying from startRev, with the
// post-replay Progress watermark the shipper persists as its position.
func (s HubSource) WatchFrom(ctx context.Context, startRev int64) (watch.Watcher, error) {
	return s.Hub.WatchPrefix(ctx, s.Prefix, watch.WithStartRevision(startRev), watch.WithProgressNotify())
}

// CurrentRevision reports the replayer's latest committed revision.
func (s HubSource) CurrentRevision() int64 {
	return s.History.CurrentRevision()
}

// DefaultPositionKey is where a Shipper keeps its resume position in the
// replica store when Config.PositionKey is empty. It sorts before every
// printable key and is under StateKeyPrefix, which is never shipped to.
const DefaultPositionKey = StateKeyPrefix + "position"

// Config configures a Shipper.
type Config struct {
	// Source is the change stream to ship. Required.
	Source Source

	// Store is the replica's store, written by the shipper only; clients
	// use it through Shipper.Replica, the view Promote makes writable.
	// Required.
	Store kvstore.KVStore

	// SourcePrefix is stripped from each source key, and TargetPrefix put in
	// its place, to form the replica key.
	SourcePrefix string
	TargetPrefix string

	// PositionKey is the replica-store key holding the resume position.
	// Empty means DefaultPositionKey. It must not fall under TargetPrefix.
	PositionKey string

	// Epoch is the source's fencing epoch, carried by every change this
	// shipper applies. A promote must name a newer one.
	Epoch int64

	// EpochKey is the replica-store key holding the replica's fencing epoch,
	// written by Promote. Empty means DefaultEpochKey. It must not fall under
	// TargetPrefix.
	EpochKey string

	// MaxLag is the configured lag bound: Status reports WithinBound while
	// the oldest unapplied change is younger than it and, for a
	// RevisionRefresher source, the last successful source revision sample
	// is too. Zero means no bound.
	MaxLag time.Duration

	// PollInterval is how often Run samples the source revision for lag
	// while the stream is quiet. Zero means 100ms.
	PollInterval time.Duration

	// RetryInterval is the wait before Run reopens a stream that ended with a
	// retryable error. Zero means 500ms.
	RetryInterval time.Duration

	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

// Status is a Shipper's reported lag.
type Status struct {
	// SourceRevision is the latest source revision the shipper has seen.
	SourceRevision int64
	// AppliedRevision is the highest source revision applied to the replica.
	AppliedRevision int64
	// ResumeRevision is the persisted position: every change at or below it
	// is durably applied, and a restart resumes after it.
	ResumeRevision int64
	// RevisionLag is SourceRevision - AppliedRevision (never negative).
	RevisionLag int64
	// OldestUnappliedAge is how long the oldest change the shipper knows of
	// and has not applied has been waiting, measured from when the shipper
	// first saw its revision. Zero when caught up.
	OldestUnappliedAge time.Duration
	// MaxLag echoes Config.MaxLag.
	MaxLag time.Duration
	// WithinBound is false only when MaxLag is set and exceeded: by
	// OldestUnappliedAge, or, for a RevisionRefresher source, by the time
	// since the source revision was last sampled.
	WithinBound bool
	// Streaming is true while a source stream is open.
	Streaming bool
	// LastError is the last source revision sample's error while sampling
	// fails, else the last stream or apply error; empty if none.
	LastError string
	// Epoch is the replica's fencing epoch: 0 until it is promoted, then the
	// promotion's epoch.
	Epoch int64
	// Promoted is true once the replica has been promoted: it is read-write
	// and no longer shipped to.
	Promoted bool
	// RefusedKeys counts shipped changes skipped because their replica key
	// is one of the replica's own state keys (PositionKey, EpochKey or a key
	// under StateKeyPrefix). The rest of their batch is applied.
	RefusedKeys int64
	// LastRefusedKey is the last such key, empty if none.
	LastRefusedKey string
}

// ErrResyncRequired wraps a source compaction past the replica's position:
// the changes between them are gone from the stream, so shipping cannot
// continue without seeding the replica afresh.
var ErrResyncRequired = errors.New("qrdb/replica: source compacted past the replica position; resync required")

// observation is a source revision and when the shipper first saw it.
type observation struct {
	rev  int64
	seen time.Time
}

// Shipper ships a source change stream into a replica store.
type Shipper struct {
	cfg Config

	// fence is the replica's fencing epoch. Its lock is held for reading
	// while a batch is applied and for writing by Promote, so a promote lands
	// between batches, never inside one. Lock order: fence.mu, then mu.
	fence    *Fence
	promoted chan struct{} // closed when the replica is promoted
	once     sync.Once

	mu        sync.Mutex
	applied   int64
	resume    int64
	source    int64
	pending   []observation // ascending rev, each > applied
	streaming bool
	lastErr   error
	refused   int64  // shipped keys skipped as replica state keys
	lastRef   string // the last of them

	// The source revision samples of a RevisionRefresher source.
	sampling  bool      // the poll samples the source
	sampledAt time.Time // the last successful sample, or when sampling began
	sampleErr error     // the last sample's error, nil once one succeeds
}

// NewShipper validates cfg and loads the persisted position from the store.
func NewShipper(ctx context.Context, cfg Config) (*Shipper, error) {
	if cfg.Source == nil || cfg.Store == nil {
		return nil, errors.New("qrdb/replica: Source and Store are required")
	}
	if cfg.PositionKey == "" {
		cfg.PositionKey = DefaultPositionKey
	}
	if cfg.EpochKey == "" {
		cfg.EpochKey = DefaultEpochKey
	}
	if cfg.EpochKey == cfg.PositionKey {
		return nil, fmt.Errorf("qrdb/replica: epoch key and position key are both %q", cfg.EpochKey)
	}
	for _, k := range []string{cfg.PositionKey, cfg.EpochKey} {
		// An empty TargetPrefix covers every key; state keys are then kept
		// apart at apply time (isStateKey), so the check is for a real prefix.
		if cfg.TargetPrefix != "" && strings.HasPrefix(k, cfg.TargetPrefix) {
			return nil, fmt.Errorf("qrdb/replica: state key %q falls under target prefix %q", k, cfg.TargetPrefix)
		}
	}
	if cfg.TargetPrefix != "" && strings.HasPrefix(cfg.TargetPrefix, StateKeyPrefix) {
		return nil, fmt.Errorf("qrdb/replica: target prefix %q falls under the reserved state prefix %q", cfg.TargetPrefix, StateKeyPrefix)
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 100 * time.Millisecond
	}
	if cfg.RetryInterval <= 0 {
		cfg.RetryInterval = 500 * time.Millisecond
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	fence, err := OpenFence(ctx, cfg.Store, cfg.EpochKey)
	if err != nil {
		return nil, err
	}
	s := &Shipper{cfg: cfg, fence: fence, promoted: make(chan struct{})}
	if fence.Epoch() > 0 {
		s.once.Do(func() { close(s.promoted) })
	}
	raw, err := cfg.Store.Get(ctx, cfg.PositionKey)
	if err != nil {
		return nil, fmt.Errorf("qrdb/replica: read position: %w", err)
	}
	if raw != nil {
		pos, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil || pos < 0 {
			return nil, fmt.Errorf("qrdb/replica: corrupt position %q", raw)
		}
		s.applied, s.resume, s.source = pos, pos, pos
	}
	return s, nil
}

// Status reports the shipper's lag, sampling the source revision first.
func (s *Shipper) Status() Status {
	s.observe(s.cfg.Source.CurrentRevision())
	epoch := s.fence.Epoch()
	s.mu.Lock()
	defer s.mu.Unlock()
	st := Status{
		Epoch:           epoch,
		Promoted:        epoch > 0,
		SourceRevision:  s.source,
		AppliedRevision: s.applied,
		ResumeRevision:  s.resume,
		MaxLag:          s.cfg.MaxLag,
		Streaming:       s.streaming,
		WithinBound:     true,
		RefusedKeys:     s.refused,
		LastRefusedKey:  s.lastRef,
	}
	if s.source > s.applied {
		st.RevisionLag = s.source - s.applied
	}
	if len(s.pending) > 0 {
		st.OldestUnappliedAge = s.cfg.Now().Sub(s.pending[0].seen)
	}
	if s.cfg.MaxLag > 0 && st.OldestUnappliedAge > s.cfg.MaxLag {
		st.WithinBound = false
	}
	// A source revision not sampled within MaxLag is no measure of the lag:
	// the source may have moved on unseen.
	if s.sampling && s.cfg.MaxLag > 0 && s.cfg.Now().Sub(s.sampledAt) > s.cfg.MaxLag {
		st.WithinBound = false
	}
	switch {
	case s.sampleErr != nil:
		st.LastError = s.sampleErr.Error()
	case s.lastErr != nil:
		st.LastError = s.lastErr.Error()
	}
	return st
}

// observe records that the source has reached rev.
func (s *Shipper) observe(rev int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rev <= s.source {
		return
	}
	s.source = rev
	if rev > s.applied {
		s.pending = append(s.pending, observation{rev: rev, seen: s.cfg.Now()})
	}
}

// markApplied records rev as applied and drops the observations it covers.
func (s *Shipper) markApplied(rev int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rev > s.applied {
		s.applied = rev
	}
	if rev > s.source {
		s.source = rev
	}
	i := 0
	for i < len(s.pending) && s.pending[i].rev <= s.applied {
		i++
	}
	s.pending = s.pending[i:]
}

func (s *Shipper) setStreaming(on bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.streaming = on
	if err != nil {
		s.lastErr = err
	}
}

// Run ships until ctx ends, the source compacts past the replica position
// (ErrResyncRequired) or the replica is promoted (a FenceError: the
// shipper's epoch is fenced off). A stream that ends for any other reason is
// reopened from the persisted position after RetryInterval. Run on a replica
// already promoted returns the FenceError at once and applies nothing.
func (s *Shipper) Run(ctx context.Context) error {
	stop := make(chan struct{})
	defer close(stop)
	go s.poll(ctx, stop)
	for {
		if err := s.shipAllowed(); err != nil {
			s.setStreaming(false, err)
			return err
		}
		err := s.stream(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrFenced) {
			continue // the check above returns it
		}
		var ce *watch.CompactedError
		if errors.As(err, &ce) {
			err = fmt.Errorf("%w (position %d, floor %d)", ErrResyncRequired, s.Status().ResumeRevision, ce.CompactRevision)
			s.setStreaming(false, err)
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.promoted:
		case <-time.After(s.cfg.RetryInterval):
		}
	}
}

// shipAllowed returns a FenceError once the replica is promoted: from then on
// nothing is shipped to it, whatever the shipper's epoch.
func (s *Shipper) shipAllowed() error {
	s.fence.mu.RLock()
	defer s.fence.mu.RUnlock()
	return s.shipAllowedLocked()
}

func (s *Shipper) shipAllowedLocked() error {
	if s.fence.epoch.Load() > 0 {
		return &FenceError{Op: "ship", Epoch: s.cfg.Epoch, Current: s.fence.epoch.Load()}
	}
	return nil
}

// Promotion is the outcome of a Promote.
type Promotion struct {
	// Epoch is the replica's new fencing epoch.
	Epoch int64
	// AppliedRevision is the source revision the replica holds: every
	// batch received through it was applied whole, nothing after it was.
	AppliedRevision int64
}

// Promote turns the replica into a writable database under a new fencing
// epoch. It waits for the batch being applied, if any, to finish, persists
// the applied position, stores epoch durably in the replica store and stops
// shipping: Run returns a FenceError, and a shipper later opened on this
// store applies nothing. Replica() then accepts writes.
//
// epoch must be above both the source's epoch (Config.Epoch) and the
// replica's current one, so a second promote with the same or a lower epoch
// is refused with a FenceError. Promote does not fence the old source: the
// caller raises the Fence its writers share to epoch, or disables source
// writes that bypass a Fence, before letting clients write the replica.
func (s *Shipper) Promote(ctx context.Context, epoch int64) (Promotion, error) {
	s.fence.mu.Lock()
	defer s.fence.mu.Unlock()
	if epoch <= s.cfg.Epoch || epoch <= s.fence.epoch.Load() {
		cur := s.cfg.Epoch
		if s.fence.epoch.Load() > cur {
			cur = s.fence.epoch.Load()
		}
		return Promotion{}, &FenceError{Op: "promote", Epoch: epoch, Current: cur}
	}
	s.mu.Lock()
	applied := s.applied
	s.mu.Unlock()
	if err := s.persist(ctx, applied); err != nil {
		return Promotion{}, err
	}
	if err := s.fence.raiseLocked(ctx, "promote", epoch, s.cfg.Epoch); err != nil {
		return Promotion{}, err
	}
	s.once.Do(func() { close(s.promoted) })
	return Promotion{Epoch: epoch, AppliedRevision: applied}, nil
}

// Replica is the replica store as clients see it: read-only until Promote,
// read-write after (including after a restart on a promoted store).
func (s *Shipper) Replica() *Replica {
	return &Replica{KVStore: s.cfg.Store, fence: s.fence}
}

// poll samples the source revision so lag is seen while the stream is quiet
// or stalled.
func (s *Shipper) poll(ctx context.Context, stop <-chan struct{}) {
	refresher, _ := s.cfg.Source.(RevisionRefresher)
	if refresher != nil {
		s.mu.Lock()
		if !s.sampling {
			s.sampling, s.sampledAt = true, s.cfg.Now()
		}
		s.mu.Unlock()
	}
	t := time.NewTicker(s.cfg.PollInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case <-t.C:
			if refresher != nil {
				s.sample(ctx, refresher)
			}
			s.observe(s.cfg.Source.CurrentRevision())
		}
	}
}

// sample refreshes a remote source's revision and records the outcome.
func (s *Shipper) sample(ctx context.Context, r RevisionRefresher) {
	timeout := s.cfg.MaxLag
	if timeout <= 0 {
		timeout = defaultSampleTimeout
	}
	sctx, cancel := context.WithTimeout(ctx, timeout)
	err := r.RefreshRevision(sctx)
	cancel()
	if ctx.Err() != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.sampleErr = fmt.Errorf("qrdb/replica: sample source revision: %w", err)
		return
	}
	s.sampleErr = nil
	s.sampledAt = s.cfg.Now()
}

// stream opens one source stream after the persisted position and applies
// it until it ends.
//
// Position and duplicates: the hub delivers a live revision one event per
// response, so a response at revision R does not show R whole. The shipper
// therefore applies each event as it arrives (the replica sees it at once)
// but persists R-1 -- the last revision known complete -- when R starts, and
// a Progress watermark as is. A restart resumes at the first revision that
// may be incomplete and re-applies it: an applied event writes the key's
// state at that revision, so applying it again in the same order leaves the
// replica exactly as before. Nothing is lost and nothing is applied twice in
// effect.
//
// Promote: each batch -- one response, with the Fragment responses before it
// joined to it -- is applied under the fence's read lock, and Promote takes
// it for writing, so a promote lands between batches. A replayed revision is
// one batch, so it is applied whole or not at all. A live revision of
// several keys comes one event per response, as said above, so a promote can
// fall inside it; the hub gives no marker that shows a live revision whole.
func (s *Shipper) stream(ctx context.Context) error {
	s.mu.Lock()
	start := s.resume + 1
	s.mu.Unlock()

	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-s.promoted:
			cancel()
		case <-wctx.Done():
		}
	}()
	w, err := s.cfg.Source.WatchFrom(wctx, start)
	if err != nil {
		s.setStreaming(false, err)
		return err
	}
	defer func() { _ = w.Close() }()
	s.setStreaming(true, nil)

	var batch []*watch.Event
	for resp := range w.Events() {
		if resp.Canceled || resp.CompactRevision > 0 {
			break
		}
		if resp.Created {
			s.observe(resp.Revision)
			continue
		}
		if resp.Progress {
			if err := s.applyProgress(ctx, resp.Revision); err != nil {
				s.setStreaming(false, err)
				return err
			}
			continue
		}
		batch = append(batch, resp.Events...)
		if resp.Fragment {
			s.observe(resp.Revision)
			continue
		}
		err := s.applyBatch(ctx, resp.Revision, batch)
		batch = nil
		if err != nil {
			s.setStreaming(false, err)
			return err
		}
	}
	err = w.Err()
	if err == nil && ctx.Err() == nil {
		err = errors.New("qrdb/replica: source stream ended")
	}
	s.setStreaming(false, err)
	return err
}

// applyProgress persists a Progress watermark: every revision through rev
// has been delivered and applied.
func (s *Shipper) applyProgress(ctx context.Context, rev int64) error {
	s.fence.mu.RLock()
	defer s.fence.mu.RUnlock()
	if err := s.shipAllowedLocked(); err != nil {
		return err
	}
	if err := s.persist(ctx, rev); err != nil {
		return err
	}
	s.markApplied(rev)
	return nil
}

// applyBatch applies one batch's events, at revision rev, and advances the
// position, all under the fence's read lock: a promote waits for it, and a
// batch arriving after a promote is refused before it writes anything.
func (s *Shipper) applyBatch(ctx context.Context, rev int64, events []*watch.Event) error {
	s.observe(rev)
	s.fence.mu.RLock()
	defer s.fence.mu.RUnlock()
	if err := s.shipAllowedLocked(); err != nil {
		return err
	}
	if rev-1 > s.resumeRevision() {
		if err := s.persist(ctx, rev-1); err != nil {
			return err
		}
	}
	for _, ev := range events {
		if ev == nil || ev.Kv == nil {
			continue
		}
		key, ok := s.targetKey(ev.Kv.Key)
		if !ok {
			continue
		}
		if s.isStateKey(key) {
			s.refuse(key)
			continue
		}
		var err error
		switch ev.Type {
		case watch.EventPut:
			err = s.cfg.Store.Put(ctx, key, ev.Kv.Value)
		case watch.EventDelete:
			err = s.cfg.Store.Delete(ctx, key)
		}
		if err != nil {
			return fmt.Errorf("qrdb/replica: apply revision %d key %q: %w", rev, key, err)
		}
	}
	s.markApplied(rev)
	return nil
}

// targetKey maps a source key to its replica key; ok is false for a key
// outside SourcePrefix.
func (s *Shipper) targetKey(src []byte) (string, bool) {
	k := string(src)
	if !strings.HasPrefix(k, s.cfg.SourcePrefix) {
		return "", false
	}
	return s.cfg.TargetPrefix + strings.TrimPrefix(k, s.cfg.SourcePrefix), true
}

// isStateKey reports whether key, a replica key, is in the replica's own
// state keyspace: its PositionKey, its EpochKey or any key under
// StateKeyPrefix. The shipper never writes or deletes such a key, whatever
// SourcePrefix and TargetPrefix are: a source's state (on failback, the
// promoted side's epoch) must never become the replica's.
func (s *Shipper) isStateKey(key string) bool {
	return key == s.cfg.PositionKey || key == s.cfg.EpochKey || strings.HasPrefix(key, StateKeyPrefix)
}

// refuse records a shipped change skipped because its key is a state key.
func (s *Shipper) refuse(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refused++
	s.lastRef = key
}

func (s *Shipper) resumeRevision() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resume
}

// persist stores rev as the resume position when it moves forward.
func (s *Shipper) persist(ctx context.Context, rev int64) error {
	if rev <= s.resumeRevision() {
		return nil
	}
	if err := s.cfg.Store.Put(ctx, s.cfg.PositionKey, []byte(strconv.FormatInt(rev, 10))); err != nil {
		return fmt.Errorf("qrdb/replica: persist position %d: %w", rev, err)
	}
	s.mu.Lock()
	if rev > s.resume {
		s.resume = rev
	}
	s.mu.Unlock()
	return nil
}
