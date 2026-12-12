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
// printable key and is outside the shipped key space.
const DefaultPositionKey = "\x00replica/position"

// Config configures a Shipper.
type Config struct {
	// Source is the change stream to ship. Required.
	Source Source

	// Store is the replica's store, written by the shipper only; clients
	// read it through NewReplica(Store). Required.
	Store kvstore.KVStore

	// SourcePrefix is stripped from each source key, and TargetPrefix put in
	// its place, to form the replica key.
	SourcePrefix string
	TargetPrefix string

	// PositionKey is the replica-store key holding the resume position.
	// Empty means DefaultPositionKey. It must not fall under TargetPrefix.
	PositionKey string

	// MaxLag is the configured lag bound: Status reports WithinBound while
	// the oldest unapplied change is younger than it. Zero means no bound.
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
	// WithinBound is false only when MaxLag is set and exceeded.
	WithinBound bool
	// Streaming is true while a source stream is open.
	Streaming bool
	// LastError is the last stream or apply error, empty if none.
	LastError string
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

	mu        sync.Mutex
	applied   int64
	resume    int64
	source    int64
	pending   []observation // ascending rev, each > applied
	streaming bool
	lastErr   error
}

// NewShipper validates cfg and loads the persisted position from the store.
func NewShipper(ctx context.Context, cfg Config) (*Shipper, error) {
	if cfg.Source == nil || cfg.Store == nil {
		return nil, errors.New("qrdb/replica: Source and Store are required")
	}
	if cfg.PositionKey == "" {
		cfg.PositionKey = DefaultPositionKey
	}
	if cfg.TargetPrefix != "" && strings.HasPrefix(cfg.PositionKey, cfg.TargetPrefix) {
		return nil, fmt.Errorf("qrdb/replica: position key %q falls under target prefix %q", cfg.PositionKey, cfg.TargetPrefix)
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
	s := &Shipper{cfg: cfg}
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
	s.mu.Lock()
	defer s.mu.Unlock()
	st := Status{
		SourceRevision:  s.source,
		AppliedRevision: s.applied,
		ResumeRevision:  s.resume,
		MaxLag:          s.cfg.MaxLag,
		Streaming:       s.streaming,
		WithinBound:     true,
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
	if s.lastErr != nil {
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

// Run ships until ctx ends or the source compacts past the replica position
// (ErrResyncRequired). A stream that ends for any other reason is reopened
// from the persisted position after RetryInterval.
func (s *Shipper) Run(ctx context.Context) error {
	stop := make(chan struct{})
	defer close(stop)
	go s.poll(ctx, stop)
	for {
		err := s.stream(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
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
		case <-time.After(s.cfg.RetryInterval):
		}
	}
}

// poll samples the source revision so lag is seen while the stream is quiet
// or stalled.
func (s *Shipper) poll(ctx context.Context, stop <-chan struct{}) {
	t := time.NewTicker(s.cfg.PollInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case <-t.C:
			s.observe(s.cfg.Source.CurrentRevision())
		}
	}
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
func (s *Shipper) stream(ctx context.Context) error {
	s.mu.Lock()
	start := s.resume + 1
	s.mu.Unlock()

	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w, err := s.cfg.Source.WatchFrom(wctx, start)
	if err != nil {
		s.setStreaming(false, err)
		return err
	}
	defer func() { _ = w.Close() }()
	s.setStreaming(true, nil)

	for resp := range w.Events() {
		if resp.Canceled || resp.CompactRevision > 0 {
			break
		}
		if resp.Created {
			s.observe(resp.Revision)
			continue
		}
		if resp.Progress {
			if err := s.persist(ctx, resp.Revision); err != nil {
				s.setStreaming(false, err)
				return err
			}
			s.markApplied(resp.Revision)
			continue
		}
		if err := s.applyResponse(ctx, resp); err != nil {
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

// applyResponse applies one response's events and advances the position.
func (s *Shipper) applyResponse(ctx context.Context, resp watch.WatchResponse) error {
	rev := resp.Revision
	s.observe(rev)
	if rev-1 > s.resumeRevision() {
		if err := s.persist(ctx, rev-1); err != nil {
			return err
		}
	}
	for _, ev := range resp.Events {
		if ev == nil || ev.Kv == nil {
			continue
		}
		key, ok := s.targetKey(ev.Kv.Key)
		if !ok {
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
	if !resp.Fragment {
		s.markApplied(rev)
	}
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
