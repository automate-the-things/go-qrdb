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

package holds

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/watchrev"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

const (
	// feedBackoff is the wait before a feed opens its ended watch again. Each
	// further attempt that delivers nothing doubles it, up to feedBackoffCap.
	feedBackoff    = 50 * time.Millisecond
	feedBackoffCap = 5 * time.Second
	// feedListTimeout bounds one read of the standing holds, so a read that is
	// never answered cannot stall the feed for good.
	feedListTimeout = 30 * time.Second
)

// Change is what happened to a hold.
type Change uint8

const (
	// ChangePlaced is a hold that was placed.
	ChangePlaced Change = iota + 1
	// ChangeLifted is a hold that was lifted.
	ChangeLifted
)

// String returns "placed" or "lifted".
func (c Change) String() string {
	switch c {
	case ChangePlaced:
		return "placed"
	case ChangeLifted:
		return "lifted"
	default:
		return "unknown"
	}
}

// Event is one placing or lifting of a hold. It carries the hold's ID and not
// its record: a lifted hold has none left to read.
type Event struct {
	Change Change
	ID
}

// PrefixWatcher opens a watch on a key prefix. The node's watch service is
// one: its hub is handed every change this member applies.
type PrefixWatcher interface {
	WatchPrefix(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error)
}

// Feed raises one Event to each of its listeners for every hold placed or
// lifted, when this member applies the change, whichever member it was asked
// of. A placing of a standing hold and a lifting of an absent one write
// nothing, so they raise nothing.
//
// The feed reads the watch hub on its own goroutine and the hub never waits
// for a watcher, so nothing here holds up the apply path. When its watch ends
// (it fell behind), and when a snapshot replaced the store, which not every
// store ends its watches for, the feed opens another from the revision after
// the last one it was handed, and the store's history supplies what lies
// between. Where that history was compacted, the feed
// raises the difference between the holds it last knew and those that stand:
// a hold both placed and lifted inside the gap is then not reported. It does
// the same over a store that keeps no history.
type Feed struct {
	watches PrefixWatcher
	// keys lists the keys of the standing holds under a prefix.
	keys   func(ctx context.Context, prefix string) ([]string, error)
	logger *slog.Logger
	stream watch.WatchOption
	// changed, if set, is told of each hold that changed before any listener is
	// handed the event.
	changed func(ID)
	cancel  context.CancelFunc
	done    chan struct{}
	// recovered holds a value once a snapshot replaced the store, until the
	// feed has opened another watch for it.
	recovered chan struct{}

	// last is the revision up to which every change was raised, and standing
	// the holds that stand by what was raised. Only what starts the feed's
	// goroutine, before it does, and that goroutine touch them and the fields
	// below.
	last     int64
	standing map[ID]struct{}
	// watched is true once a watch has stood, so that last is a revision to go
	// on from, and baseline once the standing holds were read: until then
	// standing has only those the feed raised.
	watched, baseline bool
	// overlaps is true once the feed raised a difference: the watch may then
	// deliver a change the difference held already. Before that every change it
	// delivers is one to raise.
	overlaps bool
	// replays is false when the store keeps no history to open a watch from, as
	// the last read of the standing holds found. Where it keeps one, a watch
	// refused for want of it is asked for again: the history is only detached
	// while a snapshot replaces the store.
	replays bool

	mu        sync.Mutex
	ended     bool
	listeners map[*Listener]struct{}
}

// OpenFeed starts the feed of the holds in store, whose changes watches
// delivers. Every change applied after it returns is raised; the holds that
// already stand are not. The feed runs until ctx ends or Close is called.
// onRecovered is that of View.Follow.
func OpenFeed(ctx context.Context, watches PrefixWatcher, onRecovered func(func()) (stop func()), store *Store, logger *slog.Logger) (*Feed, error) {
	if watches == nil {
		return nil, &FeedError{Op: "open", Err: errors.New("a watch service is required")}
	}
	if store == nil {
		return nil, &FeedError{Op: "open", Err: &StoreRequiredError{}}
	}
	f, err := newFeed(store.kv.List, logger)
	if err != nil {
		return nil, err
	}
	f.watches = watches
	ctx, cancel := context.WithCancel(ctx)
	f.cancel = cancel
	stop := onRecovered(f.signalRecovered)
	w, err := f.start(ctx)
	if err != nil {
		if w != nil {
			_ = w.Close()
		}
		stop()
		cancel()
		return nil, err
	}
	go func() {
		defer stop()
		f.run(ctx, w)
	}()
	return f, nil
}

// signalRecovered tells the feed that a snapshot replaced the store. It does
// not block: one value covers every recovery the feed has not acted on.
func (f *Feed) signalRecovered() {
	select {
	case f.recovered <- struct{}{}:
	default:
	}
}

// start opens the feed's first watch and reads the holds that stand, which
// raise nothing. Each is of use without the other, so start does both and
// returns what failed: with the watch alone, its changes are raised and the
// read is made again; with the read alone, the next watch raises what changed
// since. Where both failed, the feed cannot tell the holds that stood at start
// from those placed after, and the first read raises every one.
func (f *Feed) start(ctx context.Context) (watch.Watcher, error) {
	w, watchErr := f.openLive(ctx)
	return w, errors.Join(watchErr, f.readBaseline(ctx))
}

// readBaseline records the holds that stand. The watch goes on delivering
// those changed meanwhile, and each is still raised: see overlaps.
func (f *Feed) readBaseline(ctx context.Context) error {
	now, err := f.list(ctx)
	if err != nil {
		return err
	}
	f.standing, f.baseline = now, true
	return nil
}

// newFeed returns a feed that is not open yet. It takes listeners, which get
// their first event once it runs.
func newFeed(keys func(ctx context.Context, prefix string) ([]string, error), logger *slog.Logger) (*Feed, error) {
	if logger == nil {
		logger = slog.Default()
	}
	stream, err := watchrev.StreamAs[watch.WatchOption]()
	if err != nil {
		return nil, &FeedError{Op: "open", Err: err}
	}
	return &Feed{
		keys:      keys,
		standing:  make(map[ID]struct{}),
		logger:    logger,
		stream:    stream,
		done:      make(chan struct{}),
		recovered: make(chan struct{}, 1),
		listeners: make(map[*Listener]struct{}),
	}, nil
}

// Close stops the feed and waits for it to stop. Its listeners still hand out
// the events already raised.
func (f *Feed) Close() {
	f.cancel()
	<-f.done
}

// Listen adds a listener, which is handed every change applied from now on.
// On a feed that has stopped it returns one that has ended.
func (f *Feed) Listen() *Listener {
	l := &Listener{feed: f, ready: make(chan struct{})}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ended {
		l.end(false)
		return l
	}
	f.listeners[l] = struct{}{}
	return l
}

// raise hands ev to every listener. Once a difference was raised it leaves out
// a change that does not change which holds stand: the read of the standing
// holds overlapped it, so it was raised already.
func (f *Feed) raise(ev Event) {
	_, stands := f.standing[ev.ID]
	if f.overlaps && stands == (ev.Change == ChangePlaced) {
		return
	}
	if ev.Change == ChangePlaced {
		f.standing[ev.ID] = struct{}{}
	} else {
		delete(f.standing, ev.ID)
	}
	if f.changed != nil {
		f.changed(ev.ID)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for l := range f.listeners {
		l.push(ev)
	}
}

// run raises what w delivers, and what each watch after it does, until ctx
// ends; then it ends the listeners. A nil w is a watch still to be opened.
func (f *Feed) run(ctx context.Context, w watch.Watcher) {
	defer close(f.done)
	defer f.endListeners()
	backoff := feedBackoff
	for {
		before, recovered := f.last, false
		if w != nil {
			recovered = f.consume(ctx, w)
		}
		if ctx.Err() != nil {
			return
		}
		if f.last != before {
			backoff = feedBackoff
		}
		if !recovered {
			if w != nil {
				f.logger.Warn("holds: the watch on the hold records ended; opening it again",
					slog.Any("error", w.Err()))
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, feedBackoffCap)
		}
		next, err := f.reopen(ctx)
		if err != nil && ctx.Err() == nil {
			f.logger.Warn("holds: opening the watch on the hold records failed; will retry",
				slog.Any("error", err), slog.Duration("retry_in", backoff))
		}
		w = next
	}
}

// consume raises the changes w delivers until it or ctx ends, or a snapshot
// replaced the store, which it reports, and closes w. While the standing holds
// were not read at start, it reads them.
func (f *Feed) consume(ctx context.Context, w watch.Watcher) (recovered bool) {
	defer func() { _ = w.Close() }()
	backoff := feedBackoff
	var readAgain <-chan time.Time
	if !f.baseline {
		readAgain = time.After(backoff)
	}
	for {
		select {
		case <-ctx.Done():
			return false
		case <-f.recovered:
			// What the watch delivered before the recovery comes first.
			for {
				select {
				case resp, ok := <-w.Events():
					if ok {
						f.take(resp)
						continue
					}
				default:
				}
				return true
			}
		case <-readAgain:
			readAgain = nil
			if err := f.readBaseline(ctx); err != nil && ctx.Err() == nil {
				backoff = min(2*backoff, feedBackoffCap)
				f.logger.Warn("holds: reading the standing holds failed; will retry",
					slog.Any("error", err), slog.Duration("retry_in", backoff))
				readAgain = time.After(backoff)
			}
		case resp, ok := <-w.Events():
			if !ok {
				return false
			}
			f.take(resp)
		}
	}
}

// take raises the changes of one response.
func (f *Feed) take(resp watch.WatchResponse) {
	if len(resp.Events) == 0 {
		return
	}
	for _, change := range resp.Events {
		f.apply(change)
	}
	// A revision's changes arrive in one response, so this one is whole.
	f.last = max(f.last, resp.Revision)
}

// apply raises the event of one change to a hold record. The key alone names
// the hold, so a record that does not read is reported too.
func (f *Feed) apply(change *watch.Event) {
	if change == nil || change.Kv == nil {
		return
	}
	id, err := ParseKey(string(change.Kv.Key))
	if err != nil {
		f.logger.Warn("holds: a changed key names no hold", slog.Any("error", err))
		return
	}
	switch change.Type {
	case watch.EventPut:
		f.raise(Event{Change: ChangePlaced, ID: id})
	case watch.EventDelete:
		f.raise(Event{Change: ChangeLifted, ID: id})
	}
}

// reopen opens the watch again from the revision after the last one raised,
// or by resync when the store does not have the changes since, or when no
// watch has stood yet.
func (f *Feed) reopen(ctx context.Context) (watch.Watcher, error) {
	if !f.watched {
		return f.resync(ctx)
	}
	w, err := f.watches.WatchPrefix(ctx, KeyPrefix, f.stream, watch.WithStartRevision(f.last+1))
	if errors.Is(err, watch.ErrCompacted) || (!f.replays && errors.Is(err, watch.ErrStartRevisionUnsupported)) {
		return f.resync(ctx)
	}
	if err != nil {
		return nil, &FeedError{Op: "watch", Err: err}
	}
	return w, nil
}

// keepsHistory reports whether a watch can start at a revision, by opening one
// that starts after created. Only the store's own answer that it has no
// history counts as no.
func (f *Feed) keepsHistory(ctx context.Context, created int64) bool {
	w, err := f.watches.WatchPrefix(ctx, KeyPrefix, f.stream, watch.WithStartRevision(created+1))
	if err != nil {
		return !errors.Is(err, watch.ErrStartRevisionUnsupported)
	}
	_ = w.Close()
	return true
}

// openLive opens a watch of the changes from now on, and goes on from the
// revision it starts at.
func (f *Feed) openLive(ctx context.Context) (watch.Watcher, error) {
	w, err := f.watches.WatchPrefix(ctx, KeyPrefix, f.stream)
	if err != nil {
		return nil, &FeedError{Op: "watch", Err: err}
	}
	created, ok := watch.CreatedRevision(w)
	if !ok {
		_ = w.Close()
		return nil, &FeedError{Op: "watch", Err: errors.New("the watch does not report the revision it starts at")}
	}
	f.last, f.watched = created, true
	f.replays = f.keepsHistory(ctx, created)
	return w, nil
}

// resync opens a live watch, reads the holds that stand and raises the
// difference from those known before. The watch is opened first, so no change
// falls between the two: one that both show is raised once.
func (f *Feed) resync(ctx context.Context) (watch.Watcher, error) {
	last, watched := f.last, f.watched
	w, err := f.openLive(ctx)
	if err != nil {
		return nil, err
	}
	now, err := f.list(ctx)
	if err != nil {
		_ = w.Close()
		// The changes up to the new watch are still to be raised.
		f.last, f.watched = last, watched
		return nil, err
	}
	f.overlaps = true
	for id := range f.standing {
		if _, stands := now[id]; !stands {
			f.raise(Event{Change: ChangeLifted, ID: id})
		}
	}
	for id := range now {
		f.raise(Event{Change: ChangePlaced, ID: id})
	}
	f.baseline = true
	return w, nil
}

// list returns the holds that stand.
func (f *Feed) list(ctx context.Context) (map[ID]struct{}, error) {
	ctx, cancel := context.WithTimeout(ctx, feedListTimeout)
	defer cancel()
	keys, err := f.keys(ctx, KeyPrefix)
	if err != nil {
		return nil, &FeedError{Op: "list", Err: err}
	}
	standing := make(map[ID]struct{}, len(keys))
	for _, key := range keys {
		id, err := ParseKey(key)
		if err != nil {
			f.logger.Warn("holds: a stored key names no hold", slog.Any("error", err))
			continue
		}
		standing[id] = struct{}{}
	}
	return standing, nil
}

// endListeners ends every listener, and any added later.
func (f *Feed) endListeners() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ended = true
	for l := range f.listeners {
		l.end(false)
	}
	clear(f.listeners)
}

// Listener is one in-process reader of a feed. It has a queue of its own, so
// one that is slow delays neither the feed nor another listener. The queue has
// no limit, since a dropped event would be a hold its reader never learns of:
// a listener that is no longer read must be removed.
type Listener struct {
	feed *Feed

	mu    sync.Mutex
	queue []Event
	ended bool
	// ready is closed, and replaced, when an event is queued, and closed for
	// good when the listener ends.
	ready chan struct{}
}

// Next returns the next event, in the order the changes were applied, waiting
// for one until ctx ends. It returns *ListenerEndedError once the listener was
// removed, or once the feed has stopped and every queued event was returned.
func (l *Listener) Next(ctx context.Context) (Event, error) {
	for {
		l.mu.Lock()
		if len(l.queue) > 0 {
			ev := l.queue[0]
			l.queue = l.queue[1:]
			l.mu.Unlock()
			return ev, nil
		}
		ended, ready := l.ended, l.ready
		l.mu.Unlock()
		if ended {
			return Event{}, &ListenerEndedError{}
		}
		select {
		case <-ctx.Done():
			return Event{}, ctx.Err()
		case <-ready:
		}
	}
}

// Remove takes the listener off its feed and discards what it has queued: no
// call of Next made after it returns gets an event. It may be called again.
func (l *Listener) Remove() {
	l.feed.mu.Lock()
	delete(l.feed.listeners, l)
	l.feed.mu.Unlock()
	l.end(true)
}

// push queues ev and wakes the calls waiting for one.
func (l *Listener) push(ev Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ended {
		return
	}
	l.queue = append(l.queue, ev)
	close(l.ready)
	l.ready = make(chan struct{})
}

// end stops the listener taking events, dropping the queued ones if discard.
func (l *Listener) end(discard bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if discard {
		l.queue = nil
	}
	if !l.ended {
		l.ended = true
		close(l.ready)
	}
}

// FeedError reports a feed that could not be opened, or one failed attempt to
// follow the hold records.
type FeedError struct {
	// Op is "open", "watch" or "list".
	Op  string
	Err error
}

// Error implements error.
func (e *FeedError) Error() string {
	return "holds: feed: " + e.Op + ": " + e.Err.Error()
}

// Unwrap returns the cause.
func (e *FeedError) Unwrap() error { return e.Err }

// ListenerEndedError reports that a listener gets no more events: it was
// removed, or its feed has stopped.
type ListenerEndedError struct{}

// Error implements error.
func (e *ListenerEndedError) Error() string {
	return "holds: the listener was removed or its feed has stopped"
}
