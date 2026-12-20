package pebble

import (
	"errors"
	"testing"
	"time"
)

// The episode begins (its channel closes) as soon as its cause is published,
// not after the log line: a waiter woken by the close sees the cause, and a
// slow logger keeps no waiter behind it (#1804).
func TestSealWatch_EpisodeClosesWithItsCauseWhileTheLoggerBlocks(t *testing.T) {
	l := &blockingLogger{entered: make(chan struct{}), release: make(chan struct{})}
	w := NewSealWatch(l, func(error) bool { return true })
	w.mu.Lock()
	ep := w.episode
	w.mu.Unlock()

	cause := errors.New("sealed background error")
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.observe(cause)
	}()
	defer func() {
		select {
		case <-l.release:
		default:
			close(l.release)
		}
		<-done
	}()

	select {
	case <-ep.c:
	case <-time.After(5 * time.Second):
		t.Fatal("the episode did not begin while the logger blocked: waiters run behind the cause")
	}
	if !errors.Is(ep.cause, cause) {
		t.Errorf("episode cause when its channel closed = %v; want %v", ep.cause, cause)
	}
	if err := w.Err(); !errors.Is(err, cause) {
		t.Errorf("Err() when the episode channel closed = %v; want the cause", err)
	}
	var sealed *SealedError
	if err := ep.await(make(chan struct{})); !errors.As(err, &sealed) || !errors.Is(err, cause) {
		t.Errorf("await woken by the episode = %v; want a *SealedError wrapping the cause", err)
	}
}
