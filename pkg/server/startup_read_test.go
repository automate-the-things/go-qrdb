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

package server

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
)

// syncBuffer is a bytes.Buffer a slog handler and the test can share.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureLogger returns a logger writing text records into the returned buffer.
func captureLogger() (*slog.Logger, *syncBuffer) {
	buf := &syncBuffer{}
	return slog.New(slog.NewTextHandler(buf, nil)), buf
}

// A read that never returns -- it waits on its context and nothing else, as
// a ReadIndex handed to a dead leader does -- is cut off at the per-attempt
// bound and retried, and when the startup deadline passes the boot fails with
// a typed, logged *StartupReadError instead of hanging.
func TestRunStartupRead_ReadThatNeverReturnsFailsTheBoot(t *testing.T) {
	logger, logs := captureLogger()
	calls := 0
	start := time.Now()
	_, err := RunStartupRead(context.Background(), StartupRead{
		Op:             "hung read",
		Budget:         200 * time.Millisecond,
		AttemptTimeout: 40 * time.Millisecond,
		Delay:          time.Millisecond,
		Logger:         logger,
	}, func(actx context.Context) (int, error) {
		calls++
		<-actx.Done()
		return 0, actx.Err()
	})
	elapsed := time.Since(start)

	var sre *StartupReadError
	if !errors.As(err, &sre) {
		t.Fatalf("err = %v (%T), want *StartupReadError", err, err)
	}
	if sre.Cause != nil {
		t.Errorf("Cause = %v, want nil: the deadline passed, the caller did not give up", sre.Cause)
	}
	if calls < 2 || sre.Attempts != calls || sre.TimedOut != calls {
		t.Errorf("calls=%d Attempts=%d TimedOut=%d, want every one of >=2 attempts cut off at its bound", calls, sre.Attempts, sre.TimedOut)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want it to unwrap to the attempt's context.DeadlineExceeded", err)
	}
	if elapsed > 2*time.Second {
		t.Errorf("took %s, want the 200ms budget honoured", elapsed)
	}
	if got := logs.String(); !strings.Contains(got, "level=ERROR") || !strings.Contains(got, "op=\"hung read\"") {
		t.Errorf("boot failure not logged at ERROR with its op; log = %q", got)
	}
}

// One attempt that hangs costs that attempt only: the next one is made and
// its answer returned.
func TestRunStartupRead_HungAttemptIsRetried(t *testing.T) {
	calls := 0
	got, err := RunStartupRead(context.Background(), StartupRead{
		Op:             "flaky read",
		Budget:         5 * time.Second,
		AttemptTimeout: 30 * time.Millisecond,
		Delay:          time.Millisecond,
	}, func(actx context.Context) (string, error) {
		calls++
		if calls == 1 {
			<-actx.Done()
			return "", actx.Err()
		}
		return "ok", nil
	})
	if err != nil || got != "ok" || calls != 2 {
		t.Fatalf("got %q, %v after %d calls; want \"ok\" after 2", got, err, calls)
	}
}

// go-quicraft's typed retryable ErrReadIndexNotReady is retried until the
// read succeeds, and the read's value is returned.
func TestRunStartupRead_RetriesReadIndexNotReadyThenSucceeds(t *testing.T) {
	const notReady = 4
	calls := 0
	got, err := RunStartupRead(context.Background(), StartupRead{
		Op:     "warm-up read",
		Budget: 5 * time.Second,
		Delay:  time.Millisecond,
	}, func(context.Context) (int, error) {
		calls++
		if calls <= notReady {
			return 0, quicraft.ErrReadIndexNotReady
		}
		return 42, nil
	})
	if err != nil || got != 42 || calls != notReady+1 {
		t.Fatalf("got %d, %v after %d calls; want 42 after %d", got, err, calls, notReady+1)
	}
}

// ErrReadIndexNotReady outlasting the startup deadline is the typed boot
// failure, logged, and still matches ErrReadIndexNotReady so a caller can
// classify it.
func TestRunStartupRead_DeadlineExhaustedOnReadIndexNotReady(t *testing.T) {
	logger, logs := captureLogger()
	calls := 0
	_, err := RunStartupRead(context.Background(), StartupRead{
		Op:     "never ready",
		Budget: 30 * time.Millisecond,
		Delay:  2 * time.Millisecond,
		// The wait counts only from the second attempt on, so a first
		// attempt slowed past the whole budget by a loaded host still
		// leaves the retry this test is about.
		Counts: func(context.Context) bool { return calls >= 2 },
		Logger: logger,
	}, func(context.Context) (int, error) {
		calls++
		return 0, quicraft.ErrReadIndexNotReady
	})
	var sre *StartupReadError
	if !errors.As(err, &sre) || !errors.Is(err, quicraft.ErrReadIndexNotReady) {
		t.Fatalf("err = %v (%T), want *StartupReadError unwrapping to ErrReadIndexNotReady", err, err)
	}
	if calls < 2 || sre.Attempts != calls || sre.TimedOut != 0 {
		t.Errorf("calls=%d Attempts=%d TimedOut=%d, want several attempts, none cut off", calls, sre.Attempts, sre.TimedOut)
	}
	if sre.Budget != 30*time.Millisecond || sre.AttemptTimeout != StartupReadAttemptTimeout || sre.Op != "never ready" {
		t.Errorf("error fields = %+v, want the budget, the default attempt bound and the op", sre)
	}
	if !strings.Contains(logs.String(), "never ready") {
		t.Errorf("boot failure not logged; log = %q", logs.String())
	}
}

// A not-ready reply that lands as the startup deadline lapses is the read's
// own answer: it must not be counted as an attempt cut off at its bound.
func TestRunStartupRead_NotReadyAtDeadlineIsNotTimedOut(t *testing.T) {
	calls := 0
	_, err := RunStartupRead(context.Background(), StartupRead{
		Op:     "not ready at the bound",
		Budget: time.Millisecond,
		Logger: slog.New(slog.DiscardHandler),
	}, func(actx context.Context) (int, error) {
		calls++
		// Reply only once the attempt's bound (the startup deadline) has
		// passed: the reply and the deadline coincide, as under load.
		<-actx.Done()
		return 0, quicraft.ErrReadIndexNotReady
	})
	var sre *StartupReadError
	if !errors.As(err, &sre) || !errors.Is(err, quicraft.ErrReadIndexNotReady) {
		t.Fatalf("err = %v (%T), want *StartupReadError unwrapping to ErrReadIndexNotReady", err, err)
	}
	if sre.Attempts != calls || sre.TimedOut != 0 {
		t.Errorf("calls=%d Attempts=%d TimedOut=%d, want no not-ready reply counted as cut off", calls, sre.Attempts, sre.TimedOut)
	}
}

// A zero budget still makes the one attempt, with the whole attempt bound.
func TestRunStartupRead_ZeroBudgetMakesOneAttempt(t *testing.T) {
	logger, _ := captureLogger()
	calls := 0
	var left time.Duration
	_, err := RunStartupRead(context.Background(), StartupRead{Op: "once", Logger: logger}, func(actx context.Context) (int, error) {
		calls++
		dl, _ := actx.Deadline()
		left = time.Until(dl)
		return 0, quicraft.ErrReadIndexNotReady
	})
	var sre *StartupReadError
	if !errors.As(err, &sre) || calls != 1 {
		t.Fatalf("err = %v after %d calls, want *StartupReadError after 1", err, calls)
	}
	if left < StartupReadAttemptTimeout-time.Second {
		t.Errorf("attempt had %s, want the whole %s bound", left, StartupReadAttemptTimeout)
	}
}

// Anything that is not a transient is returned at once, as the read
// returned it, and is not logged as a startup-deadline failure.
func TestRunStartupRead_PermanentErrorReturnedAsIs(t *testing.T) {
	logger, logs := captureLogger()
	boom := errors.New("boom")
	calls := 0
	got, err := RunStartupRead(context.Background(), StartupRead{
		Op: "permanent", Budget: time.Minute, Delay: time.Second, Logger: logger,
	}, func(context.Context) (int, error) {
		calls++
		return 3, boom
	})
	if err != boom || calls != 1 {
		t.Fatalf("err = %v (%T) after %d calls, want boom itself after 1", err, err, calls)
	}
	if got != 3 {
		t.Errorf("value = %d, want the partial result the read returned with its error", got)
	}
	if logs.String() != "" {
		t.Errorf("a permanent error was logged as a deadline failure: %q", logs.String())
	}
}

// Retryable adds the caller's own transients to the ones every startup read
// waits out.
func TestRunStartupRead_RetryablePredicate(t *testing.T) {
	settling := errors.New("settling")
	calls := 0
	got, err := RunStartupRead(context.Background(), StartupRead{
		Op:        "settling read",
		Budget:    5 * time.Second,
		Delay:     time.Millisecond,
		MaxDelay:  4 * time.Millisecond,
		Retryable: func(err error) bool { return errors.Is(err, settling) },
	}, func(context.Context) (int, error) {
		calls++
		if calls < 5 {
			return 0, settling
		}
		return 7, nil
	})
	if err != nil || got != 7 || calls != 5 {
		t.Fatalf("got %d, %v after %d calls; want 7 after 5", got, err, calls)
	}
}

// A context that has already ended still gets the one attempt, and one that
// ends during the backoff stops the retries; either way the error carries
// both the caller's reason and the read's last answer.
func TestRunStartupRead_ContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	_, err := RunStartupRead(ctx, StartupRead{Op: "cancelled", Budget: time.Minute}, func(context.Context) (int, error) {
		calls++
		return 0, quicraft.ErrReadIndexNotReady
	})
	if !errors.Is(err, context.Canceled) || !errors.Is(err, quicraft.ErrReadIndexNotReady) || calls != 1 {
		t.Fatalf("err = %v after %d calls, want context.Canceled and the read's answer after 1", err, calls)
	}

	// The caller gives up while the call is durably blocked in the
	// minute-long backoff after the first attempt, so the backoff's cancel
	// case is where the cancel lands.
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var reads atomic.Int32
		done := make(chan error, 1)
		start := time.Now()
		go func() {
			_, err := RunStartupRead(ctx, StartupRead{Op: "abandoned", Budget: time.Minute, Delay: time.Minute}, func(context.Context) (int, error) {
				reads.Add(1)
				return 0, quicraft.ErrReadIndexNotReady
			})
			done <- err
		}()
		synctest.Wait()
		if got := reads.Load(); got != 1 {
			t.Fatalf("reads before the cancel = %d, want 1 (blocked in the backoff)", got)
		}
		select {
		case err := <-done:
			t.Fatalf("RunStartupRead returned %v before the cancel, want it blocked in the backoff", err)
		default:
		}
		cancel()
		synctest.Wait()
		var err error
		select {
		case err = <-done:
		default:
			t.Fatal("RunStartupRead did not return once ctx was cancelled during the backoff")
		}
		var sre *StartupReadError
		if !errors.As(err, &sre) || !errors.Is(err, context.Canceled) || !errors.Is(err, quicraft.ErrReadIndexNotReady) {
			t.Fatalf("err = %v (%T), want *StartupReadError matching context.Canceled and ErrReadIndexNotReady", err, err)
		}
		if got := reads.Load(); got != 1 {
			t.Errorf("reads = %d, want 1", got)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("fake time advanced %s, want an immediate return once ctx was cancelled", elapsed)
		}
	})
}

// An attempt in flight when the caller gives up ends with it, and is not
// counted as cut off by its own bound.
func TestRunStartupRead_ContextEndsMidAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := RunStartupRead(ctx, StartupRead{Op: "in flight", Budget: time.Minute}, func(actx context.Context) (int, error) {
		// The caller gives up while this attempt is in flight.
		cancel()
		<-actx.Done()
		return 0, actx.Err()
	})
	var sre *StartupReadError
	if !errors.As(err, &sre) || sre.Cause == nil || sre.TimedOut != 0 || sre.Attempts != 1 {
		t.Fatalf("err = %#v, want one attempt ended by the caller, none by its bound", err)
	}
}

// The attempt context ends at the earliest of its bound and the startup
// deadline, and with its parent.
// A read still retrying says so every ReportInterval, naming its op, so a
// boot that has not finished is never silent until its deadline.
func TestRunStartupRead_ReportsProgressWhileRetrying(t *testing.T) {
	logger, logs := captureLogger()
	_, err := RunStartupRead(context.Background(), StartupRead{
		Op:             "settling read",
		Budget:         300 * time.Millisecond,
		Delay:          5 * time.Millisecond,
		ReportInterval: 30 * time.Millisecond,
		Logger:         logger,
	}, func(context.Context) (int, error) {
		return 0, quicraft.ErrReadIndexNotReady
	})
	var sre *StartupReadError
	if !errors.As(err, &sre) {
		t.Fatalf("err = %v (%T), want *StartupReadError", err, err)
	}
	got := logs.String()
	if n := strings.Count(got, `level=WARN msg="startup read still waiting" op="settling read"`); n < 2 {
		t.Errorf("%d progress lines over a 300ms wait reported every 30ms, want several; log = %q", n, got)
	}
}

func TestRunStartupRead_ReportsAnAttemptThatOutlivesItsBound(t *testing.T) {
	const progress = `level=WARN msg="startup read still waiting" op="write on the boot context"`
	logger, logs := captureLogger()
	_, err := RunStartupRead(context.Background(), StartupRead{
		Op:             "write on the boot context",
		Budget:         time.Second,
		AttemptTimeout: 10 * time.Millisecond,
		ReportInterval: 30 * time.Millisecond,
		Logger:         logger,
	}, func(context.Context) (int, error) {
		// Ignores its attempt's context, as a step on the boot's own does,
		// and returns only once the second progress line is in the log, so
		// the attempt outlives its bound by as long as the reports take.
		deadline := time.Now().Add(10 * time.Second)
		for strings.Count(logs.String(), progress) < 2 && time.Now().Before(deadline) {
			runtime.Gosched()
		}
		return 7, nil
	})
	if err != nil {
		t.Fatalf("RunStartupRead: %v", err)
	}
	got := logs.String()
	if n := strings.Count(got, progress); n < 2 {
		t.Errorf("%d progress lines while an attempt outlived its bound, reported every 30ms, want several; log = %q", n, got)
	}
}

// A read that succeeds within the report interval logs nothing: progress
// lines are for waits, not for every retry.
func TestRunStartupRead_QuietWithinReportInterval(t *testing.T) {
	logger, logs := captureLogger()
	calls := 0
	v, err := RunStartupRead(context.Background(), StartupRead{
		Op:     "quick read",
		Budget: time.Minute,
		Delay:  time.Millisecond,
		Logger: logger,
	}, func(context.Context) (int, error) {
		calls++
		if calls < 3 {
			return 0, quicraft.ErrReadIndexNotReady
		}
		return 7, nil
	})
	if err != nil || v != 7 {
		t.Fatalf("RunStartupRead = %d, %v; want 7, nil", v, err)
	}
	if got := logs.String(); got != "" {
		t.Errorf("a read that succeeded at once logged %q", got)
	}
}

func TestStartupReadAttemptContext(t *testing.T) {
	giveUpAt := time.Now().Add(50 * time.Millisecond)
	actx, cancel := StartupReadAttemptContext(context.Background(), giveUpAt, time.Hour)
	dl, ok := actx.Deadline()
	cancel()
	if !ok || dl.After(giveUpAt.Add(time.Millisecond)) {
		t.Errorf("deadline %v (set=%v), want no later than the startup deadline %v", dl, ok, giveUpAt)
	}

	actx, cancel = StartupReadAttemptContext(context.Background(), time.Now().Add(time.Hour), 50*time.Millisecond)
	dl, _ = actx.Deadline()
	cancel()
	if left := time.Until(dl); left > 50*time.Millisecond {
		t.Errorf("%s left, want the 50ms attempt bound", left)
	}

	actx, cancel = StartupReadAttemptContext(context.Background(), time.Now().Add(-time.Second), 50*time.Millisecond)
	dl, _ = actx.Deadline()
	cancel()
	if left := time.Until(dl); left <= 0 {
		t.Errorf("an attempt past the startup deadline got %s, want the whole bound", left)
	}

	parent, cancelParent := context.WithCancel(context.Background())
	actx, cancel = StartupReadAttemptContext(parent, time.Now().Add(time.Hour), time.Hour)
	defer cancel()
	cancelParent()
	if !errors.Is(actx.Err(), context.Canceled) {
		t.Errorf("attempt context err = %v, want it to end with its parent", actx.Err())
	}
}

// The error names the read, its budget and what the attempts did, and says
// whether the deadline passed or the caller gave up.
func TestStartupReadError_Error(t *testing.T) {
	deadline := &StartupReadError{
		Op: "cluster CA certificate", Budget: 30 * time.Second, AttemptTimeout: 5 * time.Second,
		Attempts: 6, TimedOut: 2, Elapsed: 31 * time.Second, Err: quicraft.ErrReadIndexNotReady,
	}
	msg := deadline.Error()
	for _, want := range []string{"cluster CA certificate", "30s budget", "6 attempts", "2 of them cut off at the 5s per-attempt bound", quicraft.ErrReadIndexNotReady.Error()} {
		if !strings.Contains(msg, want) {
			t.Errorf("Error() = %q, missing %q", msg, want)
		}
	}
	if errs := deadline.Unwrap(); len(errs) != 1 || errs[0] != quicraft.ErrReadIndexNotReady {
		t.Errorf("Unwrap() = %v, want only the last attempt's error", errs)
	}

	abandoned := &StartupReadError{Op: "tenant list", Attempts: 1, Cause: context.Canceled}
	msg = abandoned.Error()
	if !strings.Contains(msg, "abandoned (context canceled)") || strings.Contains(msg, "per-attempt") || strings.Contains(msg, "last attempt") {
		t.Errorf("Error() = %q, want the abandonment and nothing about bounds or a missing last error", msg)
	}
	if errs := abandoned.Unwrap(); len(errs) != 1 || errs[0] != context.Canceled {
		t.Errorf("Unwrap() = %v, want only the context error", errs)
	}
}
