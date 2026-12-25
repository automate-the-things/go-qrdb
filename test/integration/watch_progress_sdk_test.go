//go:build integration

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

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	// progressTxnKeys is how many keys each transaction of the test writes.
	progressTxnKeys = 6
	// progressWatchers watches are open at a time, progressRounds times over.
	progressWatchers = 4
	progressRounds   = 10
	// progressReplay is how many revisions back a watch starts.
	progressReplay = 5
	// progressAfterMark is how many whole transactions a watch reads after its
	// mark, so an event the mark wrongly covered has time to arrive.
	progressAfterMark = 3
)

// TestWatch_ProgressMarkNeverSplitsATransaction opens watches from an earlier
// revision with progress marks while transactions of several keys commit. No
// event may arrive at or below a mark the watch already received, and a
// transaction at or below a mark must have arrived whole (#2982).
func TestWatch_ProgressMarkNeverSplitsATransaction(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	for _, proto := range multiProtocols {
		if proto.name != "grpc" && proto.name != "quic" {
			continue
		}
		t.Run(proto.name, func(t *testing.T) {
			client := coordinationClientForProtocol(t, node, proto)
			defer client.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := client.Connect(ctx); err != nil {
				t.Fatalf("connect: %v", err)
			}

			prefix := "watch-progress/" + proto.name + "/"
			var last atomic.Int64
			for range progressReplay {
				if err := commitProgressTxn(ctx, client, prefix, &last); err != nil {
					t.Fatalf("seed transaction: %v", err)
				}
			}

			stop := make(chan struct{})
			writerErr := make(chan error, 1)
			go func() {
				for {
					select {
					case <-stop:
						writerErr <- nil
						return
					case <-time.After(time.Millisecond):
					}
					if err := commitProgressTxn(ctx, client, prefix, &last); err != nil {
						writerErr <- err
						// No more events come: end the watches' wait.
						cancel()
						return
					}
				}
			}()

			var wg sync.WaitGroup
			for range progressWatchers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range progressRounds {
						start := max(last.Load()-progressReplay+1, 1)
						if err := checkProgressWatch(ctx, client, prefix, start); err != nil {
							t.Errorf("watch from revision %d: %v", start, err)
							return
						}
					}
				}()
			}
			wg.Wait()
			close(stop)
			if err := <-writerErr; err != nil {
				t.Errorf("writer: %v", err)
			}
		})
	}
}

// commitProgressTxn writes every key of the test in one transaction and stores
// its revision in last.
func commitProgressTxn(ctx context.Context, client *sdk.Client, prefix string, last *atomic.Int64) error {
	ops := make([]transport.Op, progressTxnKeys)
	for i := range ops {
		ops[i] = transport.Op{Type: transport.OpPut, Key: fmt.Appendf(nil, "%s%d", prefix, i), Value: []byte("v")}
	}
	resp, err := client.Transaction().ExecuteTransaction(ctx, &transport.TransactionRequest{SuccessOps: ops})
	if err != nil {
		return fmt.Errorf("execute transaction: %w", err)
	}
	if !resp.Succeeded || resp.Revision <= 0 {
		return fmt.Errorf("execute transaction: succeeded=%v revision=%d", resp.Succeeded, resp.Revision)
	}
	last.Store(resp.Revision)
	return nil
}

// checkProgressWatch reads one watch from start until progressAfterMark whole
// transactions have followed its progress mark, and returns the first breach of
// the mark's promise.
func checkProgressWatch(ctx context.Context, client *sdk.Client, prefix string, start int64) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch, err := client.Watch().WatchPrefix(ctx, prefix, transport.WatchOptions{StartRevision: start, ProgressNotify: true})
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}

	var (
		opened     bool
		mark       int64
		wholeAfter int
		got        = make(map[int64]int)
	)
	for resp := range ch {
		if resp.Canceled {
			return fmt.Errorf("cancelled: %s", resp.CancelReason)
		}
		if len(resp.Events) == 0 {
			// The first response without events opens the watch; it is no mark.
			if !opened {
				opened = true
				continue
			}
			if resp.Revision < mark {
				return fmt.Errorf("mark %d after mark %d", resp.Revision, mark)
			}
			mark = resp.Revision
			for rev, n := range got {
				if rev <= mark && n != progressTxnKeys {
					return fmt.Errorf("mark %d arrived after %d of the %d events of revision %d", mark, n, progressTxnKeys, rev)
				}
			}
			continue
		}
		// The replay sends a revision as one response. What follows the mark is
		// live, and a native watch gets one response per live event.
		if mark > 0 && len(resp.Events) != 1 {
			return fmt.Errorf("%d events in one live response, want 1", len(resp.Events))
		}
		for _, ev := range resp.Events {
			rev := ev.Kv.ModRevision
			if rev <= mark {
				return fmt.Errorf("event for %q at revision %d after mark %d", ev.Kv.Key, rev, mark)
			}
			got[rev]++
			if mark > 0 && got[rev] == progressTxnKeys {
				wholeAfter++
			}
		}
		if wholeAfter == progressAfterMark {
			return nil
		}
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("ended at mark %d: %w", mark, err)
	}
	return errors.New("the server ended the stream without a reason")
}
