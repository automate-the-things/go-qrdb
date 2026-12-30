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

package transport

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// importClient is a BatchClient whose import session fails where a test says.
// Every call refuses an ended context, as a remote transport does.
type importClient struct {
	mockBatchTransport

	beginErr, appendErr, commitErr, abortErr error

	// before runs at the start of the named call.
	before map[string]func()
	// stallAbort holds ImportAbort until its context ends.
	stallAbort bool

	aborted []string
}

func (c *importClient) enter(ctx context.Context, call string) error {
	if fn := c.before[call]; fn != nil {
		fn()
	}
	return ctx.Err()
}

func (c *importClient) ImportBegin(ctx context.Context, _ ImportOptions) (string, error) {
	if err := c.enter(ctx, "begin"); err != nil {
		return "", err
	}
	return "session-7", c.beginErr
}

func (c *importClient) ImportAppend(ctx context.Context, _ string, _ uint64, _ []byte) error {
	if err := c.enter(ctx, "append"); err != nil {
		return err
	}
	return c.appendErr
}

func (c *importClient) ImportCommit(ctx context.Context, _ string) (*ImportResult, error) {
	if err := c.enter(ctx, "commit"); err != nil {
		return nil, err
	}
	if c.commitErr != nil {
		return nil, c.commitErr
	}
	return &ImportResult{}, nil
}

func (c *importClient) ImportAbort(ctx context.Context, sessionID string) error {
	if err := c.enter(ctx, "abort"); err != nil {
		return err
	}
	if c.stallAbort {
		<-ctx.Done()
		return ctx.Err()
	}
	c.aborted = append(c.aborted, sessionID)
	return c.abortErr
}

// failingReader fails with err once fn has run.
type failingReader struct {
	fn  func()
	err error
}

func (r failingReader) Read([]byte) (int, error) {
	r.fn()
	return 0, r.err
}

// TestImportFileChunked_FailureAbortsSession fails the import at each step
// after ImportBegin, with the caller's context alive and with it ended at that
// step. The session is released either way, and the caller sees the step's
// own error, not the abort's.
func TestImportFileChunked_FailureAbortsSession(t *testing.T) {
	stepErr := errors.New("step failed")
	for _, step := range []string{"append", "read", "commit"} {
		for _, ended := range []bool{false, true} {
			name := step
			if ended {
				name += ", context ended"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				end := func() {
					if ended {
						cancel()
					}
				}
				c := &importClient{abortErr: errors.New("abort failed"), before: map[string]func(){step: end}}
				var data io.Reader = strings.NewReader("a,b\n")
				want := stepErr
				switch step {
				case "append":
					c.appendErr = stepErr
				case "commit":
					c.commitErr = stepErr
				case "read":
					data = failingReader{fn: end, err: stepErr}
				}
				if ended && step != "read" {
					want = context.Canceled
				}

				res, err := ImportFileChunked(ctx, c, "f.csv", data, ImportOptions{}, 0)
				if !errors.Is(err, want) || errors.Is(err, c.abortErr) {
					t.Errorf("error = %v, want %v", err, want)
				}
				if res != nil {
					t.Errorf("result = %+v, want none", res)
				}
				if !slices.Equal(c.aborted, []string{"session-7"}) {
					t.Errorf("aborted sessions = %q, want session-7 once", c.aborted)
				}
			})
		}
	}
}

// TestImportFileChunked_StalledAbortIsBounded holds a failed import whose
// abort never answers, under a context with no deadline: the call still
// returns the commit's error.
func TestImportFileChunked_StalledAbortIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &importClient{commitErr: errors.New("malformed file"), stallAbort: true}
		start := time.Now()
		_, err := ImportFileChunked(context.Background(), c, "f.csv", strings.NewReader("x"), ImportOptions{}, 0)
		if !errors.Is(err, c.commitErr) {
			t.Errorf("error = %v, want the commit's", err)
		}
		if waited := time.Since(start); waited <= 0 || waited > time.Minute {
			t.Errorf("the abort held the call for %v, want a bound of at most a minute", waited)
		}
	})
}

// TestImportFileChunked_NoAbort covers the two outcomes that leave no session
// to release: a committed import and one that never began.
func TestImportFileChunked_NoAbort(t *testing.T) {
	c := &importClient{}
	res, err := ImportFileChunked(context.Background(), c, "f.csv", strings.NewReader("x"), ImportOptions{}, 0)
	if err != nil || res == nil {
		t.Errorf("import = %v, %v, want a result", res, err)
	}
	c.beginErr = errors.New("no session")
	if _, err := ImportFileChunked(context.Background(), c, "f.csv", strings.NewReader("x"), ImportOptions{}, 0); !errors.Is(err, c.beginErr) {
		t.Errorf("error = %v, want ImportBegin's", err)
	}
	if len(c.aborted) != 0 {
		t.Errorf("aborted sessions = %q, want none", c.aborted)
	}
}
