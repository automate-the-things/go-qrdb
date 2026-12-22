package tenantxfer

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

func TestReadAll(t *testing.T) {
	src := bytes.Repeat([]byte("abcdefgh"), (ChunkBytes*2+100)/8)
	got, err := ReadAll(context.Background(), uint64(len(src)), func(_ context.Context, off uint64) ([]byte, bool, error) {
		end := min(int(off)+ChunkBytes, len(src))
		return src[off:end], end == len(src), nil
	})
	if err != nil || !bytes.Equal(got, src) {
		t.Fatalf("ReadAll = %d bytes, %v; want %d bytes", len(got), err, len(src))
	}
}

func TestReadAll_Refusals(t *testing.T) {
	ctx := context.Background()
	cases := map[string]struct {
		size uint64
		read ReadFunc
	}{
		"too large": {MaxBundleBytes + 1, nil},
		"overrun":   {2, func(context.Context, uint64) ([]byte, bool, error) { return []byte("abc"), true, nil }},
		"short":     {4, func(context.Context, uint64) ([]byte, bool, error) { return []byte("ab"), true, nil }},
		"stall":     {4, func(context.Context, uint64) ([]byte, bool, error) { return nil, false, nil }},
		"error":     {4, func(context.Context, uint64) ([]byte, bool, error) { return nil, false, errors.New("boom") }},
	}
	for name, tc := range cases {
		if _, err := ReadAll(ctx, tc.size, tc.read); err == nil {
			t.Errorf("%s: ReadAll succeeded", name)
		}
	}
}

func TestImportRun(t *testing.T) {
	src := bytes.Repeat([]byte{7}, ChunkBytes*2+1)
	var got []byte
	var seqs []uint64
	x := Import[string]{
		Begin: func(context.Context) (string, error) { return "t", nil },
		Append: func(_ context.Context, id string, seq uint64, c []byte) error {
			seqs = append(seqs, seq)
			got = append(got, c...)
			return nil
		},
		Commit: func(_ context.Context, id string) (string, error) { return "done:" + id, nil },
		Abort:  func(context.Context, string) error { t.Fatal("abort on success"); return nil },
	}
	res, err := x.Run(context.Background(), src)
	if err != nil || res != "done:t" || !bytes.Equal(got, src) || len(seqs) != 3 || seqs[2] != 2 {
		t.Fatalf("Run = %q, %v; seqs %v, %d bytes", res, err, seqs, len(got))
	}
	if !Chunked(src) || Chunked(src[:ChunkBytes]) {
		t.Fatal("Chunked misjudges the one-chunk boundary")
	}
}

func TestImportRun_AppendFailureAborts(t *testing.T) {
	boom := errors.New("boom")
	aborted := ""
	x := Import[string]{
		Begin:  func(context.Context) (string, error) { return "t", nil },
		Append: func(context.Context, string, uint64, []byte) error { return boom },
		Commit: func(context.Context, string) (string, error) { t.Fatal("commit after failed append"); return "", nil },
		Abort:  func(_ context.Context, id string) error { aborted = id; return errors.New("ignored") },
	}
	if _, err := x.Run(context.Background(), []byte("x")); !errors.Is(err, boom) || aborted != "t" {
		t.Fatalf("Run = %v, aborted %q; want boom and t", err, aborted)
	}
	x.Begin = func(context.Context) (string, error) { return "", boom }
	if _, err := x.Run(context.Background(), []byte("x")); !errors.Is(err, boom) {
		t.Fatalf("Run with failed begin = %v", err)
	}
}

// A cancelled import whose server never answers the abort returns the
// append's error once AbortTimeout passes, rather than blocking on cleanup.
func TestImportRun_AbortIsBoundedAfterCancel(t *testing.T) {
	old := AbortTimeout
	AbortTimeout = 50 * time.Millisecond
	t.Cleanup(func() { AbortTimeout = old })
	ctx, cancel := context.WithCancel(context.Background())
	sawDeadline := false
	x := Import[string]{
		Begin: func(context.Context) (string, error) { return "t", nil },
		Append: func(context.Context, string, uint64, []byte) error {
			cancel()
			return context.Canceled
		},
		Commit: func(context.Context, string) (string, error) { t.Fatal("commit after failed append"); return "", nil },
		Abort: func(actx context.Context, _ string) error {
			_, sawDeadline = actx.Deadline()
			<-actx.Done() // a server that never answers
			return actx.Err()
		},
	}
	done := make(chan error, 1)
	go func() { _, err := x.Run(ctx, []byte("x")); done <- err }()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || !sawDeadline {
			t.Fatalf("Run = %v, abort deadline %v; want the append's context.Canceled and a deadline", err, sawDeadline)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run blocked on an abort the server never answered")
	}
}
