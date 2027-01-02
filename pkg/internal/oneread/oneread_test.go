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

package oneread

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// reader answers with the number of times it was asked.
type reader struct {
	calls int
	err   error
}

func (r *reader) read() (int, error) {
	r.calls++
	return r.calls, r.err
}

func TestDo_WithoutAMemoAlwaysReads(t *testing.T) {
	r := &reader{}
	for want := 1; want <= 2; want++ {
		got, err := Do(context.Background(), "q", r.read)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	got, err := Do(With(context.Background(), nil), "q", r.read)
	require.NoError(t, err)
	assert.Equal(t, 3, got, "a nil memo keeps nothing")
}

func TestDo_ReadsEachQuestionOncePerMemo(t *testing.T) {
	r := &reader{}
	ctx := With(context.Background(), &Memo{})
	for range 3 {
		got, err := Do(ctx, "q", r.read)
		require.NoError(t, err)
		assert.Equal(t, 1, got)
	}
	got, err := Do(ctx, "other", r.read)
	require.NoError(t, err)
	assert.Equal(t, 2, got, "another question is its own read")

	got, err = Do(With(context.Background(), &Memo{}), "q", r.read)
	require.NoError(t, err)
	assert.Equal(t, 3, got, "another memo is another unit of work")
}

func TestDo_AFailedReadIsNotKept(t *testing.T) {
	failure := errors.New("no leader")
	r := &reader{err: failure}
	ctx := With(context.Background(), &Memo{})
	_, err := Do(ctx, "q", r.read)
	require.ErrorIs(t, err, failure)

	r.err = nil
	got, err := Do(ctx, "q", r.read)
	require.NoError(t, err)
	assert.Equal(t, 2, got)
}

func TestDo_ConcurrentCallersShareOneRead(t *testing.T) {
	r := &reader{}
	ctx := With(context.Background(), &Memo{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			got, err := Do(ctx, "q", r.read)
			assert.NoError(t, err)
			assert.Equal(t, 1, got)
		})
	}
	wg.Wait()
	assert.Equal(t, 1, r.calls)
}
