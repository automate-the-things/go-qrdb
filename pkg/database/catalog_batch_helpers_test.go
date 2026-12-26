package database

import (
	"context"
	"errors"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// testBatch gives a test store that wraps a *kvstore.MemoryKVStore the
// multi-key guarded batch a catalog store must have (D3,
// docs/plans/923.md). The batch is applied through the wrapper's own
// methods -- a write guarded absent through PutIfAbsent, one guarded on a
// value through CompareAndSwap, any other through Put or Delete -- so a
// fault or hook a test sets on those methods fires inside a numbered
// publish as it did on the single writes it replaces. A batch that fails
// part way is undone on the raw store, so the store is left unchanged,
// and its error then carries kvstore.ErrNotApplied.
// undoPersister is a test store that keeps a durable image of the memory
// store a testBatch writes through: persistUndo writes the image again
// after an undo, so the rollback holds across a reopen.
type undoPersister interface {
	persistUndo() error
}

type testBatch struct {
	mu sync.Mutex
}

func (b *testBatch) apply(ctx context.Context, s kvstore.AtomicKVStore, raw *kvstore.MemoryKVStore, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	guardOf := make(map[string]kvstore.Guard, len(guards))
	for _, g := range guards {
		exists, err := s.Exists(ctx, g.Key)
		if err != nil {
			return false, err
		}
		if g.Value == nil {
			if exists {
				return false, nil
			}
		} else {
			v, err := s.Get(ctx, g.Key)
			if err != nil {
				return false, err
			}
			if !exists || string(v) != string(g.Value) {
				return false, nil
			}
		}
		guardOf[g.Key] = g
	}
	type prior struct {
		existed bool
		value   []byte
	}
	priors := make(map[string]prior, len(writes))
	var done []string
	undo := func() error {
		var errs []error
		for i := len(done) - 1; i >= 0; i-- {
			p := priors[done[i]]
			if p.existed {
				errs = append(errs, raw.Put(context.WithoutCancel(ctx), done[i], p.value))
			} else {
				errs = append(errs, raw.Delete(context.WithoutCancel(ctx), done[i]))
			}
		}
		// A store that keeps a durable image of raw (dropCrashKV) may hold
		// the undone writes in it: the rollback is definite only once the
		// restored state is persisted, so a reopen cannot bring them back.
		if p, ok := s.(undoPersister); ok && len(done) > 0 {
			errs = append(errs, p.persistUndo())
		}
		return errors.Join(errs...)
	}
	// A write that failed, once undone, proves the batch wrote nothing: the
	// error carries kvstore.ErrNotApplied, as a refused guarded batch's
	// does. An undo that failed leaves the outcome unknown.
	failed := func(err error) error {
		if undoErr := undo(); undoErr != nil {
			return errors.Join(err, undoErr)
		}
		return &kvstore.NotAppliedError{Err: err}
	}
	for _, w := range writes {
		if _, seen := priors[w.Key]; !seen {
			v, err := raw.Get(ctx, w.Key)
			if err != nil {
				return false, failed(err)
			}
			exists, err := raw.Exists(ctx, w.Key)
			if err != nil {
				return false, failed(err)
			}
			priors[w.Key] = prior{existed: exists, value: v}
		}
		applied, err := b.write(ctx, s, guardOf, w)
		if err != nil {
			// The failing write may have landed before it erred (a store
			// that writes, then fails to persist): its saved prior is
			// restored with the rest.
			done = append(done, w.Key)
			return false, failed(err)
		}
		if !applied {
			return false, undo()
		}
		done = append(done, w.Key)
	}
	return true, nil
}

func (b *testBatch) write(ctx context.Context, s kvstore.AtomicKVStore, guardOf map[string]kvstore.Guard, w kvstore.KV) (bool, error) {
	g, guarded := guardOf[w.Key]
	switch {
	case w.Delete && guarded && g.Value != nil:
		return s.CompareAndDelete(ctx, w.Key, g.Value)
	case w.Delete:
		return true, s.Delete(ctx, w.Key)
	case guarded && g.Value == nil:
		return s.PutIfAbsent(ctx, w.Key, w.Value)
	case guarded:
		return s.CompareAndSwap(ctx, w.Key, g.Value, w.Value)
	default:
		return true, s.Put(ctx, w.Key, w.Value)
	}
}
