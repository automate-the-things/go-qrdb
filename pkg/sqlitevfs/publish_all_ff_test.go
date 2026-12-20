package sqlitevfs

import (
	"errors"
	"testing"
)

// A source prefix of only 0xff bytes has no exclusive range end, so a
// listing of it is a single-key get: Publish refuses it before listing,
// standalone and over the replicated service backend, and moves nothing.
func TestPublish_RefusesAllFFSource(t *testing.T) {
	sb, _ := newServiceBackend(t)
	for name, b := range map[string]Backend{"mvcc": newTestBackend(t), "service": sb} {
		t.Run(name, func(t *testing.T) {
			src := []byte{0xff, 0xff}
			under := string(src) + "/a"
			rev, err := b.Commit(t.Context(), nil, map[string][]byte{string(src): []byte("x"), under: []byte("y")}, nil)
			if err != nil {
				t.Fatalf("Commit: %v", err)
			}
			_, err = b.Publish(t.Context(), src, []byte("dst/"), 1, nil, nil, nil)
			if !errors.Is(err, ErrInvalidPublish) {
				t.Fatalf("Publish of an all-0xff source = %v, want ErrInvalidPublish", err)
			}
			now, err := b.Revision(t.Context())
			if err != nil {
				t.Fatalf("Revision: %v", err)
			}
			if now != rev {
				t.Fatalf("revision %d after a refused publish, want %d", now, rev)
			}
		})
	}
}
