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

package audit

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/jeremyhahn/go-qrdb/internal/trailhook"
)

func init() { trailhook.Register(snapshotTrail) }

// trailWriters are the open chain-file loggers of this process, from
// NewFileLoggerIn to Close.
var trailWriters = struct {
	sync.Mutex
	open map[*ChainFileLogger]struct{}
}{open: map[*ChainFileLogger]struct{}{}}

// trailWriter returns the open logger whose active file is path, nil when no
// logger in this process writes it. The directories are compared by identity,
// so a path that reaches the trail another way still finds its logger.
func trailWriter(path string) *ChainFileLogger {
	dir, err := os.Stat(filepath.Dir(path))
	if err != nil {
		return nil
	}
	trailWriters.Lock()
	defer trailWriters.Unlock()
	for l := range trailWriters.open {
		if filepath.Base(l.path) != filepath.Base(path) {
			continue
		}
		if own, err := l.dir.stat(filepath.Dir(l.path)); err == nil && os.SameFile(own, dir) {
			return l
		}
	}
	return nil
}

// snapshotTrail is the function trailhook.Snapshot calls.
func snapshotTrail(path string) (trailhook.Trail, error) {
	if l := trailWriter(path); l != nil {
		snap, err := l.snapshot()
		if err == nil && snap != nil {
			return snap, nil
		}
		if err != nil && !errors.Is(err, os.ErrClosed) {
			return nil, err
		}
		// Closed since it was found: nobody writes the trail any more.
	}
	dir, err := openTrailDir(filepath.Dir(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	snap, err := openTrailSnapshot(dir, path)
	if err := errors.Join(err, dir.close()); err != nil {
		if snap != nil {
			err = errors.Join(err, snap.Close())
		}
		return nil, err
	}
	if snap == nil {
		return nil, nil
	}
	return snap, nil
}

// snapshot opens the logger's rotation set while it holds the writer's lock.
// It first settles what a failed write left behind, as the next append would,
// so the files hold whole records only.
func (l *ChainFileLogger) snapshot() (*trailSnapshot, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.recoverPoisoned(); err != nil {
		return nil, err
	}
	if err := l.ensureOpen(); err != nil {
		return nil, err
	}
	if err := l.stripTorn(); err != nil {
		return nil, err
	}
	return openTrailSnapshot(l.dir, l.path)
}

// trailSnapshot is the open files of a rotation set, archives first, each
// with its size when it was opened.
type trailSnapshot struct {
	files []trailSnapshotFile
}

type trailSnapshotFile struct {
	*os.File
	size    int64
	archive bool
}

// openTrailSnapshot opens the rotation set in dir whose active file is path.
// It returns nil when the set has no file.
func openTrailSnapshot(dir *trailDir, path string) (_ *trailSnapshot, err error) {
	// The active file is looked at before it is opened: a pipe would block.
	if fi, err := dir.stat(path); err == nil && !fi.Mode().IsRegular() {
		return nil, &FileError{Path: path, Err: fmt.Errorf("%s is not a regular file", path)}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, &FileError{Path: path, Err: err}
	}
	paths, _, err := rotationSetFiles(dir, path)
	if err != nil || len(paths) == 0 {
		return nil, err
	}
	snap := &trailSnapshot{}
	defer func() {
		if err != nil {
			err = errors.Join(err, snap.Close())
		}
	}()
	for _, p := range paths {
		f, err := dir.open(p)
		if err != nil {
			return nil, &FileError{Path: p, Err: err}
		}
		file := trailSnapshotFile{File: f, archive: p != path}
		snap.files = append(snap.files, file)
		fi, err := f.Stat()
		if err != nil {
			return nil, &FileError{Path: p, Err: err}
		}
		snap.files[len(snap.files)-1].size = fi.Size()
	}
	return snap, nil
}

// Read implements trailhook.Trail.
func (s *trailSnapshot) Read() ([]byte, error) {
	var total int64
	for _, f := range s.files {
		total += f.size
	}
	out := make([]byte, 0, total)
	for _, f := range s.files {
		start := len(out)
		out = out[:start+int(f.size)]
		if _, err := io.ReadFull(f, out[start:]); err != nil {
			return nil, &FileError{Path: f.Name(), Err: fmt.Errorf("read up to offset %d: %w", f.size, err)}
		}
		if f.archive {
			out = out[:start+len(withoutClosingAnchor(out[start:]))]
		}
	}
	return out, nil
}

// withoutClosingAnchor returns archive without the chain-anchor that is its
// last record. An anchor further up is a record the next one chains over, and
// stays (see ChainFileLogger).
func withoutClosingAnchor(archive []byte) []byte {
	body := bytes.TrimRight(archive, "\n")
	last := bytes.LastIndexByte(body, '\n') + 1
	var ev AuditEvent
	if err := json.Unmarshal(body[last:], &ev); err != nil || !isChainAnchor(ev) {
		return archive
	}
	return archive[:last]
}

// Close implements trailhook.Trail.
func (s *trailSnapshot) Close() error {
	var errs []error
	for _, f := range s.files {
		if err := f.Close(); err != nil {
			errs = append(errs, &FileError{Path: f.Name(), Err: err})
		}
	}
	return errors.Join(errs...)
}
