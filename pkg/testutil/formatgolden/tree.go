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

package formatgolden

import (
	"archive/tar"
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"sort"
	"time"
)

// Entry is one named object of a multi-object fixture: a file of a data
// directory (Name is its slash-separated path below the directory) or an
// object of an object store (Name is the object name).
type Entry struct {
	Name string
	Data []byte
}

// PackEntries returns entries as a tar archive that depends on nothing but
// the names and bytes: entries sorted by name, ustar headers with a fixed
// mode, owner and time. It is the fixture form of a format whose unit is a
// set of objects rather than one record.
func PackEntries(entries []Entry) ([]byte, error) {
	sorted := append([]Entry(nil), entries...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range sorted {
		hdr := &tar.Header{
			Typeflag: tar.TypeReg,
			Name:     e.Name,
			Mode:     0o600,
			Size:     int64(len(e.Data)),
			ModTime:  time.Unix(0, 0).UTC(),
			Format:   tar.FormatUSTAR,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return nil, fmt.Errorf("entry %s: %w", e.Name, err)
		}
		if _, err := tw.Write(e.Data); err != nil {
			return nil, fmt.Errorf("entry %s: %w", e.Name, err)
		}
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// UnpackEntries reads an archive PackEntries wrote, in archive order.
func UnpackEntries(data []byte) ([]Entry, error) {
	tr := tar.NewReader(bytes.NewReader(data))
	var out []Entry
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		if hdr.Typeflag != tar.TypeReg {
			return nil, fmt.Errorf("entry %s: not a regular file", hdr.Name)
		}
		if hdr.Size > int64(len(data)) {
			return nil, fmt.Errorf("entry %s: %d bytes in an archive of %d", hdr.Name, hdr.Size, len(data))
		}
		body := make([]byte, hdr.Size)
		if _, err := io.ReadFull(tr, body); err != nil {
			return nil, fmt.Errorf("entry %s: %w", hdr.Name, err)
		}
		out = append(out, Entry{Name: hdr.Name, Data: body})
	}
}

// PackDir returns every regular file below dir as an archive (see
// PackEntries), leaving out the files skip names (by slash-separated path
// relative to dir).
func PackDir(dir string, skip func(name string) bool) ([]byte, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	var entries []Entry
	err = fs.WalkDir(root.FS(), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if skip != nil && skip(name) {
			return nil
		}
		data, err := root.ReadFile(name)
		if err != nil {
			return err
		}
		entries = append(entries, Entry{Name: name, Data: data})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return PackEntries(entries)
}

// UnpackDir writes an archive PackEntries wrote into dir, creating parent
// directories owner-only. Every write goes through an os.Root on dir, so an
// entry cannot land outside it.
func UnpackDir(data []byte, dir string) error {
	entries, err := UnpackEntries(data)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	for _, e := range entries {
		if parent := path.Dir(e.Name); parent != "." {
			if err := root.MkdirAll(parent, 0o700); err != nil {
				return fmt.Errorf("entry %s: %w", e.Name, err)
			}
		}
		if err := root.WriteFile(e.Name, e.Data, 0o600); err != nil {
			return fmt.Errorf("entry %s: %w", e.Name, err)
		}
	}
	return nil
}
