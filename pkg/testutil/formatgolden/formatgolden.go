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

// Package formatgolden checks versioned on-disk and replicated record formats
// against golden fixtures (SPEC row public-surface-stability: "golden fixtures
// of every versioned format read by new code").
//
// Each format keeps one fixture per version, named <format>.v<version>.<ext>
// in its package's testdata/ directory. A format's golden test
//
//   - re-encodes the fixture's values with the current encoder and compares
//     the bytes to the fixture of the current version (Current), and
//   - decodes every checked-in fixture of the format, old versions included
//     (Fixtures), because an upgraded node must still read what an older one
//     wrote.
//
// A fixture is written only when it does not exist yet and the environment
// sets UpdateEnv=1 (make format-fixtures): a version bump names a new file and
// so writes a new fixture; an existing fixture is never overwritten.
package formatgolden

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"testing"
)

// UpdateEnv is the environment variable that lets Current write a fixture
// that does not exist yet.
const UpdateEnv = "QRDB_WRITE_FORMAT_FIXTURES"

// Fixture is one checked-in fixture of a format.
type Fixture struct {
	// Path is the fixture file, relative to the test's package directory.
	Path string
	// Version is the version parsed from the file name.
	Version uint64
	// Data is the fixture's bytes.
	Data []byte
}

// Path returns the fixture path of format at version, with extension ext
// ("bin" or "json").
func Path(format string, version uint64, ext string) string {
	return filepath.Join("testdata", fmt.Sprintf("%s.v%d.%s", format, version, ext))
}

// Advice is the text every failure carries: what a developer must do when a
// format's bytes change.
func Advice(format, versionConst string) string {
	return fmt.Sprintf("format %q changed. A changed on-disk or replicated format needs a version bump (%s) "+
		"plus a new fixture: bump the version, then run `make format-fixtures` to write "+
		"testdata/%s.v<new>.*; keep every old fixture, because an upgraded node must still read it "+
		"(the decode of each old fixture must keep passing). Never edit or overwrite an existing fixture.",
		format, versionConst, format)
}

// Current compares got, the current encoder's output at version, to the
// format's fixture of that version. When the fixture is missing it is written
// if UpdateEnv=1, and the test fails otherwise.
func Current(t testing.TB, format, versionConst string, version uint64, ext string, got []byte) {
	t.Helper()
	path := Path(format, version, ext)
	want, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		if os.Getenv(UpdateEnv) != "1" {
			t.Fatalf("no golden fixture %s for the current version %d.\n%s", path, version, Advice(format, versionConst))
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("create %s: %v", filepath.Dir(path), err)
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
		t.Logf("wrote new golden fixture %s", path)
		return
	}
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("encoder output differs from golden fixture %s (version %d).\n%s\nwant:\n%sgot:\n%s",
			path, version, Advice(format, versionConst), hex.Dump(want), hex.Dump(got))
	}
}

// Value returns the value a format's golden test encodes, for formats whose
// writer draws random content (identifiers, nonces, keys): the value decoded
// from the current version's fixture when it exists, so Current then proves
// that decoding and re-encoding reproduces the fixture byte for byte, and
// generate() only when that fixture is still to be written.
func Value[T any](t testing.TB, format string, version uint64, ext string, decode func([]byte) (T, error), generate func() T) T {
	t.Helper()
	data, err := os.ReadFile(Path(format, version, ext))
	if os.IsNotExist(err) {
		return generate()
	}
	if err != nil {
		t.Fatalf("read %s: %v", Path(format, version, ext), err)
	}
	v, err := decode(data)
	if err != nil {
		t.Fatalf("current code cannot read golden fixture %s: %v\n%s", Path(format, version, ext), err, Advice(format, "the format's version constant"))
	}
	return v
}

// Fixtures returns every checked-in fixture of format, oldest version first.
// It fails the test when there is none.
func Fixtures(t testing.TB, format string) []Fixture {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("testdata", format+".v*.*"))
	if err != nil {
		t.Fatalf("glob fixtures of %s: %v", format, err)
	}
	re := regexp.MustCompile(`^` + regexp.QuoteMeta(format) + `\.v([0-9]+)\.[a-z]+$`)
	var out []Fixture
	for _, p := range paths {
		m := re.FindStringSubmatch(filepath.Base(p))
		if m == nil {
			continue
		}
		v, err := strconv.ParseUint(m[1], 10, 64)
		if err != nil {
			t.Fatalf("fixture %s: version: %v", p, err)
		}
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		out = append(out, Fixture{Path: p, Version: v, Data: data})
	}
	if len(out) == 0 {
		t.Fatalf("no golden fixtures testdata/%s.v*.* found", format)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	return out
}

// DecodeFailed fails the test for a fixture current code no longer reads.
func DecodeFailed(t testing.TB, format, versionConst string, f Fixture, err error) {
	t.Helper()
	t.Fatalf("current code cannot read golden fixture %s (version %d): %v\n%s", f.Path, f.Version, err, Advice(format, versionConst))
}

// Field fails the test when a decoded field of a fixture differs from the
// value the fixture was written with.
func Field(t testing.TB, format, versionConst string, f Fixture, field string, got, want any) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("golden fixture %s (version %d): decoded %s = %v, want %v\n%s", f.Path, f.Version, field, got, want, Advice(format, versionConst))
	}
}
