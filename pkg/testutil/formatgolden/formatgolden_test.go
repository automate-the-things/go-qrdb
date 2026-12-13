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

package formatgolden

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fatalStop is the panic value fakeTB uses to stop a helper at Fatalf, the
// way the real testing.T stops the test goroutine.
type fatalStop struct{}

// fakeTB records what a helper reports instead of failing the real test.
type fakeTB struct {
	testing.TB
	fatal string
	logs  []string
}

func (f *fakeTB) Helper() {}

func (f *fakeTB) Fatalf(format string, args ...any) {
	f.fatal = fmt.Sprintf(format, args...)
	panic(fatalStop{})
}

func (f *fakeTB) Logf(format string, args ...any) {
	f.logs = append(f.logs, fmt.Sprintf(format, args...))
}

// run calls fn with a fresh fakeTB and returns it once fn returns or stops
// at Fatalf.
func run(t *testing.T, fn func(tb testing.TB)) *fakeTB {
	t.Helper()
	f := &fakeTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalStop); !ok {
					panic(r)
				}
			}
		}()
		fn(f)
	}()
	return f
}

func wantFatal(t *testing.T, f *fakeTB, parts ...string) {
	t.Helper()
	if f.fatal == "" {
		t.Fatalf("helper passed, want a failure containing %q", parts)
	}
	for _, p := range parts {
		if !strings.Contains(f.fatal, p) {
			t.Fatalf("failure %q does not contain %q", f.fatal, p)
		}
	}
}

func wantPass(t *testing.T, f *fakeTB) {
	t.Helper()
	if f.fatal != "" {
		t.Fatalf("helper failed: %s", f.fatal)
	}
}

// inTempDir runs the test from an empty directory, so testdata/ is its own.
func inTempDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Chdir(dir)
	return dir
}

func writeFixture(t *testing.T, name string, data []byte) {
	t.Helper()
	if err := os.MkdirAll("testdata", 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join("testdata", name), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

const advicePart = "needs a version bump (demo.version)"

func TestPath(t *testing.T) {
	if got, want := Path("demo", 7, "bin"), filepath.Join("testdata", "demo.v7.bin"); got != want {
		t.Fatalf("Path = %q, want %q", got, want)
	}
}

func TestAdvice_NamesFormatAndVersion(t *testing.T) {
	a := Advice("demo", "demo.version")
	for _, p := range []string{`format "demo" changed`, advicePart, "make format-fixtures", "testdata/demo.v<new>.*", "Never edit or overwrite"} {
		if !strings.Contains(a, p) {
			t.Fatalf("Advice %q does not contain %q", a, p)
		}
	}
}

func TestCurrent_MatchingFixturePasses(t *testing.T) {
	inTempDir(t)
	writeFixture(t, "demo.v1.bin", []byte("abc"))
	wantPass(t, run(t, func(tb testing.TB) { Current(tb, "demo", "demo.version", 1, "bin", []byte("abc")) }))
}

func TestCurrent_ChangedEncodingFails(t *testing.T) {
	inTempDir(t)
	writeFixture(t, "demo.v1.bin", []byte("abc"))
	f := run(t, func(tb testing.TB) { Current(tb, "demo", "demo.version", 1, "bin", []byte("abd")) })
	wantFatal(t, f, "encoder output differs from golden fixture testdata/demo.v1.bin (version 1)", advicePart)
}

func TestCurrent_MissingFixtureFails(t *testing.T) {
	inTempDir(t)
	t.Setenv(UpdateEnv, "")
	f := run(t, func(tb testing.TB) { Current(tb, "demo", "demo.version", 2, "bin", []byte("abc")) })
	wantFatal(t, f, "no golden fixture testdata/demo.v2.bin for the current version 2", advicePart)
	if _, err := os.Stat(Path("demo", 2, "bin")); !os.IsNotExist(err) {
		t.Fatalf("missing fixture was written without %s: %v", UpdateEnv, err)
	}
}

func TestCurrent_UpdateWritesMissingFixture(t *testing.T) {
	inTempDir(t)
	t.Setenv(UpdateEnv, "1")
	f := run(t, func(tb testing.TB) { Current(tb, "demo", "demo.version", 3, "bin", []byte("new")) })
	wantPass(t, f)
	got, err := os.ReadFile(Path("demo", 3, "bin"))
	if err != nil || string(got) != "new" {
		t.Fatalf("fixture = %q, %v; want %q", got, err, "new")
	}
	if len(f.logs) != 1 || !strings.Contains(f.logs[0], "wrote new golden fixture testdata/demo.v3.bin") {
		t.Fatalf("logs = %q", f.logs)
	}
}

// TestCurrent_UpdateWritesFixturePrivately checks a fixture Current writes
// reaches no other user: the file is not group or world accessible and its
// directory is not group writable or world accessible. Git records only the
// exec bit, so committed fixtures are unchanged by the narrower modes.
func TestCurrent_UpdateWritesFixturePrivately(t *testing.T) {
	inTempDir(t)
	t.Setenv(UpdateEnv, "1")
	wantPass(t, run(t, func(tb testing.TB) { Current(tb, "demo", "demo.version", 3, "d/bin", []byte("new")) }))
	path := Path("demo", 3, "d/bin")
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if mode := fi.Mode().Perm(); mode&0o077 != 0 {
		t.Errorf("fixture %s mode = %#o; want no group or world bits", path, mode)
	}
	di, err := os.Stat(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if mode := di.Mode().Perm(); mode&0o027 != 0 {
		t.Errorf("fixture directory %s mode = %#o; want no group write or world bits", filepath.Dir(path), mode)
	}
}

func TestCurrent_UpdateNeverOverwrites(t *testing.T) {
	inTempDir(t)
	t.Setenv(UpdateEnv, "1")
	writeFixture(t, "demo.v1.bin", []byte("old"))
	f := run(t, func(tb testing.TB) { Current(tb, "demo", "demo.version", 1, "bin", []byte("new")) })
	wantFatal(t, f, "encoder output differs", advicePart)
	got, err := os.ReadFile(Path("demo", 1, "bin"))
	if err != nil || string(got) != "old" {
		t.Fatalf("fixture = %q, %v; want it untouched", got, err)
	}
}

func TestCurrent_UnreadableFixtureFails(t *testing.T) {
	inTempDir(t)
	if err := os.MkdirAll(Path("demo", 1, "bin"), 0o750); err != nil {
		t.Fatal(err)
	}
	wantFatal(t, run(t, func(tb testing.TB) { Current(tb, "demo", "demo.version", 1, "bin", nil) }), "read testdata/demo.v1.bin")
}

func TestCurrent_UpdateWriteErrors(t *testing.T) {
	inTempDir(t)
	t.Setenv(UpdateEnv, "1")
	if err := os.MkdirAll("testdata", 0o750); err != nil {
		t.Fatal(err)
	}
	// A dangling link reads as missing, and writing through it fails.
	if err := os.Symlink(filepath.Join("absent", "target"), Path("demo", 1, "bin")); err != nil {
		t.Fatal(err)
	}
	wantFatal(t, run(t, func(tb testing.TB) { Current(tb, "demo", "demo.version", 1, "bin", nil) }), "write testdata/demo.v1.bin")

	// A dangling link in place of the fixture's directory cannot be created.
	if err := os.Symlink(filepath.Join("absent", "dir"), filepath.Join("testdata", "demo.v2.d")); err != nil {
		t.Fatal(err)
	}
	wantFatal(t, run(t, func(tb testing.TB) { Current(tb, "demo", "demo.version", 2, "d/bin", nil) }), "create testdata/demo.v2.d")
}

func TestValue(t *testing.T) {
	inTempDir(t)
	decode := func(b []byte) (string, error) {
		if bytes.HasPrefix(b, []byte("bad")) {
			return "", errors.New("bad input")
		}
		return strings.ToUpper(string(b)), nil
	}
	generate := func() string { return "generated" }

	var got string
	wantPass(t, run(t, func(tb testing.TB) { got = Value(tb, "demo", 1, "bin", decode, generate) }))
	if got != "generated" {
		t.Fatalf("Value without fixture = %q, want generated", got)
	}

	writeFixture(t, "demo.v1.bin", []byte("abc"))
	wantPass(t, run(t, func(tb testing.TB) { got = Value(tb, "demo", 1, "bin", decode, generate) }))
	if got != "ABC" {
		t.Fatalf("Value from fixture = %q, want ABC", got)
	}

	writeFixture(t, "demo.v2.bin", []byte("bad"))
	wantFatal(t, run(t, func(tb testing.TB) { Value(tb, "demo", 2, "bin", decode, generate) }),
		"current code cannot read golden fixture testdata/demo.v2.bin: bad input", `format "demo" changed`)

	if err := os.MkdirAll(Path("demo", 3, "bin"), 0o750); err != nil {
		t.Fatal(err)
	}
	wantFatal(t, run(t, func(tb testing.TB) { Value(tb, "demo", 3, "bin", decode, generate) }), "read testdata/demo.v3.bin")
}

func TestFixtures_SortedByVersion(t *testing.T) {
	inTempDir(t)
	writeFixture(t, "demo.v10.bin", []byte("ten"))
	writeFixture(t, "demo.v2.bin", []byte("two"))
	writeFixture(t, "demo.vX.bin", []byte("not a version"))
	writeFixture(t, "demo-other.v1.bin", []byte("other format"))
	var got []Fixture
	wantPass(t, run(t, func(tb testing.TB) { got = Fixtures(tb, "demo") }))
	if len(got) != 2 || got[0].Version != 2 || got[1].Version != 10 {
		t.Fatalf("Fixtures = %+v, want versions 2 and 10", got)
	}
	if got[0].Path != Path("demo", 2, "bin") || string(got[0].Data) != "two" || string(got[1].Data) != "ten" {
		t.Fatalf("Fixtures = %+v", got)
	}
}

func TestFixtures_Errors(t *testing.T) {
	inTempDir(t)
	wantFatal(t, run(t, func(tb testing.TB) { Fixtures(tb, "demo") }), "no golden fixtures testdata/demo.v*.* found")
	wantFatal(t, run(t, func(tb testing.TB) { Fixtures(tb, "bad[") }), "glob fixtures of bad[")

	writeFixture(t, "big.v99999999999999999999.bin", []byte("x"))
	wantFatal(t, run(t, func(tb testing.TB) { Fixtures(tb, "big") }), "fixture testdata/big.v99999999999999999999.bin: version")

	if err := os.MkdirAll(Path("dir", 1, "bin"), 0o750); err != nil {
		t.Fatal(err)
	}
	wantFatal(t, run(t, func(tb testing.TB) { Fixtures(tb, "dir") }), "read testdata/dir.v1.bin")
}

func TestDecodeFailed(t *testing.T) {
	fx := Fixture{Path: Path("demo", 4, "bin"), Version: 4}
	f := run(t, func(tb testing.TB) { DecodeFailed(tb, "demo", "demo.version", fx, errors.New("short record")) })
	wantFatal(t, f, "current code cannot read golden fixture testdata/demo.v4.bin (version 4): short record", advicePart)
}

func TestField(t *testing.T) {
	fx := Fixture{Path: Path("demo", 4, "bin"), Version: 4}
	wantPass(t, run(t, func(tb testing.TB) { Field(tb, "demo", "demo.version", fx, "size", uint32(7), 7) }))
	f := run(t, func(tb testing.TB) { Field(tb, "demo", "demo.version", fx, "size", 8, 7) })
	wantFatal(t, f, "golden fixture testdata/demo.v4.bin (version 4): decoded size = 8, want 7", advicePart)
}
