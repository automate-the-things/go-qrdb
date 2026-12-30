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

//go:build etcdconformance

package versions

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/mod/modfile"
)

const commit = "0123456789abcdef0123456789abcdef01234567"

func entry(minor string) Entry {
	return Entry{Minor: "1." + minor, Kubernetes: "v1." + minor + ".2", Commit: commit, APIServer: "v0." + minor + ".2", EtcdClient: "v3.7.0"}
}

// The committed file must hold the rule, and the rule must refuse every way
// of breaking it.
func TestFile_ThreeNewestMinorsNoneBelow136(t *testing.T) {
	f, err := Load("../versions.json")
	if err != nil {
		t.Fatalf("the committed versions file: %v", err)
	}
	if len(f.Minors) != MaxMinors {
		t.Errorf("the committed versions file pins %v, want %d minors", f.Names(), MaxMinors)
	}

	with := func(edit func(*Entry)) []Entry {
		e := entry("37")
		edit(&e)
		return []Entry{entry("36"), e}
	}
	for name, tc := range map[string]struct {
		minors []Entry
		want   string
	}{
		"three consecutive":    {[]Entry{entry("36"), entry("37"), entry("38")}, ""},
		"upstream has one":     {[]Entry{entry("36")}, ""},
		"none":                 {nil, "0 minors"},
		"four":                 {[]Entry{entry("36"), entry("37"), entry("38"), entry("39")}, "4 minors"},
		"below 1.36":           {[]Entry{entry("35"), entry("36")}, "older than 1.36"},
		"a gap":                {[]Entry{entry("36"), entry("38")}, "consecutive"},
		"newest first":         {[]Entry{entry("37"), entry("36")}, "consecutive"},
		"a duplicate":          {[]Entry{entry("36"), entry("36")}, "consecutive"},
		"pre-release":          {with(func(e *Entry) { e.APIServer = "v0.37.0-rc.1" }), "not a stable v0 release"},
		"another minor's pin":  {with(func(e *Entry) { e.APIServer = "v0.38.2" }), "is of minor 1.38"},
		"another patch's tag":  {with(func(e *Entry) { e.Kubernetes = "v1.37.3" }), "not the release of apiserver"},
		"abbreviated commit":   {with(func(e *Entry) { e.Commit = commit[:12] }), "not a full commit hash"},
		"etcd client 2":        {with(func(e *Entry) { e.EtcdClient = "v2.3.8" }), "not a stable v3 release"},
		"etcd client is short": {with(func(e *Entry) { e.EtcdClient = "v3.7" }), "not a stable v3 release"},
	} {
		t.Run(name, func(t *testing.T) {
			data, err := json.Marshal(File{Minors: tc.minors})
			if err != nil {
				t.Fatal(err)
			}
			_, err = Parse(data)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("Parse = %v, want no error", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Parse = %v, want an error containing %q", err, tc.want)
			}
		})
	}
	if _, err := Parse([]byte(`{"minors": [], "extra": 1}`)); err == nil || !strings.Contains(err.Error(), "extra") {
		t.Errorf("Parse of an unknown field = %v, want it refused", err)
	}
}

// storageModfiles checks that the storage module in dir has, for every minor
// of f and for no other, a modfile requiring that minor's API server and etcd
// client, and that its go.mod is the newest minor's.
func storageModfiles(dir string, f File) error {
	var want []string
	for _, e := range f.Minors {
		name := filepath.Join(dir, "k8s", e.Minor+".mod")
		want = append(want, name, strings.TrimSuffix(name, "mod")+"sum")
		data, err := os.ReadFile(name)
		if err != nil {
			return fmt.Errorf("kubernetes %s has no modfile: %w", e.Minor, err)
		}
		mod, err := modfile.Parse(name, data, nil)
		if err != nil {
			return err
		}
		got := map[string]string{}
		for _, r := range mod.Require {
			got[r.Mod.Path] = r.Mod.Version
		}
		for path, version := range map[string]string{"k8s.io/apiserver": e.APIServer, "go.etcd.io/etcd/client/v3": e.EtcdClient} {
			if got[path] != version {
				return fmt.Errorf("%s requires %s %q, the versions file pins %s", name, path, got[path], version)
			}
		}
	}
	have, err := filepath.Glob(filepath.Join(dir, "k8s", "*"))
	if err != nil {
		return err
	}
	slices.Sort(want)
	if !slices.Equal(have, want) {
		return fmt.Errorf("the modfiles are %v, want %v", have, want)
	}
	newest := filepath.Join(dir, "k8s", f.Minors[len(f.Minors)-1].Minor)
	for _, ext := range []string{".mod", ".sum"} {
		a, err := os.ReadFile(newest + ext)
		if err != nil {
			return err
		}
		b, err := os.ReadFile(filepath.Join(dir, "go"+ext))
		if err != nil {
			return err
		}
		if !bytes.Equal(a, b) {
			return fmt.Errorf("go%s differs from the newest minor's %s", ext, newest+ext)
		}
	}
	return nil
}

func TestFile_EveryMinorHasAStorageModfile(t *testing.T) {
	const storage = "../storage"
	f, err := Load("../versions.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := storageModfiles(storage, f); err != nil {
		t.Fatal(err)
	}

	newest := f.Minors[len(f.Minors)-1]
	for name, tc := range map[string]struct {
		edit func(t *testing.T, dir string)
		want string
	}{
		"no modfile": {func(t *testing.T, dir string) {
			if err := os.Remove(filepath.Join(dir, "k8s", newest.Minor+".mod")); err != nil {
				t.Fatal(err)
			}
		}, "has no modfile"},
		"another API server": {func(t *testing.T, dir string) {
			rewrite(t, filepath.Join(dir, "k8s", newest.Minor+".mod"), "k8s.io/apiserver "+newest.APIServer, "k8s.io/apiserver v0.0.1")
		}, "requires k8s.io/apiserver"},
		"another etcd client": {func(t *testing.T, dir string) {
			rewrite(t, filepath.Join(dir, "k8s", newest.Minor+".mod"), "client/v3 "+newest.EtcdClient, "client/v3 v3.0.1")
		}, "requires go.etcd.io/etcd/client/v3"},
		"a dropped minor's modfile": {func(t *testing.T, dir string) {
			if err := os.WriteFile(filepath.Join(dir, "k8s", "1.35.mod"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}, "the modfiles are"},
		"go.mod behind the newest minor": {func(t *testing.T, dir string) {
			rewrite(t, filepath.Join(dir, "go.mod"), newest.APIServer, "v0.0.1")
		}, "go.mod differs"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.CopyFS(dir, os.DirFS(storage)); err != nil {
				t.Fatal(err)
			}
			tc.edit(t, dir)
			if err := storageModfiles(dir, f); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("storageModfiles = %v, want an error containing %q", err, tc.want)
			}
		})
	}
}

func rewrite(t *testing.T, path, from, to string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	edited := bytes.ReplaceAll(data, []byte(from), []byte(to))
	if bytes.Equal(edited, data) {
		t.Fatalf("%s does not contain %q", path, from)
	}
	if err := os.WriteFile(path, edited, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestNewest_FromModuleVersions(t *testing.T) {
	for name, tc := range map[string]struct {
		in, want []string
	}{
		"newest three, unsorted": {
			[]string{"v0.39.1", "v0.36.0", "v0.38.10", "v0.37.2", "v0.38.9"}, []string{"1.37", "1.38", "1.39"}},
		"numeric, not lexical": {
			[]string{"v0.98.0", "v0.99.0", "v0.100.0", "v0.101.0"}, []string{"1.99", "1.100", "1.101"}},
		"pre-releases dropped": {
			[]string{"v0.36.8", "v0.37.4", "v0.38.0-rc.1", "v0.39.0-alpha.0"}, []string{"1.36", "1.37"}},
		"below 1.36 dropped": {
			[]string{"v0.34.9", "v0.35.12", "v0.36.0"}, []string{"1.36"}},
		"not a v0 version": {
			[]string{"v1.40.0", "0.41.0", "v0.42", "", "v0.36.1"}, []string{"1.36"}},
		"nothing published": {nil, []string{}},
	} {
		t.Run(name, func(t *testing.T) {
			if got := Newest(tc.in); !slices.Equal(got, tc.want) {
				t.Errorf("Newest(%v) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}

	f := File{Minors: []Entry{entry("36"), entry("37")}}
	if err := f.Check([]string{"v0.36.9", "v0.37.0", "v0.38.0-rc.1"}); err != nil {
		t.Errorf("Check against the pinned minors = %v, want no error", err)
	}
	if err := f.Check([]string{"v0.36.9", "v0.37.0", "v0.38.0"}); err == nil {
		t.Error("Check passes although upstream released 1.38")
	}
	if err := f.Check(nil); err == nil {
		t.Error("Check passes against an empty version list")
	}
}
