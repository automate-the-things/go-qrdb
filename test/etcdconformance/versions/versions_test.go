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
	"encoding/json"
	"slices"
	"strings"
	"testing"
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
	if err := f.Check([]string{"v0.36.2", "v0.36.9", "v0.37.0", "v0.37.2", "v0.38.0-rc.1"}); err != nil {
		t.Errorf("Check against the pinned minors = %v, want no error", err)
	}
	if err := f.Check([]string{"v0.36.2", "v0.37.2", "v0.38.0"}); err == nil || !strings.Contains(err.Error(), "1.38") {
		t.Errorf("Check although upstream released 1.38 = %v, want an error naming it", err)
	}
	if err := f.Check(nil); err == nil {
		t.Error("Check passes against an empty version list")
	}
}

// A pin is a release upstream published: a published minor does not vouch for
// a patch that does not exist.
func TestCheck_EveryPinIsPublished(t *testing.T) {
	f := File{Minors: []Entry{entry("36"), entry("37")}}
	for name, tc := range map[string]struct {
		published []string
		absent    []string
	}{
		"both published":     {[]string{"v0.36.2", "v0.37.2"}, nil},
		"one patch absent":   {[]string{"v0.36.2", "v0.37.1", "v0.37.3"}, []string{"v0.37.2"}},
		"only its candidate": {[]string{"v0.36.1", "v0.36.2-rc.0", "v0.37.2"}, []string{"v0.36.2"}},
		"both absent":        {[]string{"v0.36.20", "v0.37.20"}, []string{"v0.36.2", "v0.37.2"}},
	} {
		t.Run(name, func(t *testing.T) {
			err := f.Check(tc.published)
			if len(tc.absent) == 0 {
				if err != nil {
					t.Fatalf("Check = %v, want no error", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("Check passes, want %v refused", tc.absent)
			}
			for _, e := range f.Minors {
				want := slices.Contains(tc.absent, e.APIServer)
				if got := strings.Contains(err.Error(), "apiserver "+e.APIServer+" "); got != want {
					t.Errorf("Check = %v: names %s is %t, want %t", err, e.APIServer, got, want)
				}
			}
		})
	}
}

// The file is one JSON value: only white space may follow it.
func TestParse_NothingAfterTheValue(t *testing.T) {
	data, err := json.Marshal(File{Minors: []Entry{entry("36")}})
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		tail  string
		valid bool
	}{
		"nothing":         {"", true},
		"white space":     {" \t\r\n\n", true},
		"a second object": {"\n" + string(data), false},
		"an empty object": {"{}", false},
		"trailing junk":   {"\njunk", false},
		"a stray brace":   {"}", false},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(string(data) + tc.tail))
			if tc.valid {
				if err != nil {
					t.Fatalf("Parse = %v, want no error", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "after the JSON value") {
				t.Fatalf("Parse = %v, want the data after the value refused", err)
			}
		})
	}
}
