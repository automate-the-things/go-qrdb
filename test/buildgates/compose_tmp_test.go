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

package buildgates

import (
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// composeFile is the compose file the CI image's services run under.
const composeFile = "build/docker/devcontainer/compose.yaml"

// composeTmpService is the part of a compose service the /tmp rule reads.
// Volume entries are decoded as nodes because compose accepts both the short
// string form and the long mapping form.
type composeTmpService struct {
	ReadOnly bool        `yaml:"read_only"`
	Tmpfs    []string    `yaml:"tmpfs"`
	Volumes  []yaml.Node `yaml:"volumes"`
}

// composeTmpDefects reports every service in a compose document whose /tmp is
// a tmpfs, or which has a read-only root filesystem and no anonymous volume at
// /tmp. /tmp holds HOME, go's $WORK, the test binaries and every t.TempDir: a
// size-capped tmpfs fills under a parallel cluster selection (run 54973: about
// 400 MB per three-node cluster, a 64 MiB preallocated WAL segment per node)
// and its pages count against the container's memory limit. An anonymous
// volume is on the daemon's disk, as /tmp is on a host, and is removed with
// the container by `run --rm` and `down --volumes`.
func composeTmpDefects(raw []byte) ([]string, error) {
	var doc struct {
		Services map[string]composeTmpService `yaml:"services"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	var defects []string
	for name, svc := range doc.Services {
		for _, m := range svc.Tmpfs {
			if target, _, _ := strings.Cut(m, ":"); target == "/tmp" {
				defects = append(defects, name+": /tmp is a tmpfs ("+m+")")
			}
		}
		if svc.ReadOnly && !hasAnonymousTmpVolume(svc.Volumes) {
			defects = append(defects, name+": read-only root filesystem and no anonymous volume at /tmp")
		}
	}
	sort.Strings(defects)
	return defects, nil
}

// hasAnonymousTmpVolume reports whether volumes mounts an anonymous volume at
// /tmp: the short form "/tmp", or the long form with type volume, target /tmp
// and no source.
func hasAnonymousTmpVolume(volumes []yaml.Node) bool {
	for _, v := range volumes {
		switch v.Kind {
		case yaml.ScalarNode:
			if v.Value == "/tmp" {
				return true
			}
		case yaml.MappingNode:
			var long struct {
				Type   string `yaml:"type"`
				Source string `yaml:"source"`
				Target string `yaml:"target"`
			}
			if err := v.Decode(&long); err == nil &&
				long.Type == "volume" && long.Source == "" && long.Target == "/tmp" {
				return true
			}
		}
	}
	return false
}

func TestComposeTmpIsOnDisk(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), composeFile))
	if err != nil {
		t.Fatalf("read %s: %v", composeFile, err)
	}
	defects, err := composeTmpDefects(raw)
	if err != nil {
		t.Fatalf("parse %s: %v", composeFile, err)
	}
	for _, d := range defects {
		t.Errorf("%s: %s", composeFile, d)
	}
}

// composeGocacheNoCopy reports why service's /gocache mount in a compose file
// would not start as a copy of the image's /gocache, or "" when it does. The
// integration stage warms the image's /gocache (#2314), and a fresh project's
// named volume copies it up only without nocopy, so the mount must be a named
// volume in the long form that states `nocopy: false`: a short form, or a long
// form without the line, leaves the next edit one word from an empty cache.
func composeGocacheNoCopy(raw []byte, service string) (string, error) {
	var doc struct {
		Services map[string]struct {
			Volumes []yaml.Node `yaml:"volumes"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return "", err
	}
	for _, v := range doc.Services[service].Volumes {
		switch v.Kind {
		case yaml.ScalarNode:
			parts := strings.Split(v.Value, ":")
			if len(parts) >= 2 && parts[1] == "/gocache" {
				return "the /gocache mount " + strconv.Quote(v.Value) + " is the short form; use a named volume in the long form with `nocopy: false`", nil
			}
		case yaml.MappingNode:
			var long struct {
				Type   string `yaml:"type"`
				Source string `yaml:"source"`
				Target string `yaml:"target"`
				Volume struct {
					NoCopy *bool `yaml:"nocopy"`
				} `yaml:"volume"`
			}
			if err := v.Decode(&long); err != nil {
				return "", err
			}
			if long.Target != "/gocache" {
				continue
			}
			switch {
			case long.Type != "volume" || long.Source == "":
				return "the /gocache mount is type " + strconv.Quote(long.Type) + ", not a named volume: it cannot start as the image's /gocache", nil
			case long.Volume.NoCopy == nil:
				return "the /gocache volume does not state `nocopy: false`", nil
			case *long.Volume.NoCopy:
				return "the /gocache volume sets `nocopy: true`: a fresh volume starts empty, not as the image's warmed /gocache", nil
			}
			return "", nil
		}
	}
	return "service " + strconv.Quote(service) + " mounts nothing at /gocache", nil
}

// TestComposeGocacheCopiesUp holds compose.yaml's integration service to a
// /gocache volume that copies up the image's warmed cache (#2314).
func TestComposeGocacheCopiesUp(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), composeFile))
	if err != nil {
		t.Fatalf("read %s: %v", composeFile, err)
	}
	defect, err := composeGocacheNoCopy(raw, integrationStage)
	if err != nil {
		t.Fatalf("parse %s: %v", composeFile, err)
	}
	if defect != "" {
		t.Errorf("%s: service %s: %s", composeFile, integrationStage, defect)
	}
}

func TestComposeGocacheNoCopyFixtures(t *testing.T) {
	const long = "services:\n  integration:\n    volumes:\n      - type: volume\n        source: gocache\n        target: /gocache\n"
	cases := []struct {
		name, doc string
		want      string
	}{
		{"long form, nocopy false", long + "        volume:\n          nocopy: false\n", ""},
		{"long form, nocopy true", long + "        volume:\n          nocopy: true\n", "sets `nocopy: true`"},
		{"long form, nocopy dropped", long, "does not state `nocopy: false`"},
		{"short form", "services:\n  integration:\n    volumes: [/tmp, gocache:/gocache]\n", "short form"},
		{"short nocopy", "services:\n  integration:\n    volumes: [gocache:/gocache:nocopy]\n", "short form"},
		{"tmpfs", "services:\n  integration:\n    volumes:\n      - type: tmpfs\n        target: /gocache\n", "not a named volume"},
		{"bind mount", "services:\n  integration:\n    volumes:\n      - type: bind\n        source: ./cache\n        target: /gocache\n", "not a named volume"},
		{"no mount", "services:\n  integration:\n    volumes: [/tmp]\n", "mounts nothing at /gocache"},
	}
	for _, c := range cases {
		got, err := composeGocacheNoCopy([]byte(c.doc), "integration")
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: defect %q, want one containing %q", c.name, got, c.want)
		}
	}
}

func TestComposeTmpDefectsFixtures(t *testing.T) {
	cases := map[string]struct {
		doc  string
		want int
	}{
		"anonymous short form": {doc: `
services:
  it:
    read_only: true
    volumes: [/tmp, cache:/gocache]
`},
		"anonymous long form": {doc: `
services:
  it:
    read_only: true
    volumes:
      - type: volume
        target: /tmp
`},
		"merged posture": {doc: `
x-posture: &posture
  read_only: true
services:
  it:
    <<: *posture
    volumes: [/tmp]
`},
		"tmpfs": {doc: `
services:
  it:
    read_only: true
    tmpfs: [/tmp:rw,exec,size=3g]
`, want: 2},
		"tmpfs beside the volume": {doc: `
services:
  it:
    read_only: true
    tmpfs: [/tmp:size=3g]
    volumes: [/tmp]
`, want: 1},
		"named volume persists across runs": {doc: `
services:
  it:
    read_only: true
    volumes: [scratch:/tmp]
`, want: 1},
		"merged read-only without /tmp": {doc: `
x-posture: &posture
  read_only: true
services:
  it:
    <<: *posture
`, want: 1},
		"writable root needs no volume": {doc: `
services:
  it:
    image: x
`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			defects, err := composeTmpDefects([]byte(tc.doc))
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if len(defects) != tc.want {
				t.Fatalf("got %d defects %v, want %d", len(defects), defects, tc.want)
			}
		})
	}
}
