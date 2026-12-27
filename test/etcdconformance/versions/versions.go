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

// Package versions holds the pinned Kubernetes minors the conformance run
// covers and the rule that selects them: the three newest stable minors, none
// older than 1.36.
package versions

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/mod/semver"
)

const (
	// MaxMinors is how many minors a run covers.
	MaxMinors = 3
	// OldestMinor is the oldest minor of Kubernetes 1.x a run may cover.
	OldestMinor = 36
)

var commitRE = regexp.MustCompile(`^[0-9a-f]{40}$`)

// Entry is one pinned Kubernetes minor.
type Entry struct {
	// Minor is the Kubernetes minor, "1.36".
	Minor string `json:"minor"`
	// Kubernetes is the pinned release tag, "v1.36.8", and Commit its commit.
	Kubernetes string `json:"kubernetes"`
	Commit     string `json:"commit"`
	// APIServer is that release's k8s.io/apiserver version, "v0.36.8".
	APIServer string `json:"apiserver"`
	// EtcdClient is the go.etcd.io/etcd/client/v3 version APIServer requires.
	EtcdClient string `json:"etcd_client"`
}

// File is versions.json: the pinned minors, oldest first.
type File struct {
	Minors []Entry `json:"minors"`
}

// Load reads and validates the versions file at path.
func Load(path string) (File, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return File{}, err
	}
	f, err := Parse(data)
	if err != nil {
		return File{}, fmt.Errorf("%s: %w", path, err)
	}
	return f, nil
}

// Parse decodes and validates a versions file. An unknown field is an error,
// and so is anything but white space after the JSON value.
func Parse(data []byte) (File, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var f File
	if err := dec.Decode(&f); err != nil {
		return File{}, err
	}
	if err := dec.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return File{}, errors.New("unexpected data after the JSON value")
	}
	if err := f.validate(); err != nil {
		return File{}, err
	}
	return f, nil
}

// Names returns the pinned minors, oldest first.
func (f File) Names() []string {
	names := make([]string, len(f.Minors))
	for i, e := range f.Minors {
		names[i] = e.Minor
	}
	return names
}

// Check fails unless the file pins exactly the minors Newest selects from
// moduleVersions, the published versions of k8s.io/apiserver, and every pin is
// one of those versions.
func (f File) Check(moduleVersions []string) error {
	want := Newest(moduleVersions)
	if got := f.Names(); !slices.Equal(got, want) {
		return fmt.Errorf("the versions file pins %v, but the newest stable minors are %v", got, want)
	}
	var errs []error
	for _, e := range f.Minors {
		if !slices.Contains(moduleVersions, e.APIServer) {
			errs = append(errs, fmt.Errorf("minor %s: apiserver %s is not a published version", e.Minor, e.APIServer))
		}
	}
	return errors.Join(errs...)
}

// validate holds the file to one to MaxMinors consecutive minors, none older
// than OldestMinor, each with pins that name the same release.
func (f File) validate() error {
	if n := len(f.Minors); n == 0 || n > MaxMinors {
		return fmt.Errorf("%d minors, want 1 to %d", n, MaxMinors)
	}
	var errs []error
	previous := 0
	for _, e := range f.Minors {
		minor, err := e.validate()
		if err != nil {
			errs = append(errs, fmt.Errorf("minor %q: %w", e.Minor, err))
			continue
		}
		if previous != 0 && minor != previous+1 {
			errs = append(errs, fmt.Errorf("minor 1.%d follows 1.%d: the minors must be consecutive, oldest first", minor, previous))
		}
		previous = minor
	}
	return errors.Join(errs...)
}

// validate checks the entry's pins and returns its minor number.
func (e Entry) validate() (int, error) {
	minor, ok := stableMinor(e.APIServer)
	if !ok {
		return 0, fmt.Errorf("apiserver %q is not a stable v0 release", e.APIServer)
	}
	release := strings.TrimPrefix(e.APIServer, "v0.")
	switch {
	case minor < OldestMinor:
		return 0, fmt.Errorf("older than 1.%d", OldestMinor)
	case e.Minor != minorName(minor):
		return 0, fmt.Errorf("apiserver %s is of minor %s", e.APIServer, minorName(minor))
	case e.Kubernetes != "v1."+release:
		return 0, fmt.Errorf("kubernetes %q is not the release of apiserver %s", e.Kubernetes, e.APIServer)
	case !commitRE.MatchString(e.Commit):
		return 0, fmt.Errorf("commit %q is not a full commit hash", e.Commit)
	case !isStable(e.EtcdClient) || semver.Major(e.EtcdClient) != "v3":
		return 0, fmt.Errorf("etcd_client %q is not a stable v3 release", e.EtcdClient)
	}
	return minor, nil
}

// Newest returns the newest MaxMinors stable Kubernetes minors, oldest first,
// among moduleVersions, the versions of k8s.io/apiserver. Pre-releases and
// minors older than OldestMinor do not count, so it returns fewer while
// upstream has fewer.
func Newest(moduleVersions []string) []string {
	var minors []int
	for _, v := range moduleVersions {
		if minor, ok := stableMinor(v); ok && minor >= OldestMinor {
			minors = append(minors, minor)
		}
	}
	slices.Sort(minors)
	minors = slices.Compact(minors)
	if len(minors) > MaxMinors {
		minors = minors[len(minors)-MaxMinors:]
	}
	names := make([]string, len(minors))
	for i, m := range minors {
		names[i] = minorName(m)
	}
	return names
}

// stableMinor returns N of a stable k8s.io/apiserver version v0.N.P.
func stableMinor(v string) (int, bool) {
	if !isStable(v) || semver.Major(v) != "v0" {
		return 0, false
	}
	minor, err := strconv.Atoi(strings.TrimPrefix(semver.MajorMinor(v), "v0."))
	return minor, err == nil
}

// isStable reports whether v is a full vX.Y.Z with no pre-release or build.
func isStable(v string) bool {
	return semver.IsValid(v) && semver.Canonical(v) == v && semver.Prerelease(v) == ""
}

func minorName(minor int) string { return "1." + strconv.Itoa(minor) }
