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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

// listedModule is the part of one `go list -m -u -versions -json` entry
// deps-check reads.
type listedModule struct {
	Path    string
	Version string
	// Versions is every published version, in semantic-version order, with
	// retracted versions left out.
	Versions []string
	// Update is the go command's own "latest release" answer: set only when
	// it is newer than Version.
	Update *moduleUpdate
	// Time is when Version was published; zero when the go command does
	// not print it.
	Time  time.Time
	Error *struct{ Err string }
}

// moduleUpdate is the go command's latest release. Time is when it was
// released; it is zero when the go command does not print it.
type moduleUpdate struct {
	Version string
	Time    time.Time
}

// moduleSource answers the questions deps-check asks the go command.
type moduleSource interface {
	GoProxy(dir string) (string, error)
	List(dir string, modules []string) (map[string]listedModule, error)
	// Released is when path@version was published; zero when unknown.
	Released(dir, path, version string) (time.Time, error)
}

// goCommand is the moduleSource that runs the go command.
type goCommand struct {
	path string
}

func (g goCommand) GoProxy(dir string) (string, error) {
	out, err := g.run(dir, "env", "GOPROXY")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

// List runs `go list -m -u -versions -json -e`. -e keeps a failed lookup
// in that module's Error field instead of ending the whole listing.
func (g goCommand) List(dir string, modules []string) (map[string]listedModule, error) {
	out, err := g.run(dir, append([]string{"list", "-m", "-u", "-versions", "-json", "-e"}, modules...)...)
	if err != nil {
		return nil, err
	}
	return decodeList(dir, bytes.NewReader(out))
}

// Released runs `go list -m -json -e path@version` for the publication time
// of a version the listing's Update does not describe (a first-party
// prerelease newer than the latest release, or a replace's latest tag).
func (g goCommand) Released(dir, path, version string) (time.Time, error) {
	out, err := g.run(dir, "list", "-m", "-json", "-e", path+"@"+version)
	if err != nil {
		return time.Time{}, err
	}
	listing, err := decodeList(dir, bytes.NewReader(out))
	if err != nil {
		return time.Time{}, err
	}
	return releasedIn(listing, path, version)
}

// releasedIn reads path@version's publication time out of a listing.
func releasedIn(listing map[string]listedModule, path, version string) (time.Time, error) {
	mod, ok := listing[path]
	switch {
	case !ok || mod.Version != version:
		return time.Time{}, &LookupError{Module: path, Reason: "go list returned no entry for " + path + "@" + version}
	case mod.Error != nil:
		return time.Time{}, &LookupError{Module: path, Reason: mod.Error.Err}
	}
	return mod.Time, nil
}

func (g goCommand) run(dir string, args ...string) ([]byte, error) {
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(context.Background(), g.path, args...) //#nosec G204 -- the go command comes from the Makefile, the arguments from the go.mod under check
	cmd.Dir = dir
	cmd.Env = goEnv()
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, &GoCommandError{Dir: dir, Args: args, Stderr: stderr.String(), Err: err}
	}
	return stdout.Bytes(), nil
}

// goEnv is the environment of every go command the checker runs, and of
// govulncheck: the caller's, with GOWORK=off appended so it wins. The
// checker judges each go.mod on its own; a go.work above it would select
// its other modules' versions and hide an outdated requirement.
func goEnv() []string {
	return append(os.Environ(), "GOWORK=off")
}

// decodeList decodes the stream of JSON objects `go list -json` prints,
// keyed by module path.
func decodeList(dir string, r io.Reader) (map[string]listedModule, error) {
	modules := make(map[string]listedModule)
	dec := json.NewDecoder(r)
	for {
		var m listedModule
		err := dec.Decode(&m)
		if errors.Is(err, io.EOF) {
			return modules, nil
		}
		if err != nil {
			return nil, &ListOutputError{Dir: dir, Err: err}
		}
		modules[m.Path] = m
	}
}

// proxyDisabled reports whether a GOPROXY value disables every lookup. Only
// "off" as the first entry does; "off" later in the list is a fallback.
func proxyDisabled(goproxy string) bool {
	entries := strings.FieldsFunc(goproxy, func(r rune) bool { return r == ',' || r == '|' })
	return len(entries) > 0 && strings.TrimSpace(entries[0]) == "off"
}

// Get runs `go get path@version` in dir: the bump of one requirement.
func (g goCommand) Get(dir, pathAtVersion string) error {
	_, err := g.run(dir, "get", pathAtVersion)
	return err
}

// Tidy runs `go mod tidy` in dir after a bump.
func (g goCommand) Tidy(dir string) error {
	_, err := g.run(dir, "mod", "tidy")
	return err
}

// moduleEditor is what -bump asks the go command to do.
type moduleEditor interface {
	Get(dir, pathAtVersion string) error
	Tidy(dir string) error
}
