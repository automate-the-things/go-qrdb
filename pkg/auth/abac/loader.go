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

package abac

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// LoadDir loads and validates every policy document from the YAML files
// (*.yaml, *.yml) directly inside dir. Sub-directories are not descended
// into. Each file may contain multiple policy documents separated by
// "---". Files are read in lexical order so load results are
// deterministic. An unreadable directory, an unparsable file, or an
// invalid policy fails the whole load (fail closed).
func LoadDir(dir string) ([]*Policy, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, &PolicyDirError{Dir: dir, Err: err}
	}

	var policies []*Policy
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		ext := strings.ToLower(filepath.Ext(entry.Name()))
		if ext != ".yaml" && ext != ".yml" {
			continue
		}
		filePolicies, err := LoadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		policies = append(policies, filePolicies...)
	}
	return policies, nil
}

// LoadFile loads and validates the policy documents contained in a single
// YAML file. The file may contain multiple documents separated by "---";
// empty documents are skipped.
func LoadFile(path string) ([]*Policy, error) {
	f, err := os.Open(path) // #nosec G304 -- path is operator-configured policy dir content
	if err != nil {
		return nil, &PolicyFileError{Path: path, Err: err}
	}
	defer func() { _ = f.Close() }()

	var policies []*Policy
	dec := yaml.NewDecoder(f)
	for {
		var doc yaml.Node
		if err := dec.Decode(&doc); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, &PolicyFileError{Path: path, Err: err}
		}
		// Skip empty documents (e.g. a trailing "---"). A document with any
		// content, even only unknown keys, must pass Validate.
		if len(doc.Content) == 1 && doc.Content[0].ShortTag() == "!!null" {
			continue
		}
		var policy Policy
		if err := doc.Decode(&policy); err != nil {
			return nil, &PolicyFileError{Path: path, Err: err}
		}
		if err := policy.Validate(); err != nil {
			return nil, &PolicyFileError{Path: path, Err: err}
		}
		policies = append(policies, &policy)
	}
	return policies, nil
}
