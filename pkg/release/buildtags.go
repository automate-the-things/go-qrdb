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

package release

import (
	"slices"
	"strings"
)

// BuildTags returns the build tags the running binary was built with, sorted
// and each once. It reads the -tags setting Go records in the binary, so no
// build step has to stamp it. It is empty for a binary built without tags and
// for one that carries no build information.
func BuildTags() []string {
	bi, ok := readBuildInfo()
	if !ok || bi == nil {
		return nil
	}
	for _, setting := range bi.Settings {
		if setting.Key != "-tags" {
			continue
		}
		tags := strings.FieldsFunc(setting.Value, func(r rune) bool { return r == ',' || r == ' ' })
		slices.Sort(tags)
		return slices.Compact(tags)
	}
	return nil
}
