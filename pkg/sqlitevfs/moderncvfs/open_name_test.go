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

package moderncvfs

import "testing"

func TestOpenName_StripsOnlyTheFullPathnameSuffix(t *testing.T) {
	for full, want := range map[string]string{
		"db" + openSuffix + "7":                     "db",
		"db" + openSuffix + "1" + openSuffix + "42": "db" + openSuffix + "1",
		"db":                    "db",
		"db" + openSuffix + "x": "db" + openSuffix + "x",
	} {
		if got := openName(full); got != want {
			t.Errorf("openName(%q) = %q, want %q", full, got, want)
		}
	}
}
