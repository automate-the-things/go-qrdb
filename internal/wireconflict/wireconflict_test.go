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

package wireconflict

import "testing"

func TestMetadataRoundTrip(t *testing.T) {
	const msg = "unique index system/system/member.Email: value already taken"
	if got := Message(Metadata(msg)); got != msg {
		t.Fatalf("Message(Metadata(%q)) = %q", msg, got)
	}
}

func TestMessageMissingKey(t *testing.T) {
	if got := Message(nil); got != "" {
		t.Fatalf("Message(nil) = %q; want empty", got)
	}
}
