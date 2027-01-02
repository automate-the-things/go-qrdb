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

//go:build webui && codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package server

import "testing"

// TestWithBundledWebUI: the bundled web UI stores the handler and opts the
// REST server into public bootstrap routes; WithWebUI alone does not.
func TestWithBundledWebUI(t *testing.T) {
	t.Parallel()
	ui := &stubWebUI{}
	var opts serverOptions
	WithBundledWebUI(ui)(&opts)
	if opts.webUI != ui || !opts.webUIPublic {
		t.Errorf("WithBundledWebUI stored webUI=%v public=%v, want the handler and public", opts.webUI, opts.webUIPublic)
	}
	var plain serverOptions
	WithWebUI(ui)(&plain)
	if plain.webUIPublic {
		t.Error("WithWebUI made the web UI bootstrap public")
	}
	// Options apply in order: a later WithWebUI replaces the bundled handler
	// and must not inherit its public bootstrap.
	other := &stubWebUI{}
	var replaced serverOptions
	WithBundledWebUI(ui)(&replaced)
	WithWebUI(other)(&replaced)
	if replaced.webUI != other || replaced.webUIPublic {
		t.Errorf("WithBundledWebUI then WithWebUI stored webUI=%v public=%v, want the replacement and not public", replaced.webUI, replaced.webUIPublic)
	}
}

// TestRESTBootstrapOptions: only the bundled web UI adds the REST option that
// makes the page public; a handler WithWebUI set, and no handler, add none.
func TestRESTBootstrapOptions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		opts []ServerOption
		want int
	}{
		{"no web UI", nil, 0},
		{"WithWebUI", []ServerOption{WithWebUI(&stubWebUI{})}, 0},
		{"WithBundledWebUI", []ServerOption{WithBundledWebUI(&stubWebUI{})}, 1},
		{"replaced by WithWebUI", []ServerOption{WithBundledWebUI(&stubWebUI{}), WithWebUI(&stubWebUI{})}, 0},
	} {
		var o serverOptions
		for _, opt := range tc.opts {
			opt(&o)
		}
		if got := len(restBootstrapOptions(&o)); got != tc.want {
			t.Errorf("%s: %d REST options, want %d", tc.name, got, tc.want)
		}
	}
}
