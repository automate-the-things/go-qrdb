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
	"runtime/debug"
	"slices"
	"testing"
)

// withBuildSettings makes the running binary's build information carry
// exactly settings.
func withBuildSettings(t *testing.T, settings ...debug.BuildSetting) {
	t.Helper()
	old := readBuildInfo
	readBuildInfo = func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{Settings: settings}, true
	}
	t.Cleanup(func() { readBuildInfo = old })
}

func TestBuildTags_FromTheBuildInformation(t *testing.T) {
	want := []string{"codec_json", "qrdb_vlog", "raft"}
	cases := []struct {
		name, recorded string
	}{
		{"comma separated", "raft,codec_json,qrdb_vlog"},
		{"space separated", "raft codec_json qrdb_vlog"},
		{"mixed with empty entries", " raft, codec_json,,qrdb_vlog "},
		{"a tag given twice", "raft,codec_json,raft,qrdb_vlog"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			withBuildSettings(t,
				debug.BuildSetting{Key: "-compiler", Value: "gc"},
				debug.BuildSetting{Key: "-tags", Value: tc.recorded},
				debug.BuildSetting{Key: "CGO_ENABLED", Value: "0"},
			)
			if got := BuildTags(); !slices.Equal(got, want) {
				t.Errorf("BuildTags() = %q, want %q", got, want)
			}
		})
	}
}

func TestBuildTags_NoTagIsEmpty(t *testing.T) {
	cases := []struct {
		name     string
		settings []debug.BuildSetting
	}{
		{"no tags setting", []debug.BuildSetting{{Key: "-compiler", Value: "gc"}}},
		{"empty tags setting", []debug.BuildSetting{{Key: "-tags", Value: ""}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			withBuildSettings(t, tc.settings...)
			if got := BuildTags(); len(got) != 0 {
				t.Errorf("BuildTags() = %q, want none", got)
			}
		})
	}
}

func TestBuildTags_NoBuildInformationIsEmpty(t *testing.T) {
	old := readBuildInfo
	readBuildInfo = func() (*debug.BuildInfo, bool) { return nil, false }
	t.Cleanup(func() { readBuildInfo = old })
	if got := BuildTags(); len(got) != 0 {
		t.Errorf("BuildTags() = %q, want none", got)
	}
}
