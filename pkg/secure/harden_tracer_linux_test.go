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

//go:build linux

package secure

import (
	"errors"
	"testing"
)

// TestParseTracerPID covers every shape the status file can take. A missing or
// malformed line is an error, never "not traced".
func TestParseTracerPID(t *testing.T) {
	cases := []struct {
		name   string
		status string
		want   int
		isErr  bool
	}{
		{name: "not traced", status: "Name:\tqrdbd\nTracerPid:\t0\nUid:\t1000\n", want: 0},
		{name: "traced", status: "Name:\tqrdbd\nTracerPid:\t4242\n", want: 4242},
		{name: "spaces", status: "TracerPid:   17  \n", want: 17},
		{name: "missing line", status: "Name:\tqrdbd\nUid:\t1000\n", isErr: true},
		{name: "not a number", status: "TracerPid:\tabc\n", isErr: true},
		{name: "negative", status: "TracerPid:\t-1\n", isErr: true},
		{name: "empty", status: "", isErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseTracerPID([]byte(tc.status))
			if tc.isErr {
				if !errors.Is(err, errNoTracerPID) {
					t.Fatalf("parseTracerPID = %d, %v; want errNoTracerPID", got, err)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("parseTracerPID = %d, %v; want %d, nil", got, err, tc.want)
			}
		})
	}
}

// TestTracerPID_ReadsThisProcess reads the real status file of the test
// process, which no test harness traces.
func TestTracerPID_ReadsThisProcess(t *testing.T) {
	pid, err := tracerPID()
	if err != nil {
		t.Fatalf("tracerPID: %v", err)
	}
	if pid != 0 {
		t.Fatalf("the test process reports TracerPid %d; it must be run untraced", pid)
	}
}
