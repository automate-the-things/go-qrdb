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

package protocol

import (
	"bytes"
	"errors"
	"testing"
)

// The marker is one trailing byte: without it a command has the bytes a
// release before the marker writes, so members of both kinds read it alike.
func TestTSMetricBounds_MarkerRoundTrip(t *testing.T) {
	tags := map[string]string{"host": "a"}
	for _, tc := range []struct {
		name   string
		encode func(marker ...bool) []byte
		decode func(payload []byte) (string, bool, error)
	}{
		{
			name: "delete without tags",
			encode: func(m ...bool) []byte {
				return mustEncode(EncodeTSDeleteSeries("disk", 1, 2, nil, m...))
			},
			decode: func(p []byte) (string, bool, error) {
				d, m, err := DecodeTSDeleteSeries(p)
				return d.Metric, m, err
			},
		},
		{
			name: "delete with a tag",
			encode: func(m ...bool) []byte {
				return mustEncode(EncodeTSDeleteSeries("disk", 1, 2, tags, m...))
			},
			decode: func(p []byte) (string, bool, error) {
				d, m, err := DecodeTSDeleteSeries(p)
				if err == nil && d.Tags["host"] != "a" {
					err = errors.New("tag host lost")
				}
				return d.Metric, m, err
			},
		},
		{
			name: "apply retention",
			encode: func(m ...bool) []byte {
				return mustEncode(EncodeTSApplyRetention("disk", 7, m...))
			},
			decode: func(p []byte) (string, bool, error) {
				d, m, err := DecodeTSApplyRetention(p)
				if err == nil && d.CutoffNs != 7 {
					err = errors.New("cutoff changed")
				}
				return d.Metric, m, err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plain, off, on := tc.encode(), tc.encode(false), tc.encode(true)
			if !bytes.Equal(plain, off) {
				t.Fatalf("false = %x, want the bytes without the argument, %x", off, plain)
			}
			if want := append(bytes.Clone(plain), 1); !bytes.Equal(on, want) {
				t.Fatalf("true = %x, want %x", on, want)
			}
			for _, enc := range []struct {
				cmd  []byte
				want bool
			}{{plain, false}, {on, true}} {
				metric, got, err := tc.decode(enc.cmd[1:])
				if err != nil {
					t.Fatalf("decode %x: %v", enc.cmd, err)
				}
				if metric != "disk" || got != enc.want {
					t.Fatalf("decode %x = %q, marker %v; want disk, %v", enc.cmd, metric, got, enc.want)
				}
			}
			for _, trailer := range [][]byte{{0}, {2}, {1, 1}} {
				metric, got, err := tc.decode(append(bytes.Clone(plain[1:]), trailer...))
				var ice *InvalidCommandError
				if !errors.As(err, &ice) {
					t.Fatalf("trailer %x: error = %v, want *InvalidCommandError", trailer, err)
				}
				if metric != "" || got {
					t.Fatalf("trailer %x: decoded %q, %v beside the error", trailer, metric, got)
				}
			}
		})
	}
}
