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

package transport

import (
	"errors"
	"strings"
	"testing"
)

// TestParseVectorIndexType_ServerNames proves every name a server reports,
// in either case, resolves to the SDK constant the protobuf transports return.
func TestParseVectorIndexType_ServerNames(t *testing.T) {
	for name, want := range map[string]VectorIndexType{
		"HNSW":     IndexHNSW,
		"FLAT":     IndexFlat,
		"IVF":      IndexIVFFlat,
		"IVF_FLAT": IndexIVFFlat,
		"hnsw":     IndexHNSW,
		"flat":     IndexFlat,
		"ivf_flat": IndexIVFFlat,
		"IVF_PQ":   IndexIVFPQ,
		"ivf_pq":   IndexIVFPQ,
	} {
		if got := ParseVectorIndexType(name); got != want {
			t.Errorf("ParseVectorIndexType(%q) = %q, want %q", name, got, want)
		}
	}
}

// TestParseVectorIndexType_UnknownPassesThrough proves a name the SDK does not
// know is reported as the server sent it, not replaced by a guess.
func TestParseVectorIndexType_UnknownPassesThrough(t *testing.T) {
	for _, name := range []string{"", "DISKANN", "lsh"} {
		if got := ParseVectorIndexType(name); got != VectorIndexType(name) {
			t.Errorf("ParseVectorIndexType(%q) = %q, want it unchanged", name, got)
		}
	}
}

// TestParseDistanceMetric_ServerNames proves every name a server reports, in
// either case, resolves to the SDK constant the protobuf transports return.
func TestParseDistanceMetric_ServerNames(t *testing.T) {
	for name, want := range map[string]DistanceMetric{
		"COSINE":      DistanceCosine,
		"EUCLIDEAN":   DistanceEuclidean,
		"L2":          DistanceEuclidean,
		"DOT_PRODUCT": DistanceDotProduct,
		"MANHATTAN":   DistanceManhattan,
		"cosine":      DistanceCosine,
		"l2":          DistanceEuclidean,
		"manhattan":   DistanceManhattan,
	} {
		got, err := ParseDistanceMetric(name)
		if err != nil {
			t.Fatalf("ParseDistanceMetric(%q): %v", name, err)
		}
		if got != want {
			t.Errorf("ParseDistanceMetric(%q) = %q, want %q", name, got, want)
		}
	}
}

// TestParseDistanceMetric_UnknownRefused proves a name the SDK does not know
// is refused with the typed error and never read as cosine.
func TestParseDistanceMetric_UnknownRefused(t *testing.T) {
	for _, name := range []string{"", "CHEBYSHEV", "hamming"} {
		got, err := ParseDistanceMetric(name)
		var unknown *UnknownDistanceMetricError
		if !errors.As(err, &unknown) {
			t.Fatalf("ParseDistanceMetric(%q) = %q, %v; want *UnknownDistanceMetricError", name, got, err)
		}
		if unknown.Metric != name || got != "" {
			t.Errorf("ParseDistanceMetric(%q) = %q, Metric %q; want empty and %q", name, got, unknown.Metric, name)
		}
		if !strings.Contains(err.Error(), "manhattan") {
			t.Errorf("error %q does not list the supported metrics", err)
		}
	}
}
