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

package replicaforward

import (
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestRefusal_LeaderTransferTimeoutRoundTrips(t *testing.T) {
	want := &service.LeaderTransferTimeoutError{ShardID: 7, FromReplicaID: 1, ToReplicaID: 3, Timeout: 5 * time.Second}

	// Wrapped, as a transport handler may receive it.
	reason, md, ok := Refusal(fmt.Errorf("transfer: %w", want))
	if !ok || reason != ReasonLeaderTransferTimeout {
		t.Fatalf("Refusal = (%q, ok=%v), want %s", reason, ok, ReasonLeaderTransferTimeout)
	}
	got, err := ParseLeaderTransferTimeout(md)
	if err != nil {
		t.Fatalf("ParseLeaderTransferTimeout: %v", err)
	}
	if *got != *want {
		t.Fatalf("round trip = %+v, want %+v", *got, *want)
	}
}

func TestRefusal_LeaderTransferTimeoutAwayFromLeader(t *testing.T) {
	// ToReplicaID 0 is a transfer that only had to move leadership away.
	want := &service.LeaderTransferTimeoutError{ShardID: 7, FromReplicaID: 2, Timeout: 1500 * time.Millisecond}
	got, err := ParseLeaderTransferTimeout(LeaderTransferTimeoutMetadata(want))
	if err != nil {
		t.Fatalf("ParseLeaderTransferTimeout: %v", err)
	}
	if *got != *want {
		t.Fatalf("round trip = %+v, want %+v", *got, *want)
	}
}

func TestParseLeaderTransferTimeout_RejectsMalformedMetadata(t *testing.T) {
	valid := LeaderTransferTimeoutMetadata(&service.LeaderTransferTimeoutError{
		ShardID: 7, FromReplicaID: 1, ToReplicaID: 3, Timeout: time.Second,
	})
	overflow := strconv.FormatUint(uint64(1)<<63, 10)

	cases := map[string]struct {
		key, value string
		drop       bool
	}{
		"missing shard":         {key: keyShard, drop: true},
		"missing from":          {key: keyFromReplicaID, drop: true},
		"missing to":            {key: keyToReplicaID, drop: true},
		"missing timeout":       {key: keyTimeoutMillis, drop: true},
		"non-numeric shard":     {key: keyShard, value: "seven"},
		"negative timeout":      {key: keyTimeoutMillis, value: "-1"},
		"timeout overflows int": {key: keyTimeoutMillis, value: overflow},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			md := make(map[string]string, len(valid))
			for k, v := range valid {
				md[k] = v
			}
			if tc.drop {
				delete(md, tc.key)
			} else {
				md[tc.key] = tc.value
			}

			_, err := ParseLeaderTransferTimeout(md)
			var decodeErr *RefusalDecodeError
			if !errors.As(err, &decodeErr) || decodeErr.Key != tc.key {
				t.Fatalf("err = %v, want *RefusalDecodeError naming %s", err, tc.key)
			}
		})
	}
}
