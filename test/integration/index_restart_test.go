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

//go:build integration

package integration_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// The indexes the restart test creates, and the status value its writer uses.
const (
	restartEmailIndex  = "idx-restart-email"
	restartStatusIndex = "idx-restart-status"
	restartBusyStatus  = "busy"
)

// restartDoc is a value both indexes of the restart test cover.
func restartDoc(email, status string) []byte {
	return fmt.Appendf(nil, `{"email":%q,"status":%q}`, email, status)
}

// indexNames returns the names GET /index/list answers on port.
func indexNames(t *testing.T, client *http.Client, port int) []string {
	t.Helper()
	resp, err := client.Get(adminURL(port, "/index/list"))
	if err != nil {
		t.Fatalf("index list on port %d: %v", port, err)
	}
	defer resp.Body.Close()
	var list struct {
		Names []string `json:"names"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("index list on port %d: status %d, decode: %v", port, resp.StatusCode, err)
	}
	return list.Names
}

// TestCluster_IndexesSurviveAMemberRestart creates a unique and a plain index
// on a new three-node cluster as early as the cluster admits them, restarts
// one member while the other two take writes, and requires that member to
// answer the same index queries and to refuse the same unique values as the
// others. No create is sent after the restart: what the member serves comes
// from the replicated index catalog alone.
func TestCluster_IndexesSurviveAMemberRestart(t *testing.T) {
	for _, smType := range []string{"pebble", "mvcc"} {
		t.Run(smType, func(t *testing.T) {
			t.Parallel()
			testIndexesSurviveAMemberRestart(t, smType)
		})
	}
}

func testIndexesSurviveAMemberRestart(t *testing.T, smType string) {
	cluster := startDAOCluster(t, smType)
	ports := cluster.adminPorts()
	client := mtlsHTTPClient(t, cluster.ca, 10*time.Second)

	// Until the group has enabled the index features the create is refused
	// with a retryable 503, which the helper waits out.
	for _, def := range []map[string]any{
		{"name": restartEmailIndex, "field_name": "email", "unique": true},
		{"name": restartStatusIndex, "field_name": "status"},
	} {
		body, status := postRetryingRetryable(t, client, adminURL(ports[0], "/index/create"), retryableCreateWindow, def)
		if status != http.StatusOK {
			t.Fatalf("create %v: status %d, body %s", def["name"], status, body)
		}
	}

	const restarted = 2
	before := restartDoc("before@example.com", "active")
	httpPut(t, cluster.ca, ports[0], "restart/before", before)
	waitForKV(t, cluster.ca, ports[restarted], "restart/before", before, 30*time.Second)

	cluster.kill(t, restarted)
	survivors := ports[:restarted]
	leader := waitForLeaderViaAdmin(t, cluster.ca, survivors, 60*time.Second)
	warmupWrite(t, cluster.ca, leader, 30*time.Second)
	httpPut(t, cluster.ca, leader, "restart/during", restartDoc("during@example.com", "active"))

	// The others keep taking writes until the member is back.
	stop := make(chan struct{})
	written := make(chan []string, 1)
	go func() {
		var keys []string
		defer func() { written <- keys }()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			key := fmt.Sprintf("restart/busy-%d", i)
			doc := restartDoc(fmt.Sprintf("busy-%d@example.com", i), restartBusyStatus)
			if code, _ := kvRequest(t, client, http.MethodPut, leader, "", key, doc, ""); code == http.StatusNoContent {
				keys = append(keys, key)
			}
		}
	}()
	func() {
		// restart fails the test on its own goroutine: the writer stops first
		// either way.
		defer close(stop)
		cluster.restart(t, restarted)
	}()
	accepted := <-written
	if len(accepted) == 0 {
		t.Fatal("no write was accepted while the member restarted")
	}

	// Every member, the restarted one first, answers alike.
	members := []int{ports[restarted], ports[0], ports[1]}
	var busy []string
	for i, port := range members {
		names := indexNames(t, client, port)
		for _, want := range []string{restartEmailIndex, restartStatusIndex} {
			if !slices.Contains(names, want) {
				t.Fatalf("port %d lists indexes %v, want %s among them", port, names, want)
			}
		}
		for _, q := range []struct {
			index, value string
			want         []string
		}{
			{restartEmailIndex, "before@example.com", []string{"restart/before"}},
			{restartEmailIndex, "during@example.com", []string{"restart/during"}},
			{restartStatusIndex, "active", []string{"restart/before", "restart/during"}},
		} {
			got := httpIndexQuery(t, cluster.ca, port, q.index, q.value)
			slices.Sort(got)
			if !slices.Equal(got, q.want) {
				t.Fatalf("port %d: query %s=%s = %v, want %v", port, q.index, q.value, got, q.want)
			}
		}
		got := httpIndexQuery(t, cluster.ca, port, restartStatusIndex, restartBusyStatus)
		slices.Sort(got)
		if i == 0 {
			busy = got
			// A write whose answer was lost may be there too, so the accepted
			// ones are a subset.
			for _, key := range accepted {
				if _, found := slices.BinarySearch(got, key); !found {
					t.Fatalf("port %d: %s was accepted during the restart and is not in the index", port, key)
				}
			}
		} else if !slices.Equal(got, busy) {
			t.Fatalf("port %d indexes %d records of the writes during the restart, the restarted member %d", port, len(got), len(busy))
		}
	}

	// A value the index holds is refused through every member, and no member
	// stores the refused record: one without the index would have.
	for i, port := range members {
		for _, email := range []string{"before@example.com", "during@example.com"} {
			key := fmt.Sprintf("restart/duplicate-%d", i)
			code, body := kvRequest(t, client, http.MethodPut, port, "", key, restartDoc(email, "active"), "")
			// The error code names the refusal: the status of a refused put is
			// the API's own matter.
			if code < http.StatusBadRequest || !strings.Contains(string(body), service.ReasonCommandConflict) {
				t.Fatalf("port %d: put of the taken %s = %d (%s), want it refused with %s", port, email, code, body, service.ReasonCommandConflict)
			}
			for _, reader := range members {
				if got := httpGetStatus(t, cluster.ca, reader, key); got != http.StatusNotFound {
					t.Fatalf("port %d answers %d for %s, refused through port %d; want %d", reader, got, key, port, http.StatusNotFound)
				}
			}
		}
	}
}
