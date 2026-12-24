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

// The replica-forwarding suite's REST client.

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type restFwdTransport struct{}

func (restFwdTransport) name() string { return "rest" }

func (restFwdTransport) hasStream() bool { return true }

func (restFwdTransport) reportsServedBy() bool { return true }

// do sends one request to node i as caller, scoped to db.
func (restFwdTransport) do(t *testing.T, c *fwdCluster, i int, caller fwdCaller, method, path, db, body string) fwdAnswer {
	t.Helper()
	certPath, keyPath := c.certFor(caller)
	client := mtlsHTTPClientFromFiles(t, c.ca, certPath, keyPath, 30*time.Second)
	req, err := http.NewRequest(method, fmt.Sprintf("https://127.0.0.1:%d%s", c.nodes[i].admin, path), strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-QRDB-Database", db)
	resp, err := client.Do(req)
	if err != nil {
		return fwdAnswer{detail: err.Error()}
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	a := fwdAnswer{
		ok:       resp.StatusCode/100 == 2,
		value:    string(raw),
		servedBy: resp.Header.Get("X-Qrdb-Forwarded-To"),
		denied:   resp.StatusCode == http.StatusForbidden,
		notFound: resp.StatusCode == http.StatusNotFound,
		detail:   fmt.Sprintf("%d %s", resp.StatusCode, raw),

		unavailable: resp.StatusCode == http.StatusServiceUnavailable,
	}
	var e struct {
		Code     string            `json:"code"`
		Metadata map[string]string `json:"metadata"`
	}
	if resp.StatusCode == http.StatusServiceUnavailable && json.Unmarshal(raw, &e) == nil && e.Code == "NOT_A_REPLICA" {
		a.refusal = e.Metadata
	}
	return a
}

func (r restFwdTransport) put(t *testing.T, c *fwdCluster, node int, caller fwdCaller, db, key, value string) fwdAnswer {
	t.Helper()
	return r.do(t, c, node, caller, http.MethodPut, "/kv/"+key, db, value)
}

func (r restFwdTransport) get(t *testing.T, c *fwdCluster, node int, caller fwdCaller, db, key string) fwdAnswer {
	t.Helper()
	return r.do(t, c, node, caller, http.MethodGet, "/kv/"+key, db, "")
}

func (r restFwdTransport) watch(t *testing.T, c *fwdCluster, node int, db string) fwdAnswer {
	t.Helper()
	return r.do(t, c, node, fwdAsWriter, http.MethodGet, "/watch?key=k", db, "")
}
