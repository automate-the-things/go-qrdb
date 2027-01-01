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

package mcp

import (
	"errors"
	"net/http"

	mcpclient "github.com/mark3labs/mcp-go/client"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp/mcphttp"
)

// errForwardRedirect is the forward's answer to any 3xx: every request
// carries a freshly signed on-behalf assertion, so following a peer's
// Location would hand that assertion to whichever host it names
// (GO-2026-6911).
var errForwardRedirect = errors.New("mcp forward: the peer answered with a redirect")

// newForwardClient returns an MCP client for the peer's endpoint that
// sends through rt and never follows a redirect: any 3xx is a forward
// failure.
func newForwardClient(endpoint string, rt http.RoundTripper) *mcpclient.Client {
	return mcpclient.NewClient(mcphttp.New("https://"+endpoint+"/mcp", &http.Client{
		Transport:     rt,
		CheckRedirect: func(*http.Request, []*http.Request) error { return errForwardRedirect },
	}))
}
