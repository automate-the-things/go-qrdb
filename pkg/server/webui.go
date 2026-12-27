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

//go:build webui

package server

import (
	"net/http"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
)

// WithBundledWebUI attaches the bundled web UI (qrdbd's webui build) as
// WithWebUI does and makes its page and assets public for GET and HEAD
// (rest.WithPublicWebUIBootstrap), so a browser without a credential loads
// the app. Use it only for a handler that serves static files identical for
// every caller; any other handler goes through WithWebUI.
func WithBundledWebUI(h http.Handler) ServerOption {
	return func(o *serverOptions) {
		o.webUI = h
		o.webUIPublic = true
	}
}

// restBootstrapOptions returns the REST option that makes the bundled web
// UI's page and assets public, or nothing for a handler WithWebUI set.
func restBootstrapOptions(o *serverOptions) []rest.ServerOption {
	if !o.webUIPublic {
		return nil
	}
	return []rest.ServerOption{rest.WithPublicWebUIBootstrap()}
}
