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

package server

import (
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
)

// restCORS converts the config's cors block to the REST server's CORS
// policy. It reports false when the block lists no allowed origin: CORS is
// then off and the REST server sends no CORS headers, so a browser holds
// every cross-origin response to the same-origin policy.
func (s *Server) restCORS() (rest.CORSConfig, bool) {
	c := s.config.CORS
	if len(c.AllowedOrigins) == 0 {
		return rest.CORSConfig{}, false
	}
	return rest.CORSConfig{
		AllowedOrigins:   slices.Clone(c.AllowedOrigins),
		AllowedHeaders:   slices.Clone(c.AllowedHeaders),
		MaxAge:           c.MaxAge,
		AllowCredentials: c.AllowCredentials,
	}, true
}
