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

// Package protectionconv converts the JSON form of a protection report, which
// the REST and MCP transports read, into the transport-neutral type. Its
// protobuf form is converted by package tenantconv. It is internal: only the
// transport implementations may import it.
package protectionconv

import (
	"encoding/json"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// FromJSON decodes the JSON document the server answers with. The document
// names what it describes in a "subject" object; the SDK type names it at the
// top.
func FromJSON(data []byte) (*transport.ProtectionReport, error) {
	var doc struct {
		transport.ProtectionReport

		Subject struct {
			Tenant     string `json:"tenant"`
			VolumePool string `json:"volume_pool"`
		} `json:"subject"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	report := doc.ProtectionReport
	report.Tenant, report.VolumePool = doc.Subject.Tenant, doc.Subject.VolumePool
	return &report, nil
}
