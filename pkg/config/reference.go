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

package config

import (
	"fmt"
	"strings"
)

// ReferenceTable returns the Markdown table of every configuration key, in
// the order Config declares them. docs/12-configuration.md holds a copy.
func ReferenceTable() (string, error) {
	keys, err := configKeys()
	if err != nil {
		return "", err
	}
	var table strings.Builder
	table.WriteString("| Key | Flag | Environment variable | Type | Default | Scope |\n|---|---|---|---|---|---|\n")
	for _, key := range keys {
		def := formatKeyValue(key.defaultValue)
		if def != "" {
			def = "`" + strings.ReplaceAll(def, "|", `\|`) + "`"
		}
		fmt.Fprintf(&table, "| `%s` | `--%s` | `%s` | %s | %s | %s |\n",
			key.name, flagName(key.name), envName(key.name), (&keyFlag{key: key}).Type(), def, key.scope)
	}
	return table.String(), nil
}
