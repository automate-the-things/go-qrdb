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

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"text/tabwriter"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"

	"github.com/jeremyhahn/go-qrdb/sdk/go/secure"
)

// outputWriter is the destination for all CLI output. It defaults to
// os.Stdout but can be overridden in tests to capture output.
var outputWriter io.Writer = os.Stdout

// encodeJSON returns v as indented JSON, ending in a newline.
func encodeJSON(v any) ([]byte, error) {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

// printJSON marshals v to indented JSON and writes it to outputWriter.
func printJSON(v any) error {
	data, err := encodeJSON(v)
	if err != nil {
		return err
	}
	_, _ = outputWriter.Write(data)
	return nil
}

// encodeYAML returns v as YAML.
func encodeYAML(v any) ([]byte, error) {
	return gocodecyaml.New[any]().Marshal(v)
}

// printYAML marshals v to YAML and writes it to outputWriter.
func printYAML(v any) error {
	data, err := encodeYAML(v)
	if err != nil {
		return err
	}
	_, _ = outputWriter.Write(data)
	return nil
}

// printTable writes a simple aligned table to outputWriter using tabwriter.
func printTable(headers []string, rows [][]string) {
	w := tabwriter.NewWriter(outputWriter, 0, 0, 2, ' ', 0)
	for i, h := range headers {
		if i > 0 {
			_, _ = fmt.Fprint(w, "\t")
		}
		_, _ = fmt.Fprint(w, h)
	}
	_, _ = fmt.Fprintln(w)
	for _, row := range rows {
		for i, cell := range row {
			if i > 0 {
				_, _ = fmt.Fprint(w, "\t")
			}
			_, _ = fmt.Fprint(w, cell)
		}
		_, _ = fmt.Fprintln(w)
	}
	_ = w.Flush()
}

// printValue writes a single value to outputWriter.
func printValue(v string) {
	_, _ = fmt.Fprintln(outputWriter, v)
}

// printSecretBuffer writes the value held in buf, followed by a newline, to
// outputWriter and destroys buf on every path. The CLI is the output boundary
// for a retrieved credential: the value goes from protected memory straight to
// the writer without being converted to a string, which Go cannot wipe.
func printSecretBuffer(buf *secure.Buffer) error {
	defer buf.Destroy()
	return buf.WithBytes(func(b []byte) error {
		if _, err := outputWriter.Write(b); err != nil {
			return err
		}
		_, err := io.WriteString(outputWriter, "\n")
		return err
	})
}

// printOK writes "OK" to outputWriter for void operations.
func printOK() {
	_, _ = fmt.Fprintln(outputWriter, "OK")
}

// printList writes items in the configured output format. In table mode,
// items are printed one per line. In json mode, they are printed as a
// JSON array. In yaml mode, they are printed as a YAML sequence.
func printList(items []string, format string) error {
	switch format {
	case "json":
		return printJSON(items)
	case "yaml":
		return printYAML(items)
	default:
		for _, item := range items {
			_, _ = fmt.Fprintln(outputWriter, item)
		}
		return nil
	}
}
