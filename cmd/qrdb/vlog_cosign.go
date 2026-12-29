//go:build qrdb_vlog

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
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// maxVlogTokenBytes bounds a token file, so a mistaken path is not read into
// memory.
const maxVlogTokenBytes = 16 << 10

// VlogTokenFileError is returned when a co-signer's token file is refused. It
// never holds the token.
type VlogTokenFileError struct {
	Path   string
	Reason string
}

// Error returns a human-readable description.
func (e *VlogTokenFileError) Error() string {
	return "qrdb: token file " + strconv.Quote(e.Path) + ": " + e.Reason
}

// VlogThresholdNotMetError is returned by "vlog cosign" when the log's
// checkpoint of Size has fewer co-signers than the log asks for.
type VlogThresholdNotMetError struct {
	Log       string
	Size      uint64
	Threshold int
}

// Error returns a human-readable description.
func (e *VlogThresholdNotMetError) Error() string {
	return fmt.Sprintf("qrdb: checkpoint of size %d of log %q is not cosigned: the threshold of %d is not met", e.Size, e.Log, e.Threshold)
}

// vlogCosignAnswer is one co-signer's answer as "vlog cosign" prints it.
type vlogCosignAnswer struct {
	URL    string   `json:"url"`
	Stored []string `json:"stored,omitempty"`
	Error  string   `json:"error,omitempty"`
}

// vlogCosignOutput is what "vlog cosign" prints.
type vlogCosignOutput struct {
	Log     string                `json:"log"`
	Size    uint64                `json:"size"`
	Answers []vlogCosignAnswer    `json:"answers"`
	Report  vlogwire.CosignReport `json:"report"`
}

// parseVlogCosignTarget reads a --cosigner value of "vlog cosign" and returns
// the client of the co-signer it names. A refusal names the field and not its
// value, which may be a token given by mistake.
func parseVlogCosignTarget(value string) (sdk.VlogCosignTarget, error) {
	refused := func(field string) error {
		return &InvalidFlagValueError{Flag: "cosigner", Value: field, Want: "url=URL[,token-file=FILE][,ca-file=FILE]"}
	}
	var url, tokenFile, caFile string
	fields := map[string]*string{"url": &url, "token-file": &tokenFile, "ca-file": &caFile}
	for part := range strings.SplitSeq(value, ",") {
		name, v, _ := strings.Cut(part, "=")
		field := fields[name]
		if field == nil || *field != "" || v == "" {
			return sdk.VlogCosignTarget{}, refused(name)
		}
		*field = v
	}
	if url == "" {
		return sdk.VlogCosignTarget{}, refused(value)
	}

	cfg := sdk.HTTPCosignerConfig{URL: url}
	var err error
	if tokenFile != "" {
		if cfg.Token, err = readVlogTokenFile(tokenFile); err != nil {
			return sdk.VlogCosignTarget{}, err
		}
	}
	if cfg.TLS, err = transport.BuildTLSConfig(transport.TLSBuildOptions{Enabled: true, CAFile: caFile}); err != nil {
		return sdk.VlogCosignTarget{}, err
	}
	cosigner, err := sdk.NewHTTPCosigner(cfg)
	if err != nil {
		return sdk.VlogCosignTarget{}, err
	}
	return sdk.VlogCosignTarget{Name: url, Cosigner: cosigner}, nil
}

// readVlogTokenFile reads a bearer token from path, without the white space
// around it. The file is held to the rules of a PIN file: a regular file of
// the caller's that no other user may read.
func readVlogTokenFile(path string) (string, error) {
	fail := func(reason string) (string, error) {
		return "", &VlogTokenFileError{Path: path, Reason: reason}
	}
	f, err := openPINFile(path)
	if err != nil {
		return fail(err.Error())
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return fail(err.Error())
	}
	if !fi.Mode().IsRegular() {
		return fail("not a regular file")
	}
	if err := checkPINFileAccess(f, fi); err != nil {
		return fail(err.Error())
	}
	data, err := io.ReadAll(io.LimitReader(f, maxVlogTokenBytes+1))
	if err != nil {
		return fail(err.Error())
	}
	if len(data) > maxVlogTokenBytes {
		return fail("longer than " + strconv.Itoa(maxVlogTokenBytes) + " bytes")
	}
	token := bytes.TrimSpace(data)
	if len(token) == 0 {
		return fail("empty")
	}
	return string(token), nil
}

// printVlogCosign writes each co-signer's answer and the log's report.
func printVlogCosign(out *vlogCosignOutput) {
	_, _ = fmt.Fprintf(outputWriter, "Checkpoint size: %d\n", out.Size)
	for _, a := range out.Answers {
		var said []string
		if len(a.Stored) != 0 {
			said = append(said, "stored "+strings.Join(a.Stored, ", "))
		}
		if a.Error != "" {
			said = append(said, "failed: "+strings.ReplaceAll(a.Error, "\n", "; "))
		}
		_, _ = fmt.Fprintf(outputWriter, "Asked:           %s %s\n", a.URL, strings.Join(said, "; "))
	}
	printVlogReport(&out.Report)
}

func newVlogCosignCmd() *cobra.Command {
	var (
		log       string
		cosigners []string
	)

	cmd := &cobra.Command{
		Use:   "cosign",
		Short: "Ask co-signers to cosign a verifiable log's latest checkpoint",
		Long: "Send the log's latest signed checkpoint to each co-signer over the C2SP tlog-witness protocol and store the cosignature lines they return with the checkpoint. " +
			"It signs no checkpoint itself: \"sign-head\" does. A co-signer that is down or refuses is printed with its cause and stops no other. " +
			"The command fails when the checkpoint does not meet the log's threshold afterwards.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			req := sdk.CosignHeadRequest{Log: log}
			for _, value := range cosigners {
				target, err := parseVlogCosignTarget(value)
				if err != nil {
					return err
				}
				req.Cosigners = append(req.Cosigners, target)
			}
			res, err := sdk.CosignHead(cmd.Context(), client.Vlog(), req)
			if err != nil {
				return err
			}
			out := &vlogCosignOutput{Log: log, Size: res.Size, Report: res.Report}
			for _, a := range res.Answers {
				answer := vlogCosignAnswer{URL: a.Name, Stored: a.Stored}
				if a.Err != nil {
					answer.Error = a.Err.Error()
				}
				out.Answers = append(out.Answers, answer)
			}
			err = printVlogResult(out, func() { printVlogCosign(out) })
			if !res.Report.Cosigned {
				err = errors.Join(err, &VlogThresholdNotMetError{Log: log, Size: res.Size, Threshold: res.Report.Threshold})
			}
			return err
		},
	}

	cmd.Flags().StringVar(&log, "log", "", "Log name (required)")
	cmd.Flags().StringArrayVar(&cosigners, "cosigner", nil, "Co-signer to ask, url=URL[,token-file=FILE][,ca-file=FILE]; a node's URL is https://HOST:PORT/vlog (repeatable, required)")
	_ = cmd.MarkFlagRequired("log")
	_ = cmd.MarkFlagRequired("cosigner")

	return cmd
}
