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
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// vlogSigningKeyTypes are the head-signing key types the CLI accepts, the
// ones pkg/vlog signs with.
var vlogSigningKeyTypes = map[string]sdk.HeadSignatureType{
	string(sdk.HeadSignatureEd25519):         sdk.HeadSignatureEd25519,
	string(sdk.HeadSignatureECDSAP256SHA256): sdk.HeadSignatureECDSAP256SHA256,
}

// parseVlogSigningKeyType returns the signature type named by name. An empty
// name is the empty type when optional allows it: a log created without a
// head-signing key.
func parseVlogSigningKeyType(name string, optional bool) (sdk.HeadSignatureType, error) {
	if name == "" && optional {
		return "", nil
	}
	t, ok := vlogSigningKeyTypes[name]
	if !ok {
		return "", &InvalidFlagValueError{Flag: "signing-key-type", Value: name, Want: "ed25519 or ecdsa-p256-sha256"}
	}
	return t, nil
}

// printVlogResult writes v in the selected output format; text writes the
// table form.
func printVlogResult(v any, text func()) error {
	switch outputFormat {
	case "json":
		return printJSON(v)
	case "yaml":
		return printYAML(v)
	default:
		text()
		return nil
	}
}

// printVlogKey writes a head-signing key's version and public key, PKIX DER
// in hex.
func printVlogKey(key *vlogwire.HeadKey) {
	if key == nil {
		return
	}
	_, _ = fmt.Fprintf(outputWriter, "Key version: %d\n", key.Version)
	_, _ = fmt.Fprintf(outputWriter, "Public key:  %s\n", hex.EncodeToString(key.PublicKey))
}

// parseVlogFields reads value, NAME=VALUE pairs separated by commas, and
// refuses a pair without "=" and a name given twice.
func parseVlogFields(value string) (map[string]string, bool) {
	fields := map[string]string{}
	for part := range strings.SplitSeq(value, ",") {
		name, v, ok := strings.Cut(part, "=")
		if _, twice := fields[name]; !ok || twice {
			return nil, false
		}
		fields[name] = v
	}
	return fields, true
}

// parseVlogCosigner reads a --cosigner value, name=NAME,party=PARTY,
// type=TYPE,key=BASE64 in any order. The log service checks what the fields
// hold; the CLI checks only that each is there once.
func parseVlogCosigner(value string) (vlog.CosignerKey, error) {
	refused := &InvalidFlagValueError{Flag: "cosigner", Value: value, Want: "name=NAME,party=PARTY,type=ed25519|ml-dsa-44,key=BASE64"}
	fields, ok := parseVlogFields(value)
	if !ok {
		return vlog.CosignerKey{}, refused
	}
	for _, name := range []string{"name", "party", "type", "key"} {
		if fields[name] == "" {
			return vlog.CosignerKey{}, refused
		}
	}
	key, err := base64.StdEncoding.DecodeString(fields["key"])
	if err != nil || len(fields) != 4 {
		return vlog.CosignerKey{}, refused
	}
	return vlog.CosignerKey{Name: fields["name"], Type: vlog.SignatureType(fields["type"]), Party: fields["party"], PublicKey: key}, nil
}

// parseVlogCosigners reads every --cosigner value, in order.
func parseVlogCosigners(values []string) ([]vlog.CosignerKey, error) {
	var keys []vlog.CosignerKey
	for _, value := range values {
		key, err := parseVlogCosigner(value)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// printVlogReport writes which co-signers cosigned a checkpoint, and whether
// the log's threshold is met.
func printVlogReport(report *vlogwire.CosignReport) {
	if report == nil {
		return
	}
	_, _ = fmt.Fprintf(outputWriter, "Cosigned:        %t (threshold %d)\n", report.Cosigned, report.Threshold)
	for _, c := range report.Cosignatures {
		_, _ = fmt.Fprintf(outputWriter, "Cosigner:        %s at %s\n", c.Cosigner, time.Unix(int64(c.Timestamp), 0).UTC().Format(time.RFC3339))
	}
}

// readVlogCheckpoint reads a checkpoint note from path, byte for byte. The
// path "-" reads from stdin.
func readVlogCheckpoint(cmd *cobra.Command, path string) ([]byte, error) {
	var (
		note []byte
		err  error
	)
	if path == "-" {
		note, err = io.ReadAll(cmd.InOrStdin())
	} else {
		note, err = os.ReadFile(path)
	}
	if err != nil {
		return nil, &FileReadError{Path: path, Err: err}
	}
	return note, nil
}

// printVlogHashes writes a proof's hashes, one per line, in hex.
func printVlogHashes(hashes [][]byte) {
	for _, h := range hashes {
		_, _ = fmt.Fprintln(outputWriter, hex.EncodeToString(h))
	}
}

func newVlogCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "vlog",
		Short: "Verifiable log operations",
		Long:  "Create append-only verifiable logs, append and read entries, prove inclusion and consistency (RFC 9162), and sign tree heads as C2SP checkpoints.",
	}
	cmd.AddCommand(
		newVlogCreateCmd(),
		newVlogListCmd(),
		newVlogAppendCmd(),
		newVlogGetCmd(),
		newVlogProveInclusionCmd(),
		newVlogProveConsistencyCmd(),
		newVlogHeadCmd(),
		newVlogSignHeadCmd(),
		newVlogAddCosignaturesCmd(),
		newVlogCosignCmd(),
		newVlogRotateKeyCmd(),
		newVlogExpireCmd(),
		newVlogWatchCmd(),
	)
	return cmd
}

func newVlogCreateCmd() *cobra.Command {
	var (
		log               string
		origin            string
		verifierKeys      []string
		allowExpireBodies bool
		signingKeyType    string
		cosigners         []string
		cosignThreshold   int
	)

	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create a verifiable log",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			keyType, err := parseVlogSigningKeyType(signingKeyType, true)
			if err != nil {
				return err
			}
			cosignerKeys, err := parseVlogCosigners(cosigners)
			if err != nil {
				return err
			}
			resp, err := client.Vlog().VlogCreate(cmd.Context(), &vlogwire.CreateRequest{
				Log:               log,
				Origin:            origin,
				VerifierKeys:      verifierKeys,
				AllowExpireBodies: allowExpireBodies,
				SigningKeyType:    keyType,
				Cosigners:         cosignerKeys,
				CosignThreshold:   cosignThreshold,
			})
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() {
				_, _ = fmt.Fprintf(outputWriter, "Log:         %s\n", resp.Log)
				_, _ = fmt.Fprintf(outputWriter, "Database:    %s\n", resp.Database)
				printVlogKey(resp.Key)
			})
		},
	}

	cmd.Flags().StringVar(&log, "log", "", "Log name (required)")
	cmd.Flags().StringVar(&origin, "origin", "", "Checkpoint origin line, required with --signing-key-type")
	cmd.Flags().StringArrayVar(&verifierKeys, "verifier-key", nil, "C2SP note verifier key a checkpoint must also verify under (repeatable)")
	cmd.Flags().BoolVar(&allowExpireBodies, "allow-expire-bodies", false, "Allow the bodies of old entries to be expired")
	cmd.Flags().StringVar(&signingKeyType, "signing-key-type", "", "Head-signing key type: ed25519 or ecdsa-p256-sha256 (none when empty)")
	cmd.Flags().StringArrayVar(&cosigners, "cosigner", nil, "Co-signer key, name=NAME,party=PARTY,type=ed25519|ml-dsa-44,key=BASE64 (repeatable)")
	cmd.Flags().IntVar(&cosignThreshold, "cosign-threshold", 0, "Parties that must cosign a checkpoint, each with every key it has")
	_ = cmd.MarkFlagRequired("log")

	return cmd
}

func newVlogListCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List the verifiable logs of the database",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			resp, err := client.Vlog().VlogList(cmd.Context(), &vlogwire.ListRequest{})
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() {
				for _, name := range resp.Logs {
					_, _ = fmt.Fprintln(outputWriter, name)
				}
			})
		},
	}
}

func newVlogAppendCmd() *cobra.Command {
	var (
		log     string
		entries []string
	)

	cmd := &cobra.Command{
		Use:   "append",
		Short: "Append entries to a verifiable log",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			req := &vlogwire.AppendRequest{Log: log, Entries: make([][]byte, len(entries))}
			for i, e := range entries {
				req.Entries[i] = []byte(e)
			}
			resp, err := client.Vlog().VlogAppend(cmd.Context(), req)
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() {
				_, _ = fmt.Fprintf(outputWriter, "First index: %d\n", resp.FirstIndex)
				_, _ = fmt.Fprintf(outputWriter, "Count:       %d\n", resp.Count)
			})
		},
	}

	cmd.Flags().StringVar(&log, "log", "", "Log name (required)")
	cmd.Flags().StringArrayVar(&entries, "entry", nil, "Entry body (repeatable, in order; required)")
	_ = cmd.MarkFlagRequired("log")
	_ = cmd.MarkFlagRequired("entry")

	return cmd
}

func newVlogGetCmd() *cobra.Command {
	var (
		log   string
		from  uint64
		limit int
	)

	cmd := &cobra.Command{
		Use:   "get",
		Short: "Read a run of a verifiable log's entries",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			resp, err := client.Vlog().VlogGet(cmd.Context(), &vlogwire.GetRequest{Log: log, From: from, Limit: limit})
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() {
				for _, e := range resp.Entries {
					if e.Expired {
						_, _ = fmt.Fprintf(outputWriter, "%d\t(expired)\n", e.Index)
						continue
					}
					_, _ = fmt.Fprintf(outputWriter, "%d\t%s\n", e.Index, e.Body)
				}
			})
		},
	}

	cmd.Flags().StringVar(&log, "log", "", "Log name (required)")
	cmd.Flags().Uint64Var(&from, "from", 0, "Index of the first entry")
	cmd.Flags().IntVar(&limit, "limit", 0, "Most entries to read (server default when 0)")
	_ = cmd.MarkFlagRequired("log")

	return cmd
}

func newVlogProveInclusionCmd() *cobra.Command {
	var (
		log   string
		index uint64
		size  uint64
	)

	cmd := &cobra.Command{
		Use:   "prove-inclusion",
		Short: "Prove a leaf is in a tree of the log (RFC 9162)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			resp, err := client.Vlog().VlogProveInclusion(cmd.Context(), &vlogwire.InclusionRequest{Log: log, Index: index, Size: size})
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() {
				_, _ = fmt.Fprintf(outputWriter, "Index: %d\n", resp.Index)
				_, _ = fmt.Fprintf(outputWriter, "Size:  %d\n", resp.Size)
				printVlogHashes(resp.Hashes)
			})
		},
	}

	cmd.Flags().StringVar(&log, "log", "", "Log name (required)")
	cmd.Flags().Uint64Var(&index, "index", 0, "Index of the leaf")
	cmd.Flags().Uint64Var(&size, "size", 0, "Size of the tree (required)")
	_ = cmd.MarkFlagRequired("log")
	_ = cmd.MarkFlagRequired("size")

	return cmd
}

func newVlogProveConsistencyCmd() *cobra.Command {
	var (
		log   string
		size1 uint64
		size2 uint64
	)

	cmd := &cobra.Command{
		Use:   "prove-consistency",
		Short: "Prove one tree of the log is a prefix of another (RFC 9162)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			resp, err := client.Vlog().VlogProveConsistency(cmd.Context(), &vlogwire.ConsistencyRequest{Log: log, Size1: size1, Size2: size2})
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() {
				_, _ = fmt.Fprintf(outputWriter, "Size1: %d\n", resp.Size1)
				_, _ = fmt.Fprintf(outputWriter, "Size2: %d\n", resp.Size2)
				printVlogHashes(resp.Hashes)
			})
		},
	}

	cmd.Flags().StringVar(&log, "log", "", "Log name (required)")
	cmd.Flags().Uint64Var(&size1, "size1", 0, "Size of the earlier tree (required)")
	cmd.Flags().Uint64Var(&size2, "size2", 0, "Size of the later tree (required)")
	_ = cmd.MarkFlagRequired("log")
	_ = cmd.MarkFlagRequired("size1")
	_ = cmd.MarkFlagRequired("size2")

	return cmd
}

func newVlogHeadCmd() *cobra.Command {
	var (
		log      string
		cosigned bool
	)

	cmd := &cobra.Command{
		Use:   "head",
		Short: "Show a verifiable log's tree head and latest checkpoint",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			resp, err := client.Vlog().VlogHead(cmd.Context(), &vlogwire.HeadRequest{Log: log, Cosigned: cosigned})
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() {
				_, _ = fmt.Fprintf(outputWriter, "Size:            %d\n", resp.Size)
				_, _ = fmt.Fprintf(outputWriter, "Root:            %s\n", hex.EncodeToString(resp.Root))
				_, _ = fmt.Fprintf(outputWriter, "Bodies from:     %d\n", resp.BodiesFrom)
				_, _ = fmt.Fprintf(outputWriter, "Checkpoint size: %d\n", resp.CheckpointSize)
				printVlogReport(resp.Report)
				if len(resp.Checkpoint) > 0 {
					_, _ = fmt.Fprintf(outputWriter, "%s", resp.Checkpoint)
				}
			})
		},
	}

	cmd.Flags().StringVar(&log, "log", "", "Log name (required)")
	cmd.Flags().BoolVar(&cosigned, "cosigned", false, "Show the newest checkpoint that meets the cosign threshold")
	_ = cmd.MarkFlagRequired("log")

	return cmd
}

func newVlogSignHeadCmd() *cobra.Command {
	var log string

	cmd := &cobra.Command{
		Use:   "sign-head",
		Short: "Sign a verifiable log's current head as a C2SP checkpoint",
		Long:  "Sign the log's current tree head and record it as the log's checkpoint, a C2SP signed note. A head already signed at the same tree size is refused: append first.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			resp, err := client.Vlog().VlogSignHead(cmd.Context(), &vlogwire.LogRequest{Log: log})
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() {
				_, _ = fmt.Fprintf(outputWriter, "%s", resp.Checkpoint)
			})
		},
	}

	cmd.Flags().StringVar(&log, "log", "", "Log name (required)")
	_ = cmd.MarkFlagRequired("log")

	return cmd
}

func newVlogAddCosignaturesCmd() *cobra.Command {
	var (
		log        string
		checkpoint string
	)

	cmd := &cobra.Command{
		Use:   "add-cosignatures",
		Short: "Add co-signers' lines to a verifiable log's checkpoint",
		Long:  "Hand in a checkpoint of the log with the cosignature lines its co-signers added, a C2SP signed note. Each line that verifies under a co-signer key of the log is stored with the checkpoint.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			note, err := readVlogCheckpoint(cmd, checkpoint)
			if err != nil {
				return err
			}
			resp, err := client.Vlog().VlogAddCosignatures(cmd.Context(), &vlogwire.AddCosignaturesRequest{Log: log, Checkpoint: note})
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() {
				printVlogReport(&resp.Report)
				_, _ = fmt.Fprintf(outputWriter, "%s", resp.Checkpoint)
			})
		},
	}

	cmd.Flags().StringVar(&log, "log", "", "Log name (required)")
	cmd.Flags().StringVar(&checkpoint, "checkpoint", "", "File with the cosigned checkpoint, or - for stdin (required)")
	_ = cmd.MarkFlagRequired("log")
	_ = cmd.MarkFlagRequired("checkpoint")

	return cmd
}

func newVlogRotateKeyCmd() *cobra.Command {
	var (
		log            string
		signingKeyType string
	)

	cmd := &cobra.Command{
		Use:   "rotate-key",
		Short: "Rotate a verifiable log's head-signing key",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			keyType, err := parseVlogSigningKeyType(signingKeyType, false)
			if err != nil {
				return err
			}
			resp, err := client.Vlog().VlogRotateKey(cmd.Context(), &vlogwire.RotateKeyRequest{Log: log, SigningKeyType: keyType})
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() { printVlogKey(&resp.Key) })
		},
	}

	cmd.Flags().StringVar(&log, "log", "", "Log name (required)")
	cmd.Flags().StringVar(&signingKeyType, "signing-key-type", string(sdk.HeadSignatureEd25519), "New key type: ed25519 or ecdsa-p256-sha256")
	_ = cmd.MarkFlagRequired("log")

	return cmd
}

func newVlogExpireCmd() *cobra.Command {
	var (
		log    string
		cutoff uint64
	)

	cmd := &cobra.Command{
		Use:   "expire",
		Short: "Expire the bodies of the entries before a cutoff index",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			resp, err := client.Vlog().VlogExpireBodies(cmd.Context(), &vlogwire.ExpireRequest{Log: log, Cutoff: cutoff})
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() {
				_, _ = fmt.Fprintf(outputWriter, "Expired: %d\n", resp.Expired)
			})
		},
	}

	cmd.Flags().StringVar(&log, "log", "", "Log name (required)")
	cmd.Flags().Uint64Var(&cutoff, "cutoff", 0, "Entries before this index lose their bodies (required)")
	_ = cmd.MarkFlagRequired("log")
	_ = cmd.MarkFlagRequired("cutoff")

	return cmd
}

// newVlogWatchCmd groups the verbs of the logs the node cosigns for others.
func newVlogWatchCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "watch",
		Short: "Manage the other logs this node cosigns",
		Long:  "Watch logs kept elsewhere, so that the node cosigns their checkpoints. The node signs a checkpoint of a watched log only when it is signed by a key of the log and extends the last one the node signed.",
	}
	cmd.AddCommand(
		newVlogWatchCreateCmd(),
		newVlogWatchListCmd(),
		newVlogWatchDeleteCmd(),
	)
	return cmd
}

// parseVlogWatchCosigner reads a --cosigner value of a watch, name=NAME and
// optionally type=TYPE: the node makes the key.
func parseVlogWatchCosigner(value string) (vlog.WatchCosigner, error) {
	fields, ok := parseVlogFields(value)
	c := vlog.WatchCosigner{Name: fields["name"], Type: vlog.SignatureType(fields["type"])}
	delete(fields, "name")
	delete(fields, "type")
	if !ok || c.Name == "" || len(fields) != 0 {
		return vlog.WatchCosigner{}, &InvalidFlagValueError{Flag: "cosigner", Value: value, Want: "name=NAME[,type=ed25519|ml-dsa-44]"}
	}
	return c, nil
}

// printVlogWatch writes a watch. A cosigner's line has its name, type and key
// in the form vlog create --cosigner reads.
func printVlogWatch(w *vlog.Watch) {
	if w.Unreadable != nil {
		_, _ = fmt.Fprintf(outputWriter, "Unreadable:   %s\n", w.Unreadable.Record)
		return
	}
	last := "none"
	if w.Signed {
		last = strconv.FormatUint(w.Size, 10)
	}
	_, _ = fmt.Fprintf(outputWriter, "Origin:       %s\n", w.Origin)
	_, _ = fmt.Fprintf(outputWriter, "Log key name: %s\n", w.LogKeyName)
	_, _ = fmt.Fprintf(outputWriter, "Last size:    %s\n", last)
	for _, c := range w.Cosigners {
		_, _ = fmt.Fprintf(outputWriter, "Cosigner:     name=%s,type=%s,key=%s\n", c.Name, c.Type, base64.StdEncoding.EncodeToString(c.PublicKey))
	}
}

func newVlogWatchCreateCmd() *cobra.Command {
	var (
		origin     string
		logKeyName string
		logKeys    []string
		cosigners  []string
	)

	cmd := &cobra.Command{
		Use:   "create",
		Short: "Watch a log, and make the keys the node cosigns it with",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			req := &vlogwire.WatchCreateRequest{Origin: origin, LogKeyName: logKeyName}
			for _, value := range logKeys {
				key, err := base64.StdEncoding.DecodeString(value)
				if err != nil || len(key) == 0 {
					return &InvalidFlagValueError{Flag: "log-key", Value: value, Want: "a PKIX DER public key in base64"}
				}
				req.LogKeys = append(req.LogKeys, key)
			}
			for _, value := range cosigners {
				c, err := parseVlogWatchCosigner(value)
				if err != nil {
					return err
				}
				req.Cosigners = append(req.Cosigners, c)
			}
			resp, err := client.Vlog().VlogWatchCreate(cmd.Context(), req)
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() { printVlogWatch(resp) })
		},
	}

	cmd.Flags().StringVar(&origin, "origin", "", "Origin line of the log's checkpoints (required)")
	cmd.Flags().StringVar(&logKeyName, "log-key-name", "", "Key name of the log's own signature line (required)")
	cmd.Flags().StringArrayVar(&logKeys, "log-key", nil, "Public key of the log, PKIX DER in base64 (repeatable, required)")
	cmd.Flags().StringArrayVar(&cosigners, "cosigner", nil, "Key the node cosigns with, name=NAME[,type=ed25519|ml-dsa-44], ml-dsa-44 by default (repeatable, required)")
	for _, name := range []string{"origin", "log-key-name", "log-key", "cosigner"} {
		_ = cmd.MarkFlagRequired(name)
	}

	return cmd
}

func newVlogWatchListCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List the watched logs, the last size cosigned for each, and the node's keys",
		Long:  "List the watched logs, the last size cosigned for each, and the node's keys. A watch record the node cannot read is named after the others are listed, and the command then fails; \"watch delete\" removes it.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			resp, err := client.Vlog().VlogWatchList(cmd.Context(), &vlogwire.WatchListRequest{})
			if err != nil {
				return err
			}
			err = printVlogResult(resp, func() {
				for i := range resp.Watches {
					printVlogWatch(&resp.Watches[i])
				}
			})
			for i := range resp.Watches {
				if u := resp.Watches[i].Unreadable; u != nil {
					err = errors.Join(err, u)
				}
			}
			return err
		},
	}
}

func newVlogWatchDeleteCmd() *cobra.Command {
	var origin string

	cmd := &cobra.Command{
		Use:   "delete",
		Short: "Stop cosigning a log, and remove the keys made for it",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			resp, err := client.Vlog().VlogWatchDelete(cmd.Context(), &vlogwire.WatchDeleteRequest{Origin: origin})
			if err != nil {
				return err
			}
			return printVlogResult(resp, func() {
				_, _ = fmt.Fprintf(outputWriter, "Deleted: %s\n", origin)
			})
		},
	}

	cmd.Flags().StringVar(&origin, "origin", "", "Origin line of the log's checkpoints, or the record \"watch list\" names as unreadable (required)")
	_ = cmd.MarkFlagRequired("origin")

	return cmd
}
