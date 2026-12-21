// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// newTenantPlacementCmd builds `qrdb tenant placement`, which signs, sets and
// reads a tenant's signed placement policy.
func newTenantPlacementCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "placement",
		Short: "Tenant signed placement policy",
		Long: "Set or read the signed policy naming the nodes that may serve a tenant.\n\n" +
			"A key this CLI can read signs with `placement set --key`. A key that signs\n" +
			"elsewhere (an HSM, a smart card, another host) takes two steps, as\n" +
			"`tenant barrier-init-begin` does: `placement prepare` names the key in the\n" +
			"policy and writes the bytes to sign, and `placement set --sig-file` attaches\n" +
			"the detached signature over them.",
	}
	cmd.AddCommand(newTenantPlacementPrepareCmd(), newTenantPlacementSetCmd(), newTenantPlacementGetCmd())
	return cmd
}

// placementPrepareOutput is what `placement prepare` prints: the policy naming
// its signer, and the message that signer signs, in hex.
type placementPrepareOutput struct {
	Policy     any    `json:"policy" yaml:"policy"`
	MessageHex string `json:"message_hex" yaml:"message_hex"`
}

func newTenantPlacementPrepareCmd() *cobra.Command {
	var policyFile, publicKeyFile, policyOut, messageOut string
	cmd := &cobra.Command{
		Use:   "prepare",
		Short: "Name a signer in a placement policy and write the bytes it signs",
		Long: "Name --public-key as the signer of the policy in --policy-file and print the\n" +
			"policy with the message to sign. Sign the message detached (ECDSA or RSA\n" +
			"PKCS #1 v1.5 over its SHA-256 digest, or pure Ed25519), then pass the policy\n" +
			"--policy-out wrote and the signature to `placement set --sig-file`.\n" +
			"--message-out writes the raw message bytes for the signing tool.",
		Args: cobra.NoArgs,
		// Prepare reads and writes local files only: it runs on a signing
		// workstation with no server.
		Annotations: map[string]string{offlineAnnotation: "true"},
		RunE: func(cmd *cobra.Command, _ []string) error {
			p, err := readPlacementPolicy(policyFile)
			if err != nil {
				return err
			}
			spki, err := readSignerPublicKey(publicKeyFile)
			if err != nil {
				return err
			}
			pub, err := x509.ParsePKIXPublicKey(spki)
			if err != nil {
				return &InvalidArgError{Arg: "--public-key", Reason: err.Error()}
			}
			if p, err = sdk.PlacementPolicyForSigner(p, pub); err != nil {
				return err
			}
			raw, err := p.Marshal()
			if err != nil {
				return err
			}
			if policyOut != "" {
				if err := os.WriteFile(policyOut, raw, 0o600); err != nil {
					return &FileWriteError{Path: policyOut, Err: err}
				}
			}
			msg := p.Message()
			if messageOut != "" {
				if err := os.WriteFile(messageOut, msg, 0o600); err != nil {
					return &FileWriteError{Path: messageOut, Err: err}
				}
			}
			var doc any
			if err := json.Unmarshal(raw, &doc); err != nil {
				return err
			}
			out := &placementPrepareOutput{Policy: doc, MessageHex: hex.EncodeToString(msg)}
			switch outputFormat {
			case "yaml":
				return printYAML(out)
			default:
				return printJSON(out)
			}
		},
	}
	cmd.Flags().StringVar(&policyFile, "policy-file", "", "JSON placement policy to sign")
	cmd.Flags().StringVar(&publicKeyFile, "public-key", "",
		"PEM file with the signing key's PUBLIC KEY or its CERTIFICATE")
	cmd.Flags().StringVar(&policyOut, "policy-out", "", "File to write the policy naming its signer to")
	cmd.Flags().StringVar(&messageOut, "message-out", "", "File to write the raw message bytes to")
	for _, name := range []string{"policy-file", "public-key"} {
		_ = cmd.MarkFlagRequired(name)
	}
	return cmd
}

func newTenantPlacementSetCmd() *cobra.Command {
	var policyFile, keyFile, sigFile string
	cmd := &cobra.Command{
		Use:   "set <tenant-id>",
		Short: "Set a tenant's signed placement policy",
		Long: "Set the placement policy in --policy-file for the tenant. --key signs it with a\n" +
			"PEM private key; --sig-file attaches a detached signature over the message\n" +
			"`placement prepare` wrote; with neither the file is sent as signed. Needs\n" +
			"tenants:update. The node refuses a policy its tenant's signer chain did not\n" +
			"sign, an epoch not above the current one, or nodes the cluster cannot meet.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			p, err := readPlacementPolicy(policyFile)
			if err != nil {
				return err
			}
			switch {
			case keyFile != "":
				signer, err := readSigner(keyFile)
				if err != nil {
					return err
				}
				if p, err = sdk.SignPlacementPolicy(signer, p); err != nil {
					return err
				}
			case sigFile != "":
				sig, err := os.ReadFile(sigFile)
				if err != nil {
					return &FileReadError{Path: sigFile, Err: err}
				}
				if p, err = sdk.AttachPlacementPolicySignature(p, sig); err != nil {
					return err
				}
			}
			raw, err := p.Marshal()
			if err != nil {
				return err
			}
			resp, err := client.Tenants().SetTenantPlacementPolicy(cmd.Context(), &transport.SetTenantPlacementPolicyRequest{
				TenantID: args[0],
				Policy:   raw,
			})
			if err != nil {
				return err
			}
			return printTenantPlacementPolicy(resp)
		},
	}
	cmd.Flags().StringVar(&policyFile, "policy-file", "", "JSON placement policy")
	cmd.Flags().StringVar(&keyFile, "key", "", "PEM private key to sign the policy with")
	cmd.Flags().StringVar(&sigFile, "sig-file", "", "Raw detached signature over the message `placement prepare` wrote")
	_ = cmd.MarkFlagRequired("policy-file")
	cmd.MarkFlagsMutuallyExclusive("key", "sig-file")
	return cmd
}

func newTenantPlacementGetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "get <tenant-id>",
		Short: "Show a tenant's signed placement policy",
		Long:  "Show the tenant's signed placement policy, or that it has none. Needs tenants:read.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			resp, err := client.Tenants().GetTenantPlacementPolicy(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return printTenantPlacementPolicy(resp)
		},
	}
}

// readPlacementPolicy parses the JSON placement policy at path.
func readPlacementPolicy(path string) (sdk.PlacementPolicy, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return sdk.PlacementPolicy{}, &FileReadError{Path: path, Err: err}
	}
	return sdk.ParsePlacementPolicy(raw)
}

// placementPolicyOutput renders a TenantPlacementPolicy with the policy as
// JSON rather than base64.
type placementPolicyOutput struct {
	TenantID string `json:"tenant_id" yaml:"tenant_id"`
	Found    bool   `json:"found" yaml:"found"`
	Policy   any    `json:"policy,omitempty" yaml:"policy,omitempty"`
}

func printTenantPlacementPolicy(r *transport.TenantPlacementPolicy) error {
	out := &placementPolicyOutput{TenantID: r.TenantID, Found: r.Found}
	if len(r.Policy) > 0 {
		if err := json.Unmarshal(r.Policy, &out.Policy); err != nil {
			return err
		}
	}
	switch outputFormat {
	case "json":
		return printJSON(out)
	case "yaml":
		return printYAML(out)
	default:
		_, _ = fmt.Fprintf(outputWriter, "Tenant:  %s\n", out.TenantID)
		_, _ = fmt.Fprintf(outputWriter, "Found:   %t\n", out.Found)
		if out.Found {
			_, _ = fmt.Fprintf(outputWriter, "Policy:  %s\n", r.Policy)
		}
		return nil
	}
}
