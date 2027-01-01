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
	"context"
	"encoding/base64"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

const (
	// vlogLogArg describes the log name every per-log tool takes.
	vlogLogArg = "The log's name within the session's database."
)

// vlogTools returns the MCP tool registrations for the verifiable log. Every
// result is the JSON body of sdk/go/transport/vlogwire, byte fields base64-encoded,
// and every log is named within the session's database.
func vlogTools(svc service.LogService) []serverTool {
	return []serverTool{
		{Tool: toolVlogCreate(), Perm: permission.VlogCreate, Handler: handleVlogCreate(svc)},
		{Tool: toolVlogList(), Perm: permission.VlogList, Handler: handleVlogList(svc)},
		{Tool: toolVlogAppend(), Perm: permission.VlogAppend, Handler: handleVlogAppend(svc)},
		{Tool: toolVlogGet(), Perm: permission.VlogGet, Handler: handleVlogGet(svc)},
		{Tool: toolVlogProveInclusion(), Perm: permission.VlogProof, Handler: handleVlogProveInclusion(svc)},
		{Tool: toolVlogProveConsistency(), Perm: permission.VlogProof, Handler: handleVlogProveConsistency(svc)},
		{Tool: toolVlogHead(), Perm: permission.VlogHead, Handler: handleVlogHead(svc)},
		{Tool: toolVlogSignHead(), Perm: permission.VlogSignHead, Handler: handleVlogSignHead(svc)},
		{Tool: toolVlogAddCosignatures(), Perm: permission.VlogCosign, Handler: handleVlogAddCosignatures(svc)},
		{Tool: toolVlogWatchCreate(), Perm: permission.VlogWatchManage, Handler: handleVlogWatchCreate(svc)},
		{Tool: toolVlogWatchList(), Perm: permission.VlogWatchManage, Handler: handleVlogWatchList(svc)},
		{Tool: toolVlogWatchDelete(), Perm: permission.VlogWatchManage, Handler: handleVlogWatchDelete(svc)},
		{Tool: toolVlogCosign(), Perm: permission.VlogCosign, Handler: handleVlogCosign(svc)},
		{Tool: toolVlogRotateKey(), Perm: permission.VlogSignHead, Handler: handleVlogRotateKey(svc)},
		{Tool: toolVlogExpireBodies(), Perm: permission.VlogExpire, Handler: handleVlogExpireBodies(svc)},
	}
}

// vlogTool builds a log tool's schema: the tenant and log arguments every
// per-log tool takes, then opts.
func vlogTool(name, description string, opts ...mcp.ToolOption) mcp.Tool {
	all := append([]mcp.ToolOption{
		mcp.WithDescription(description),
		mcp.WithString("log", mcp.Required(), mcp.Description(vlogLogArg)),
	}, opts...)
	return mcp.NewTool(name, all...)
}

// vlogRef reads the log a request names. A non-nil result is the tool error
// to return.
func vlogRef(ctx context.Context, req mcp.CallToolRequest) (service.LogRef, *mcp.CallToolResult) {
	log, present := req.GetArguments()["log"].(string)
	if !present {
		return service.LogRef{}, mcp.NewToolResultError((&RequiredParameterError{Parameter: "log"}).Error())
	}
	return service.LogRef{
		Database: tenant.DatabaseFromContext(ctx),
		Log:      log,
	}, nil
}

// vlogCall reads the log a request names, calls the service and renders the
// result. It is the one body every per-log tool shares.
func vlogCall[Res any](ctx context.Context, req mcp.CallToolRequest, tool string, call func(service.LogRef) (Res, error)) (*mcp.CallToolResult, error) {
	ref, failure := vlogRef(ctx, req)
	if failure != nil {
		return failure, nil
	}
	res, err := call(ref)
	if err != nil {
		return nil, &ToolError{Tool: tool, Err: err}
	}
	return toolJSONResult(tool, res)
}

func toolVlogCreate() mcp.Tool {
	return vlogTool("qrdb_vlog_create",
		"Create a verifiable log: an append-only RFC 9162 Merkle tree whose heads are signed as C2SP checkpoints.",
		mcp.WithString("origin", mcp.Required(), mcp.Description("The log's identity, the first line of every checkpoint: non-empty UTF-8 with no control characters.")),
		mcp.WithArray("verifier_keys", mcp.WithStringItems(), mcp.Description("Optional keys a checkpoint's signature is checked against, opaque to the server.")),
		mcp.WithBoolean("allow_expire_bodies", mcp.Description("Permit qrdb_vlog_expire_bodies on the log. Fixed at creation.")),
		mcp.WithString("signing_key_type", mcp.Description("Optional first head-signing key type: ed25519 or ecdsa-p256-sha256. Without one the log has no key and qrdb_vlog_sign_head refuses it.")),
		mcp.WithArray("cosigners", mcp.Description("Optional co-signer keys whose cosignatures a checkpoint counts."), mcp.Items(map[string]any{
			"type":     "object",
			"required": []string{"name", "type", "party", "public_key"},
			"properties": map[string]any{
				"name":       map[string]any{"type": "string", "description": "The cosigner name its signature lines carry."},
				"type":       map[string]any{"type": "string", "description": "ed25519 or ml-dsa-44."},
				"party":      map[string]any{"type": "string", "description": "Who holds the key. The threshold counts parties."},
				"public_key": map[string]any{"type": "string", "description": "The public key, base64-encoded (RFC 4648)."},
			},
		})),
		mcp.WithNumber("cosign_threshold", mcp.Description("How many parties must cosign a checkpoint, each with every key it has.")),
	)
}

// vlogCosignersArgs is the co-signer part of a create call.
type vlogCosignersArgs struct {
	Cosigners       []vlog.CosignerKey `json:"cosigners"`
	CosignThreshold int                `json:"cosign_threshold"`
}

func handleVlogCreate(svc service.LogService) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		verifierKeys, err := stringListArg(req, "verifier_keys")
		if err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		var cosign vlogCosignersArgs
		if err := wire.DecodeArgs(req.GetArguments(), &cosign); err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		return vlogCall(ctx, req, "qrdb_vlog_create", func(ref service.LogRef) (*vlogwire.CreateResult, error) {
			resp, err := svc.CreateLog(ctx, &service.CreateLogRequest{
				LogRef:            ref,
				Origin:            mcp.ParseString(req, "origin", ""),
				VerifierKeys:      verifierKeys,
				AllowExpireBodies: mcp.ParseBoolean(req, "allow_expire_bodies", false),
				SigningKeyType:    vlog.SignatureType(mcp.ParseString(req, "signing_key_type", "")),
				Cosigners:         cosign.Cosigners,
				CosignThreshold:   cosign.CosignThreshold,
			})
			if err != nil {
				return nil, err
			}
			return vlogwire.Create(resp.ID, resp.Key), nil
		})
	}
}

func toolVlogList() mcp.Tool {
	return mcp.NewTool("qrdb_vlog_list",
		mcp.WithDescription("List the verifiable logs of the session's database."),
	)
}

func handleVlogList(svc service.LogService) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		resp, err := svc.ListLogs(ctx, &service.ListLogsRequest{
			Database: tenant.DatabaseFromContext(ctx),
		})
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_vlog_list", Err: err}
		}
		return toolJSONResult("qrdb_vlog_list", vlogwire.List(resp.Logs))
	}
}

func toolVlogAppend() mcp.Tool {
	return vlogTool("qrdb_vlog_append",
		"Append entries to a verifiable log as one batch. Entries are never changed or removed once appended.",
		mcp.WithArray("entries", mcp.Required(), mcp.WithStringItems(), mcp.Description("The entry bodies, each base64-encoded (RFC 4648).")),
	)
}

func handleVlogAppend(svc service.LogService) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		entries, failure := vlogEntriesArg(req)
		if failure != nil {
			return failure, nil
		}
		return vlogCall(ctx, req, "qrdb_vlog_append", func(ref service.LogRef) (*vlogwire.AppendResult, error) {
			resp, err := svc.Append(ctx, &service.AppendRequest{LogRef: ref, Entries: entries})
			if err != nil {
				return nil, err
			}
			return &vlogwire.AppendResult{FirstIndex: resp.FirstIndex, Count: resp.Count}, nil
		})
	}
}

// vlogEntriesArg decodes the required "entries" argument, an array of base64
// strings. A non-nil result is the tool error to return.
func vlogEntriesArg(req mcp.CallToolRequest) ([][]byte, *mcp.CallToolResult) {
	if _, present := req.GetArguments()["entries"]; !present {
		return nil, mcp.NewToolResultError((&RequiredParameterError{Parameter: "entries"}).Error())
	}
	raw, err := stringListArg(req, "entries")
	if err != nil {
		return nil, mcp.NewToolResultError(err.Error())
	}
	entries := make([][]byte, len(raw))
	for i, s := range raw {
		if entries[i], err = base64.StdEncoding.DecodeString(s); err != nil {
			return nil, mcp.NewToolResultError((&ValueDecodeError{Field: "entries", Err: err}).Error())
		}
	}
	return entries, nil
}

func toolVlogGet() mcp.Tool {
	return vlogTool("qrdb_vlog_get",
		"Read consecutive entries of a verifiable log. An expired entry carries no body.",
		mcp.WithNumber("from", mcp.Description("The index of the first entry to read. Default 0.")),
		mcp.WithNumber("limit", mcp.Description("Optional maximum number of entries. Outside 1 to the server's page maximum reads the maximum.")),
	)
}

func handleVlogGet(svc service.LogService) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return vlogCall(ctx, req, "qrdb_vlog_get", func(ref service.LogRef) (*vlogwire.GetResult, error) {
			resp, err := svc.GetEntries(ctx, &service.GetEntriesRequest{
				LogRef: ref,
				From:   mcp.ParseUInt64(req, "from", 0),
				Limit:  mcp.ParseInt(req, "limit", 0),
			})
			if err != nil {
				return nil, err
			}
			return vlogwire.Get(resp.Entries), nil
		})
	}
}

func toolVlogProveInclusion() mcp.Tool {
	return vlogTool("qrdb_vlog_prove_inclusion",
		"Prove the entry at index is in the log's tree of size entries (RFC 9162 §2.1.3).",
		mcp.WithNumber("index", mcp.Required(), mcp.Description("The entry's index.")),
		mcp.WithNumber("size", mcp.Required(), mcp.Description("The tree size the proof is against.")),
	)
}

func handleVlogProveInclusion(svc service.LogService) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return vlogCall(ctx, req, "qrdb_vlog_prove_inclusion", func(ref service.LogRef) (*vlogwire.InclusionProof, error) {
			resp, err := svc.ProveInclusion(ctx, &service.InclusionRequest{
				LogRef: ref,
				Index:  mcp.ParseUInt64(req, "index", 0),
				Size:   mcp.ParseUInt64(req, "size", 0),
			})
			if err != nil {
				return nil, err
			}
			return &vlogwire.InclusionProof{Index: resp.Index, Size: resp.Size, Hashes: resp.Hashes}, nil
		})
	}
}

func toolVlogProveConsistency() mcp.Tool {
	return vlogTool("qrdb_vlog_prove_consistency",
		"Prove the log's tree of size1 entries is a prefix of its tree of size2 entries (RFC 9162 §2.1.4).",
		mcp.WithNumber("size1", mcp.Required(), mcp.Description("The earlier tree size.")),
		mcp.WithNumber("size2", mcp.Required(), mcp.Description("The later tree size.")),
	)
}

func handleVlogProveConsistency(svc service.LogService) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return vlogCall(ctx, req, "qrdb_vlog_prove_consistency", func(ref service.LogRef) (*vlogwire.ConsistencyProof, error) {
			resp, err := svc.ProveConsistency(ctx, &service.ConsistencyRequest{
				LogRef: ref,
				Size1:  mcp.ParseUInt64(req, "size1", 0),
				Size2:  mcp.ParseUInt64(req, "size2", 0),
			})
			if err != nil {
				return nil, err
			}
			return &vlogwire.ConsistencyProof{Size1: resp.Size1, Size2: resp.Size2, Hashes: resp.Hashes}, nil
		})
	}
}

func toolVlogHead() mcp.Tool {
	return vlogTool("qrdb_vlog_head", "Report a verifiable log's current tree head and its latest checkpoint, with the co-signers whose cosignatures it carries.",
		mcp.WithBoolean("cosigned", mcp.Description("Answer the newest checkpoint that meets the log's cosign threshold instead of the latest one.")),
	)
}

func handleVlogHead(svc service.LogService) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		// A malformed value is refused: read as false, it would answer the
		// latest checkpoint to a caller that asked for a cosigned one.
		var args struct {
			Cosigned bool `json:"cosigned"`
		}
		if err := wire.DecodeArgs(req.GetArguments(), &args); err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		return vlogCall(ctx, req, "qrdb_vlog_head", func(ref service.LogRef) (*vlogwire.Head, error) {
			resp, err := svc.Head(ctx, &service.HeadRequest{LogRef: ref, Cosigned: args.Cosigned})
			if err != nil {
				return nil, err
			}
			return vlogwire.HeadOf(resp.Head, resp.Report), nil
		})
	}
}

func toolVlogSignHead() mcp.Tool {
	return vlogTool("qrdb_vlog_sign_head", "Sign a verifiable log's current tree head and record it as a C2SP checkpoint.")
}

func handleVlogSignHead(svc service.LogService) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return vlogCall(ctx, req, "qrdb_vlog_sign_head", func(ref service.LogRef) (*vlogwire.SignHeadResult, error) {
			resp, err := svc.SignHead(ctx, &service.SignHeadRequest{LogRef: ref})
			if err != nil {
				return nil, err
			}
			return &vlogwire.SignHeadResult{Head: resp.Head, Checkpoint: resp.Checkpoint}, nil
		})
	}
}

func toolVlogAddCosignatures() mcp.Tool {
	return vlogTool("qrdb_vlog_add_cosignatures",
		"Add the cosignature lines of a checkpoint to the one the log stores at its size. A line counts only when it verifies under a co-signer key of the log.",
		mcp.WithString("checkpoint", mcp.Required(), mcp.Description("The log's checkpoint with the cosignature lines, a C2SP signed note, base64-encoded (RFC 4648).")),
	)
}

func handleVlogAddCosignatures(svc service.LogService) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		encoded, present := req.GetArguments()["checkpoint"].(string)
		if !present {
			return mcp.NewToolResultError((&RequiredParameterError{Parameter: "checkpoint"}).Error()), nil
		}
		checkpoint, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return mcp.NewToolResultError((&ValueDecodeError{Field: "checkpoint", Err: err}).Error()), nil
		}
		return vlogCall(ctx, req, "qrdb_vlog_add_cosignatures", func(ref service.LogRef) (*vlogwire.AddCosignaturesResult, error) {
			resp, err := svc.AddCosignatures(ctx, &service.AddCosignaturesRequest{LogRef: ref, Checkpoint: checkpoint})
			if err != nil {
				return nil, err
			}
			return &vlogwire.AddCosignaturesResult{Checkpoint: resp.Checkpoint, Report: vlogwire.Report(resp.Report)}, nil
		})
	}
}

// vlogWatchCall decodes a call's arguments into a Req, calls the service and
// renders the result. A watch names a log by its origin, not one of the
// session's database, so these tools take no log argument.
func vlogWatchCall[Req, Res any](tool string, call func(context.Context, Req) (Res, error)) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args Req
		if err := wire.DecodeArgs(req.GetArguments(), &args); err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		res, err := call(ctx, args)
		if err != nil {
			return nil, &ToolError{Tool: tool, Err: err}
		}
		return toolJSONResult(tool, res)
	}
}

func toolVlogWatchCreate() mcp.Tool {
	return mcp.NewTool("qrdb_vlog_watch_create",
		mcp.WithDescription("Watch another verifiable log, so that qrdb_vlog_cosign cosigns its checkpoints. The server makes the co-signer keys and answers their public keys."),
		mcp.WithString("origin", mcp.Required(), mcp.Description("The origin line of the log's checkpoints.")),
		mcp.WithString("log_key_name", mcp.Required(), mcp.Description("The key name of the log's own signature line.")),
		mcp.WithArray("log_keys", mcp.Required(), mcp.WithStringItems(), mcp.Description("The public keys trusted for the log, PKIX DER, base64-encoded (RFC 4648).")),
		mcp.WithArray("cosigners", mcp.Required(), mcp.Description("The co-signer keys to make."), mcp.Items(map[string]any{
			"type":     "object",
			"required": []string{"name"},
			"properties": map[string]any{
				"name": map[string]any{"type": "string", "description": "The cosigner name its signature lines carry."},
				"type": map[string]any{"type": "string", "description": "ml-dsa-44, the default, or ed25519."},
			},
		})),
	)
}

func toolVlogWatchList() mcp.Tool {
	return mcp.NewTool("qrdb_vlog_watch_list",
		mcp.WithDescription("List the tenant's watches of other verifiable logs, each with the last checkpoint cosigned."),
	)
}

func toolVlogWatchDelete() mcp.Tool {
	return mcp.NewTool("qrdb_vlog_watch_delete",
		mcp.WithDescription("End the watch of a verifiable log and remove its software co-signer keys. A later watch of the same log has new keys."),
		mcp.WithString("origin", mcp.Required(), mcp.Description("The origin line of the log's checkpoints.")),
	)
}

func toolVlogCosign() mcp.Tool {
	return mcp.NewTool("qrdb_vlog_cosign",
		mcp.WithDescription("Cosign a checkpoint of a watched log. It is refused unless a key trusted for the log signed it and it extends the last checkpoint cosigned."),
		mcp.WithString("checkpoint", mcp.Required(), mcp.Description("The log's signed checkpoint, a C2SP signed note, base64-encoded (RFC 4648).")),
		mcp.WithNumber("old_size", mcp.Description("The size cosigned last, 0 for none.")),
		mcp.WithArray("consistency", mcp.WithStringItems(), mcp.Description("The consistency proof from old_size to the checkpoint's size: hashes, base64-encoded (RFC 4648).")),
	)
}

func handleVlogWatchCreate(svc service.LogService) mcpserver.ToolHandlerFunc {
	return vlogWatchCall("qrdb_vlog_watch_create", func(ctx context.Context, p vlogwire.WatchCreateRequest) (*vlog.Watch, error) {
		return svc.CreateWatch(ctx, &service.CreateWatchRequest{Watch: p.Watch()})
	})
}

func handleVlogWatchList(svc service.LogService) mcpserver.ToolHandlerFunc {
	return vlogWatchCall("qrdb_vlog_watch_list", func(ctx context.Context, _ vlogwire.WatchListRequest) (*vlogwire.WatchListResult, error) {
		watches, err := svc.ListWatches(ctx, &service.ListWatchesRequest{})
		if err != nil {
			return nil, err
		}
		return vlogwire.WatchList(watches), nil
	})
}

func handleVlogWatchDelete(svc service.LogService) mcpserver.ToolHandlerFunc {
	return vlogWatchCall("qrdb_vlog_watch_delete", func(ctx context.Context, p vlogwire.WatchDeleteRequest) (*vlogwire.WatchDeleteResult, error) {
		err := svc.DeleteWatch(ctx, &service.DeleteWatchRequest{Origin: p.Origin})
		if err != nil {
			return nil, err
		}
		return &vlogwire.WatchDeleteResult{}, nil
	})
}

func handleVlogCosign(svc service.LogService) mcpserver.ToolHandlerFunc {
	return vlogWatchCall("qrdb_vlog_cosign", func(ctx context.Context, p vlogwire.CosignRequest) (*vlogwire.CosignResult, error) {
		resp, err := svc.Cosign(ctx, &service.CosignRequest{Checkpoint: p.Checkpoint, OldSize: p.OldSize, Consistency: p.Consistency})
		if err != nil {
			return nil, err
		}
		return &vlogwire.CosignResult{Signatures: resp.Signatures}, nil
	})
}

func toolVlogRotateKey() mcp.Tool {
	return vlogTool("qrdb_vlog_rotate_key",
		"Rotate a verifiable log's head-signing key: append a new key to the log's verifier keys. Every head is signed by it from then on; checkpoints signed before still verify under the key they name.",
		mcp.WithString("signing_key_type", mcp.Required(), mcp.Description("The new key's type: ed25519 or ecdsa-p256-sha256.")),
	)
}

func handleVlogRotateKey(svc service.LogService) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return vlogCall(ctx, req, "qrdb_vlog_rotate_key", func(ref service.LogRef) (*vlogwire.RotateKeyResult, error) {
			resp, err := svc.RotateKey(ctx, &service.RotateKeyRequest{
				LogRef:         ref,
				SigningKeyType: vlog.SignatureType(mcp.ParseString(req, "signing_key_type", "")),
			})
			if err != nil {
				return nil, err
			}
			return &vlogwire.RotateKeyResult{Key: vlogwire.Key(resp.Key)}, nil
		})
	}
}

func toolVlogExpireBodies() mcp.Tool {
	return vlogTool("qrdb_vlog_expire_bodies",
		"Remove the bodies of a verifiable log's entries below cutoff. Their leaf hashes, and so every proof, stay. Refused unless the log was created with allow_expire_bodies.",
		mcp.WithNumber("cutoff", mcp.Required(), mcp.Description("Entries below this index lose their bodies.")),
	)
}

func handleVlogExpireBodies(svc service.LogService) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return vlogCall(ctx, req, "qrdb_vlog_expire_bodies", func(ref service.LogRef) (*vlogwire.ExpireResult, error) {
			resp, err := svc.ExpireBodies(ctx, &service.ExpireBodiesRequest{LogRef: ref, Cutoff: mcp.ParseUInt64(req, "cutoff", 0)})
			if err != nil {
				return nil, err
			}
			return &vlogwire.ExpireResult{Expired: resp.Expired}, nil
		})
	}
}
