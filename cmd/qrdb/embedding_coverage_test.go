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

//go:build !integration

// embedding_coverage_test.go covers the printEmbedResponse helper and the
// embedding models subcommand via a mock embedding client.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ---------------------------------------------------------------------------
// printEmbedResponse – one test per output format
// ---------------------------------------------------------------------------

func TestPrintEmbedResponse_Table(t *testing.T) {
	var buf bytes.Buffer
	savedWriter := outputWriter
	savedFormat := outputFormat
	outputWriter = &buf
	outputFormat = "table"
	defer func() {
		outputWriter = savedWriter
		outputFormat = savedFormat
	}()

	embeddings := [][]float32{{0.1, 0.2, 0.3}, {0.4, 0.5, 0.6}}
	if err := printEmbedResponse(embeddings, "text-embed-3", false); err != nil {
		t.Fatalf("printEmbedResponse table: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "text-embed-3") {
		t.Errorf("expected model name in output, got: %q", out)
	}
	if !strings.Contains(out, "count:  2\n") {
		t.Errorf("expected count=2 in output, got: %q", out)
	}
	if !strings.Contains(out, "dims:   3\n") {
		t.Errorf("expected dims=3 in output, got: %q", out)
	}
}

func TestPrintEmbedResponse_Table_Empty(t *testing.T) {
	var buf bytes.Buffer
	savedWriter := outputWriter
	savedFormat := outputFormat
	outputWriter = &buf
	outputFormat = "table"
	defer func() {
		outputWriter = savedWriter
		outputFormat = savedFormat
	}()

	// Empty embeddings → dims=0
	if err := printEmbedResponse(nil, "model-x", true); err != nil {
		t.Fatalf("printEmbedResponse empty: %v", err)
	}
	out := buf.String()
	if want := "model:  model-x\ncount:  0\ndims:   0\ncached: true\n"; out != want {
		t.Errorf("output = %q, want %q", out, want)
	}
}

func TestPrintEmbedResponse_JSON(t *testing.T) {
	var buf bytes.Buffer
	savedWriter := outputWriter
	savedFormat := outputFormat
	outputWriter = &buf
	outputFormat = "json"
	defer func() {
		outputWriter = savedWriter
		outputFormat = savedFormat
	}()

	embeddings := [][]float32{{1.0, 2.0}}
	if err := printEmbedResponse(embeddings, "embed-model", false); err != nil {
		t.Fatalf("printEmbedResponse json: %v", err)
	}
	var got struct {
		Embeddings [][]float32 `json:"embeddings"`
		Model      string      `json:"model"`
		Cached     bool        `json:"cached"`
	}
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatalf("output is not JSON: %v", err)
	}
	if got.Model != "embed-model" || got.Cached || !reflect.DeepEqual(got.Embeddings, embeddings) {
		t.Errorf("printed response = %+v, want the given embeddings and model", got)
	}
}

func TestPrintEmbedResponse_YAML(t *testing.T) {
	var buf bytes.Buffer
	savedWriter := outputWriter
	savedFormat := outputFormat
	outputWriter = &buf

	outputFormat = "yaml"
	defer func() {
		outputWriter = savedWriter
		outputFormat = savedFormat
	}()

	embeddings := [][]float32{{0.5}}
	if err := printEmbedResponse(embeddings, "y-model", true); err != nil {
		t.Fatalf("printEmbedResponse yaml: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "model: y-model\n") {
		t.Errorf("expected 'model' in YAML output, got: %q", out)
	}
}

// ---------------------------------------------------------------------------
// newEmbeddingModelsCmd – success with mock embedding service
// ---------------------------------------------------------------------------

// mockEmbeddingSvc is a minimal EmbeddingServicer for testing.
type mockEmbeddingSvc struct {
	models []service.ModelInfo
	err    error
}

func (m *mockEmbeddingSvc) Embed(_ context.Context, req *service.EmbedRequest) (*service.EmbedResponse, error) {
	embeddings := make([][]float32, len(req.Texts))
	for i := range embeddings {
		embeddings[i] = []float32{0.1, 0.2, 0.3}
	}
	return &service.EmbedResponse{Embeddings: embeddings, Model: "test-model"}, nil
}
func (m *mockEmbeddingSvc) BatchEmbed(_ context.Context, req *service.BatchEmbedRequest) (*service.BatchEmbedResponse, error) {
	embeddings := make([][]float32, len(req.Texts))
	for i := range embeddings {
		embeddings[i] = []float32{0.1, 0.2, 0.3}
	}
	return &service.BatchEmbedResponse{Embeddings: embeddings, Model: "test-model"}, nil
}
func (m *mockEmbeddingSvc) ListModels(_ context.Context, _ *service.ListEmbeddingModelsRequest) (*service.ListEmbeddingModelsResponse, error) {
	if m.err != nil {
		return nil, m.err
	}
	return &service.ListEmbeddingModelsResponse{Models: m.models}, nil
}
func (m *mockEmbeddingSvc) RegisterProvider(_ string, _ service.EmbeddingProvider) error { return nil }
func (m *mockEmbeddingSvc) DeregisterProvider(_ string) error                            { return nil }
func (m *mockEmbeddingSvc) Close() error                                                 { return nil }

var _ service.EmbeddingServicer = (*mockEmbeddingSvc)(nil)

func TestEmbeddingEmbedCmd_Success(t *testing.T) {
	svc := &mockEmbeddingSvc{}
	tr, err := embedded.New(newMockKVService(), newMockAdminService(),
		embedded.WithEmbeddingService(svc),
	)
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := sdkClient.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	oldClient := client
	client = sdkClient
	t.Cleanup(func() {
		_ = sdkClient.Close()
		client = oldClient
	})

	cmd := newEmbeddingEmbedCmd()
	out, err := executeCommand(cmd, "hello world")
	if err != nil {
		t.Fatalf("embedding embed: %v", err)
	}
	if want := "model:  test-model\ncount:  1\ndims:   3\n"; !strings.Contains(out, want) {
		t.Errorf("output = %q, want it to contain %q", out, want)
	}
}

func TestEmbeddingBatchCmd_Success(t *testing.T) {
	svc := &mockEmbeddingSvc{}
	tr, err := embedded.New(newMockKVService(), newMockAdminService(),
		embedded.WithEmbeddingService(svc),
	)
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := sdkClient.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	oldClient := client
	client = sdkClient
	t.Cleanup(func() {
		_ = sdkClient.Close()
		client = oldClient
	})

	cmd := newEmbeddingBatchCmd()
	out, err := executeCommand(cmd, "file1.txt")
	if err != nil {
		t.Fatalf("embedding batch: %v", err)
	}
	if want := "model:  test-model\ncount:  1\ndims:   3\n"; !strings.Contains(out, want) {
		t.Errorf("output = %q, want it to contain %q", out, want)
	}
}

func TestEmbeddingModelsCmd_Table(t *testing.T) {
	svc := &mockEmbeddingSvc{
		models: []service.ModelInfo{
			{Name: "text-embed-3-small", Dimensions: 1536, MaxTokens: 8191},
			{Name: "text-embed-3-large", Dimensions: 3072, MaxTokens: 8191},
		},
	}
	tr, err := embedded.New(newMockKVService(), newMockAdminService(),
		embedded.WithEmbeddingService(svc),
	)
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := sdkClient.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	oldClient := client
	client = sdkClient
	t.Cleanup(func() {
		_ = sdkClient.Close()
		client = oldClient
	})

	cmd := newEmbeddingModelsCmd()
	out, err := executeCommand(cmd)
	if err != nil {
		t.Fatalf("embedding models: %v", err)
	}
	if !strings.Contains(out, "text-embed-3-small") {
		t.Errorf("expected model name in output, got: %q", out)
	}
}
