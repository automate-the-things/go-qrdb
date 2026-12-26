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

package api

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// wireProtocol is a protocol a transport speaks on the wire.
type wireProtocol string

const (
	protoGRPC wireProtocol = "gRPC"
	protoREST wireProtocol = "REST"
	protoMCP  wireProtocol = "MCP"
	protoQUIC wireProtocol = "QUIC"
	// protoHTTPS is an HTTP connection pool with no client over it. REST and
	// MCP both run on one, so it belongs to whichever of the two the file
	// speaks.
	protoHTTPS wireProtocol = "HTTPS"
)

// carries reports whether a file that speaks p may make a call of protocol c.
func (p wireProtocol) carries(c wireProtocol) bool {
	return p == c || (c == protoHTTPS && (p == protoREST || p == protoMCP))
}

// transportPackages are the packages held to the boundary, subpackages
// included.
var transportPackages = []string{"grpc", "unix", "rest", "quic", "mcp"}

// ownProtocolDialers names every file that may open a client connection, and
// the one protocol it may speak: its own transport's. They forward a request to
// the leader or to a replica on another node, or fetch from a peer. None may
// reach another transport.
var ownProtocolDialers = map[string]wireProtocol{
	"grpc/replica_forward.go":  protoGRPC,
	"rest/replica_forward.go":  protoREST,
	"rest/server.go":           protoREST,
	"rest/handlers.go":         protoREST,
	"quic/replica_forward.go":  protoQUIC,
	"mcp/forward_transport.go": protoMCP,
	"mcp/replica_forward.go":   protoMCP,
}

// clientPackage describes the client side of an imported package.
type clientPackage struct {
	// name is the package's name, for an import without an alias.
	name string
	// names maps the package's client identifiers to their protocol. A use of
	// one, other than as a pointer type, is a call into that protocol.
	names map[string]wireProtocol
	// calls, when set, is the protocol of a call of any function of the
	// package: the package is a client and nothing else.
	calls wireProtocol
}

const sdkTransport = "github.com/jeremyhahn/go-qrdb/sdk/go/transport/"

// quicPackage is the package whose Transport has the methods Dial and DialEarly.
const quicPackage = "github.com/quic-go/quic-go"

var clientPackages = map[string]clientPackage{
	"google.golang.org/grpc": {name: "grpc", names: map[string]wireProtocol{
		"Dial": protoGRPC, "DialContext": protoGRPC, "NewClient": protoGRPC,
	}},
	"net/http": {name: "http", names: map[string]wireProtocol{
		"Client": protoREST, "DefaultClient": protoREST,
		"Get": protoREST, "Head": protoREST, "Post": protoREST, "PostForm": protoREST,
		"NewRequest": protoREST, "NewRequestWithContext": protoREST,
		"Transport": protoHTTPS, "DefaultTransport": protoHTTPS,
	}},
	"net/http/httputil": {name: "httputil", names: map[string]wireProtocol{
		"ReverseProxy": protoREST, "NewSingleHostReverseProxy": protoREST,
	}},
	"golang.org/x/net/http2": {name: "http2", names: map[string]wireProtocol{"Transport": protoHTTPS}},
	quicPackage + "/http3":   {name: "http3", names: map[string]wireProtocol{"Transport": protoHTTPS}},
	quicPackage: {name: "quic", names: map[string]wireProtocol{
		"Dial": protoQUIC, "DialAddr": protoQUIC, "DialEarly": protoQUIC, "DialAddrEarly": protoQUIC,
	}},
	"github.com/mark3labs/mcp-go/client":           {name: "client", calls: protoMCP},
	"github.com/mark3labs/mcp-go/client/transport": {name: "transport", calls: protoMCP},

	// The SDK's transports are clients of this server.
	sdkTransport + "grpc":        {name: "grpc", calls: protoGRPC},
	sdkTransport + "unix":        {name: "unix", calls: protoGRPC},
	sdkTransport + "rest":        {name: "rest", calls: protoREST},
	sdkTransport + "quic":        {name: "quic", calls: protoQUIC},
	sdkTransport + "mcp":         {name: "mcp", calls: protoMCP},
	sdkTransport + "mcp/mcphttp": {name: "mcphttp", calls: protoMCP},
}

// protocolCall is one call into a protocol found in a source file.
type protocolCall struct {
	protocol wireProtocol
	expr     string
	line     int
}

// callFinder walks a file and records its calls into a protocol.
type callFinder struct {
	fset     *token.FileSet
	imported map[string]string // local name of every import -> path
	found    *[]protocolCall
	inMCP    bool // inside a call that builds an MCP client
}

// findProtocolCalls returns every call into a protocol in file.
func findProtocolCalls(fset *token.FileSet, file *ast.File) ([]protocolCall, error) {
	imported := make(map[string]string, len(file.Imports))
	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, err
		}
		pkg, client := clientPackages[importPath]
		local := path.Base(importPath)
		if client {
			local = pkg.name
		}
		if spec.Name != nil {
			local = spec.Name.Name
		}
		if client && local == "." {
			return nil, fmt.Errorf("dot import of %s hides its calls", importPath)
		}
		imported[local] = importPath
	}
	var found []protocolCall
	ast.Walk(callFinder{fset: fset, imported: imported, found: &found}, file)
	return found, nil
}

func (f callFinder) Visit(n ast.Node) ast.Visitor {
	switch n := n.(type) {
	case *ast.StarExpr:
		// A pointer to a client type holds a client and makes no call.
		if sel, ok := n.X.(*ast.SelectorExpr); ok && slices.Contains([]string{"Client", "Transport", "ReverseProxy"}, sel.Sel.Name) {
			return nil
		}
	case *ast.CallExpr:
		sel, ok := n.Fun.(*ast.SelectorExpr)
		if !ok {
			return f
		}
		pkgPath, isPackage := f.packageOf(sel)
		if isPackage {
			if p := clientPackages[pkgPath].calls; p != "" {
				f.record(sel, p)
				f.inMCP = f.inMCP || p == protoMCP
			}
			return f
		}
		// quic.Transport's Dial and DialEarly take a context, an address and
		// two configurations; net.Dialer's Dial takes two strings.
		if len(n.Args) == 4 && (sel.Sel.Name == "Dial" || sel.Sel.Name == "DialEarly") && f.imports(quicPackage) {
			f.record(sel, protoQUIC)
		}
	case *ast.SelectorExpr:
		pkgPath, ok := f.packageOf(n)
		if !ok {
			return f
		}
		p := clientPackages[pkgPath].names[n.Sel.Name]
		if p == protoREST && f.inMCP {
			// The HTTP client an MCP client is built on.
			p = protoMCP
		}
		if p != "" {
			f.record(n, p)
		}
	}
	return f
}

// packageOf returns the import path sel's operand names, if it is a package.
func (f callFinder) packageOf(sel *ast.SelectorExpr) (string, bool) {
	id, ok := sel.X.(*ast.Ident)
	if !ok {
		return "", false
	}
	pkgPath, ok := f.imported[id.Name]
	return pkgPath, ok
}

func (f callFinder) imports(pkgPath string) bool {
	for _, p := range f.imported {
		if p == pkgPath {
			return true
		}
	}
	return false
}

func (f callFinder) record(sel *ast.SelectorExpr, p wireProtocol) {
	expr := sel.Sel.Name
	if id, ok := sel.X.(*ast.Ident); ok {
		expr = id.Name + "." + expr
	}
	*f.found = append(*f.found, protocolCall{protocol: p, expr: expr, line: f.fset.Position(sel.Pos()).Line})
}

// boundaryViolations returns what is wrong with the calls of the file name:
// a call into a protocol the file may not speak, or an allowlist entry the
// file no longer needs.
func boundaryViolations(name string, calls []protocolCall, allowed map[string]wireProtocol) []string {
	own, listed := allowed[name]
	var out []string
	for _, c := range calls {
		switch {
		case !listed:
			out = append(out, fmt.Sprintf("%s:%d: %s calls %s; a transport calls the service's implementation in process and opens no client connection", name, c.line, c.expr, c.protocol))
		case !own.carries(c.protocol):
			out = append(out, fmt.Sprintf("%s:%d: %s calls %s; this file may speak only %s", name, c.line, c.expr, c.protocol, own))
		}
	}
	if listed && len(calls) == 0 {
		out = append(out, name+": opens no client connection any more; remove it from ownProtocolDialers")
	}
	return out
}

// TestTransports_NoCrossTransportCalls holds every transport to its own wire
// protocol: none proxies or tunnels a request to another transport. Only the
// files of ownProtocolDialers open a client connection, each in its own
// transport's protocol. Importing another transport's package is no violation:
// unix, QUIC and MCP call helpers of pkg/api/grpc in process.
func TestTransports_NoCrossTransportCalls(t *testing.T) {
	seen := make(map[string]bool)
	for _, dir := range transportPackages {
		err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
				return nil
			}
			name := filepath.ToSlash(p)
			seen[name] = true
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			calls, err := findProtocolCalls(fset, file)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			for _, v := range boundaryViolations(name, calls, ownProtocolDialers) {
				t.Error(v)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", dir, err)
		}
	}
	for name := range ownProtocolDialers {
		if !seen[name] {
			t.Errorf("%s: no such file; remove it from ownProtocolDialers", name)
		}
	}
}

// TestTransportBoundary_Detection proves the boundary test fails on each way
// one transport can call another, and passes what is no such call.
func TestTransportBoundary_Detection(t *testing.T) {
	const name = "x/file.go"
	tests := []struct {
		label   string
		own     wireProtocol // empty: the file is not listed
		imports string
		body    string
		want    int
	}{
		{"grpc.NewClient", "", `"google.golang.org/grpc"`, `grpc.NewClient("a")`, 1},
		{"grpc.Dial under an alias", "", `g "google.golang.org/grpc"`, `g.Dial("a")`, 1},
		{"http.Client", "", `"net/http"`, `_ = &http.Client{}`, 1},
		{"http.Client value", "", `"net/http"`, `var c http.Client; c.Get("a")`, 1},
		{"http.Get", "", `"net/http"`, `http.Get("a")`, 1},
		{"request for an injected client", "", `"net/http"`, `r, _ := http.NewRequest("GET", "a", nil); s.client.Do(r)`, 1},
		{"http.Transport", "", `"net/http"`, `_ = &http.Transport{}`, 1},
		{"reverse proxy", "", `"net/http/httputil"`, `_ = &httputil.ReverseProxy{}`, 1},
		{"MCP client", "", `"github.com/mark3labs/mcp-go/client"`, `client.NewStreamableHttpClient("a")`, 1},
		{"quic.DialAddr", "", `"github.com/quic-go/quic-go"`, `quic.DialAddr(ctx, "a", nil, nil)`, 1},
		{"quic.Transport.Dial", "", `quicgo "github.com/quic-go/quic-go"`, `tr.Dial(ctx, addr, nil, &quicgo.Config{})`, 1},
		{"SDK client", "", `"github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"`, `rest.New()`, 1},

		{"listed file, own protocol", protoGRPC, `"google.golang.org/grpc"`, `grpc.NewClient("a")`, 0},
		{"listed file, another protocol", protoREST, `"google.golang.org/grpc"`, `grpc.NewClient("a")`, 1},
		{"MCP client over HTTPS", protoMCP, `"net/http"; "github.com/mark3labs/mcp-go/client"`, `client.NewClient(f(&http.Client{}))`, 0},
		{"MCP file calling REST", protoMCP, `"net/http"; "github.com/mark3labs/mcp-go/client"`, `client.NewClient(f(&http.Client{})); http.Get("a")`, 1},
		{"HTTPS pool in a gRPC file", protoGRPC, `"net/http"`, `_ = &http.Transport{}`, 1},
		{"listed file that dials no more", protoREST, `"net/http"`, `_ = http.StatusOK`, 1},

		{"import and in-process call", "", `"github.com/jeremyhahn/go-qrdb/pkg/api/grpc"`, `grpc.NewServer()`, 0},
		{"pointer to a client type", "", `"net/http"`, `var _ *http.Client`, 0},
		{"net.Dialer.Dial", "", `"net"; "github.com/quic-go/quic-go"`, `d.Dial("tcp", "a")`, 0},
	}
	for _, tt := range tests {
		t.Run(tt.label, func(t *testing.T) {
			fset := token.NewFileSet()
			src := "package x\nimport (" + tt.imports + ")\nfunc f() {\n" + tt.body + "\n}\n"
			file, err := parser.ParseFile(fset, name, src, parser.SkipObjectResolution)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			calls, err := findProtocolCalls(fset, file)
			if err != nil {
				t.Fatalf("findProtocolCalls: %v", err)
			}
			allowed := map[string]wireProtocol{}
			if tt.own != "" {
				allowed[name] = tt.own
			}
			if got := boundaryViolations(name, calls, allowed); len(got) != tt.want {
				t.Errorf("got %d violations, want %d: %q", len(got), tt.want, got)
			}
		})
	}

	t.Run("dot import", func(t *testing.T) {
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, name, "package x\nimport . \"net/http\"\n", parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if _, err := findProtocolCalls(fset, file); err == nil {
			t.Error("a dot import of a client package was accepted")
		}
	})
}
