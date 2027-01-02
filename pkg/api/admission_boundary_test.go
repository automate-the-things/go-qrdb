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

const modulePkg = "github.com/jeremyhahn/go-qrdb/pkg/"

// admissionPackage says which identifiers of a package that decides or
// throttles calls a transport may use.
type admissionPackage struct {
	// allowed are the only identifiers a transport may use. It is ignored
	// when denied is set.
	allowed []string
	// denied are the identifiers a transport may not use, in a package whose
	// other identifiers it needs.
	denied []string
}

func (p admissionPackage) permits(name string) bool {
	if p.denied != nil {
		return !slices.Contains(p.denied, name)
	}
	return slices.Contains(p.allowed, name)
}

var admissionPackages = map[string]admissionPackage{
	// The MCP listener reads the rules it is given to refuse one it cannot
	// enforce. It charges none.
	modulePkg + "ratelimit": {allowed: []string{"Registry", "UnenforcedMethodRuleError"}},
	modulePkg + "auth/rbac": {},
	// The document the policy handlers store and return.
	modulePkg + "auth/abac":   {allowed: []string{"Policy"}},
	modulePkg + "auth/wiring": {},
	modulePkg + "auth":        {denied: []string{"Authorizer", "NoopAuthorizer"}},
	// A transport admits through the middleware it is given and builds none.
	modulePkg + "auth/middleware": {denied: []string{"New", "WithRateLimiter", "WithRateLimitPolicies"}},
}

// decisionMethods are the methods of the limiter, the authorizer and the rule
// registry that decide a call, and those of the auth middleware that hand one
// of them out or charge it outside Admit.
var decisionMethods = []string{"Allow", "Authorize", "Authorizer", "CheckLoginRateLimit", "LookupMethod"}

// admissionAdapters names, for each transport package, the auth middleware's
// functions it admits calls through. Each of them calls AuthMiddleware.Admit.
var admissionAdapters = map[string][]string{
	"grpc": {"UnaryInterceptorOn", "StreamInterceptorOn"},
	"unix": {"UnaryInterceptorOn", "StreamInterceptorOn"},
	"rest": {"RESTMiddleware", "Admit"},
	"quic": {"AuthorizeQUIC", "Admit"},
	"mcp":  {"AuthorizeMCP"},
}

// notTransportCode are the directories below the transport packages that hold
// no code of a transport.
var notTransportCode = map[string]string{
	"grpc/grpctest": "test support: builds the middleware its tests run a server on",
	"grpc/proto":    "generated: the Authorize RPC's own client and server",
}

// admissionUse is what a source file does about admission.
type admissionUse struct {
	// violations are its uses of the limiter or the authorizer.
	violations []string
	// calls are the names of the functions and methods it calls.
	calls map[string]bool
}

// findAdmissionUse returns what the file name does about admission.
func findAdmissionUse(name string, fset *token.FileSet, file *ast.File) (admissionUse, error) {
	use := admissionUse{calls: make(map[string]bool)}
	imported := make(map[string]string, len(file.Imports))
	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return use, err
		}
		local := path.Base(importPath)
		if spec.Name != nil {
			local = spec.Name.Name
		}
		if _, guarded := admissionPackages[importPath]; guarded && local == "." {
			return use, fmt.Errorf("dot import of %s hides its uses", importPath)
		}
		imported[local] = importPath
	}
	ast.Inspect(file, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
				use.calls[sel.Sel.Name] = true
			}
		}
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if id, ok := sel.X.(*ast.Ident); ok {
			if importPath, isPackage := imported[id.Name]; isPackage {
				if p, guarded := admissionPackages[importPath]; guarded && !p.permits(sel.Sel.Name) {
					use.violations = append(use.violations, admissionViolation(name, fset, sel, id.Name+"."+sel.Sel.Name))
				}
				return true
			}
		}
		if slices.Contains(decisionMethods, sel.Sel.Name) {
			use.violations = append(use.violations, admissionViolation(name, fset, sel, "."+sel.Sel.Name))
		}
		return true
	})
	return use, nil
}

func admissionViolation(name string, fset *token.FileSet, sel *ast.SelectorExpr, expr string) string {
	return fmt.Sprintf("%s:%d: uses %s; a transport admits a call through AuthMiddleware.Admit and never reaches the limiter or the authorizer itself",
		name, fset.Position(sel.Pos()).Line, expr)
}

// TestTransports_CallOnlyAdmit holds every transport to the one admission
// decision, AuthMiddleware.Admit: each transport package admits through its
// adapter of it, and none uses the rate limiter or the authorizer directly,
// which would give one transport a policy the others do not have.
func TestTransports_CallOnlyAdmit(t *testing.T) {
	skipped := make(map[string]bool)
	for _, dir := range transportPackages {
		calls := make(map[string]bool)
		err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			name := filepath.ToSlash(p)
			if d.IsDir() {
				if _, skip := notTransportCode[name]; skip {
					skipped[name] = true
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				return nil
			}
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			use, err := findAdmissionUse(name, fset, file)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			for _, v := range use.violations {
				t.Error(v)
			}
			for c := range use.calls {
				calls[c] = true
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", dir, err)
		}
		if len(admissionAdapters[dir]) == 0 {
			t.Errorf("%s: name in admissionAdapters what it admits calls through", dir)
		}
		for _, adapter := range admissionAdapters[dir] {
			if !calls[adapter] {
				t.Errorf("%s: no call of %s; the transport no longer admits its calls through it", dir, adapter)
			}
		}
	}
	for dir := range notTransportCode {
		if !skipped[dir] {
			t.Errorf("%s: no such directory; remove it from notTransportCode", dir)
		}
	}
}

// TestAdmissionBoundary_Detection proves the admission test fails on each way
// a transport can reach the limiter or the authorizer, and passes what is no
// such use.
func TestAdmissionBoundary_Detection(t *testing.T) {
	const (
		ratelimitPkg = `"` + modulePkg + `ratelimit"`
		authPkg      = `"` + modulePkg + `auth"`
		mwPkg        = `authmw "` + modulePkg + `auth/middleware"`
	)
	tests := []struct {
		label   string
		imports string
		body    string
		want    int
	}{
		{"own limiter", ratelimitPkg, `_ = ratelimit.NewTokenBucketLimiter()`, 1},
		{"own limiter under an alias", `rl ` + ratelimitPkg, `_ = rl.NewTokenBucketLimiter()`, 1},
		{"limiter type", ratelimitPkg, `var _ ratelimit.Limiter`, 1},
		{"own rules", ratelimitPkg, `_ = ratelimit.NewRegistry()`, 1},
		{"call of an injected limiter", "", `s.limiter.Allow(ctx, "k", p)`, 1},
		{"limiter's method as a value", "", `allow := s.limiter.Allow; allow(ctx, "k", p)`, 1},
		{"lookup of a method rule", "", `s.rules.LookupMethod("/a.B/C")`, 1},
		{"login throttle", "", `s.authMW.CheckLoginRateLimit(ctx, "t", "p", perm)`, 1},
		{"call of an injected authorizer", "", `s.authz.Authorize(ctx, id, "kv", "get")`, 1},
		{"middleware's authorizer", "", `s.authMW.Authorizer().Authorize(ctx, id, "kv", "get")`, 2},
		{"authorizer type", authPkg, `var _ auth.Authorizer`, 1},
		{"authorizer that allows all", authPkg, `_ = auth.NoopAuthorizer{}`, 1},
		{"own RBAC", `"` + modulePkg + `auth/rbac"`, `_ = rbac.New(roles)`, 1},
		{"own ABAC", `"` + modulePkg + `auth/abac"`, `_ = abac.New(next)`, 1},
		{"own wiring", `"` + modulePkg + `auth/wiring"`, `wiring.BuildAuthorizer(cfg)`, 1},
		{"own middleware", mwPkg, `_ = authmw.New(nil)`, 1},

		{"admission", mwPkg, `s.authMW.Admit(ctx, authmw.Call{Transport: authmw.TransportREST})`, 0},
		{"identity", authPkg, `_ = auth.IdentityFromContext(ctx)`, 0},
		{"rules a listener checks", ratelimitPkg, `var r *ratelimit.Registry; _ = &ratelimit.UnenforcedMethodRuleError{}; r.FreezeMethods()`, 0},
		{"policy document", `"` + modulePkg + `auth/abac"`, `var _ abac.Policy`, 0},
		{"another package's limiter", `"golang.org/x/time/rate"`, `var _ rate.Limiter`, 0},
	}
	for _, tt := range tests {
		t.Run(tt.label, func(t *testing.T) {
			use, err := parseAdmissionUse(t, tt.imports, tt.body)
			if err != nil {
				t.Fatalf("findAdmissionUse: %v", err)
			}
			if len(use.violations) != tt.want {
				t.Fatalf("got %d violations, want %d: %v", len(use.violations), tt.want, use.violations)
			}
		})
	}

	if _, err := parseAdmissionUse(t, `. `+ratelimitPkg, `_ = NewRegistry()`); err == nil {
		t.Error("a dot import of the rate limiter was accepted")
	}
	use, err := parseAdmissionUse(t, "", `s.authMW.Admit(ctx, call); _ = s.authMW.AuthorizeMCP`)
	if err != nil {
		t.Fatalf("findAdmissionUse: %v", err)
	}
	if !use.calls["Admit"] || use.calls["AuthorizeMCP"] {
		t.Errorf("calls = %v, want Admit alone", use.calls)
	}
}

// parseAdmissionUse is findAdmissionUse of a file with one function of body.
func parseAdmissionUse(t *testing.T, imports, body string) (admissionUse, error) {
	t.Helper()
	const name = "x/file.go"
	fset := token.NewFileSet()
	src := "package x\nimport (" + imports + ")\nfunc f() {\n" + body + "\n}\n"
	file, err := parser.ParseFile(fset, name, src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return findAdmissionUse(name, fset, file)
}
