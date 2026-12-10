package buildgates

import (
	"slices"
	"strings"
	"testing"
)

// TestWebTierStartsWithoutDockerBuild pins #2178 on the real ci.yml:
// test-typescript runs setup-node on the hosted runner and uses no
// devcontainer image, so it needs preflight alone and starts beside
// docker-build instead of after its image build. It must still skip in
// exactly the runs it skipped in when it read docker-build's toolchain_image:
// a docs-only pull request, a held run, a proven push, a pr-proven run and a
// draft. The test evaluates both jobs' real `if:` over every combination of
// preflight's verdict and docs_only and the draft flag, and requires
// test-typescript to run exactly when docker-build would have run and its own
// docs-only, pr-proven and draft skips let it.
func TestWebTierStartsWithoutDockerBuild(t *testing.T) {
	wf := readCIWorkflow(t)
	web, ok := wf.Jobs["test-typescript"]
	if !ok {
		t.Fatal("ci.yml has no test-typescript job")
	}
	build, ok := wf.Jobs[codeTierImageJob]
	if !ok {
		t.Fatalf("ci.yml has no %s job", codeTierImageJob)
	}
	needs := needsList(web.Needs)
	if slices.Contains(needs, codeTierImageJob) {
		t.Errorf("test-typescript needs %s: it would wait for the image build it does not use", codeTierImageJob)
	}
	if !slices.Contains(needs, changesJob) {
		t.Errorf("test-typescript does not need %s: its `if:` would read no docs_only or verdict", changesJob)
	}
	if strings.Contains(web.If, "needs."+codeTierImageJob+".") {
		t.Errorf("test-typescript's `if:` reads %s's outputs, a job it no longer needs: %q", codeTierImageJob, web.If)
	}

	for _, verdict := range []string{"run", "pr-proven", "held", "proven"} {
		for _, docsOnly := range []string{"true", "false"} {
			for _, draft := range []bool{false, true} {
				env := ifEnv{
					"needs.preflight.outputs.verdict":   verdict,
					"needs.preflight.outputs.docs_only": docsOnly,
				}
				buildRuns, err := evalIf(build.If, env, draft)
				if err != nil {
					t.Fatalf("%s's `if:`: %v", codeTierImageJob, err)
				}
				// Today's rule: the job needed docker-build (so it ran only
				// when docker-build ran and set toolchain_image) and skipped
				// docs-only, pr-proven and draft runs itself.
				want := buildRuns && docsOnly != "true" && verdict != "pr-proven" && !draft
				got, err := evalIf(web.If, env, draft)
				if err != nil {
					t.Fatalf("test-typescript's `if:`: %v", err)
				}
				if got != want {
					t.Errorf("verdict=%s docs_only=%s draft=%v: test-typescript runs=%v, want %v (docker-build runs=%v)",
						verdict, docsOnly, draft, got, want, buildRuns)
				}
			}
		}
	}

	// The two runs the brief names: a docs-only pull request and a held run
	// skip test-typescript; an ordinary run starts it.
	for _, tc := range []struct {
		name string
		env  ifEnv
		want bool
	}{
		{"docs-only pull request", ifEnv{"needs.preflight.outputs.verdict": "run", "needs.preflight.outputs.docs_only": "true"}, false},
		{"held run", ifEnv{"needs.preflight.outputs.verdict": "held", "needs.preflight.outputs.docs_only": "false"}, false},
		{"code pull request", ifEnv{"needs.preflight.outputs.verdict": "run", "needs.preflight.outputs.docs_only": "false"}, true},
	} {
		got, err := evalIf(web.If, tc.env, false)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got != tc.want {
			t.Errorf("%s: test-typescript runs=%v, want %v", tc.name, got, tc.want)
		}
	}
}

// ifEnv maps an expression context path to its string value.
type ifEnv map[string]string

// evalIf evaluates a job's `if:` built from `(…)`, `&&`, `||`, `X == 'v'`,
// `X != 'v'` and `!github.event.pull_request.draft`. Anything else is an
// error, so a condition this test cannot read fails it rather than passing.
func evalIf(cond string, env ifEnv, draft bool) (bool, error) {
	c := strings.TrimSpace(cond)
	if s, ok := strings.CutPrefix(c, "${{"); ok {
		if s, ok := strings.CutSuffix(s, "}}"); ok {
			c = strings.TrimSpace(s)
		}
	}
	return evalExpr(c, env, draft)
}

func evalExpr(s string, env ifEnv, draft bool) (bool, error) {
	s = strings.TrimSpace(s)
	if alts := splitTop(s, " || "); len(alts) > 1 {
		for _, a := range alts {
			v, err := evalExpr(a, env, draft)
			if err != nil {
				return false, err
			}
			if v {
				return true, nil
			}
		}
		return false, nil
	}
	if parts := splitTop(s, " && "); len(parts) > 1 {
		for _, p := range parts {
			v, err := evalExpr(p, env, draft)
			if err != nil {
				return false, err
			}
			if !v {
				return false, nil
			}
		}
		return true, nil
	}
	if wrapped(s) {
		return evalExpr(s[1:len(s)-1], env, draft)
	}
	if s == draftSkipCondition {
		return !draft, nil
	}
	for _, op := range []string{" != ", " == "} {
		lhs, rhs, ok := strings.Cut(s, op)
		if !ok {
			continue
		}
		val, known := env[strings.TrimSpace(lhs)]
		if !known {
			return false, &ifError{s}
		}
		lit, ok := strings.CutPrefix(strings.TrimSpace(rhs), "'")
		if !ok {
			return false, &ifError{s}
		}
		lit, ok = strings.CutSuffix(lit, "'")
		if !ok {
			return false, &ifError{s}
		}
		if op == " == " {
			return val == lit, nil
		}
		return val != lit, nil
	}
	return false, &ifError{s}
}

// splitTop splits s on sep outside parentheses.
func splitTop(s, sep string) []string {
	var out []string
	depth, start := 0, 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
		}
		if depth == 0 && strings.HasPrefix(s[i:], sep) {
			out = append(out, s[start:i])
			start = i + len(sep)
			i += len(sep) - 1
		}
	}
	return append(out, s[start:])
}

// wrapped reports whether s is one parenthesised group, its first `(`
// closed by its last `)`.
func wrapped(s string) bool {
	if !strings.HasPrefix(s, "(") || !strings.HasSuffix(s, ")") {
		return false
	}
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 && i != len(s)-1 {
				return false
			}
		}
	}
	return depth == 0
}

type ifError struct{ term string }

func (e *ifError) Error() string { return "unreadable `if:` term " + e.term }
