"""code-review-v5111-tests.py -- the regression tests for code-review.yml
v5.11.1, the review gate (ruling 589, m2669; go-qrdb #1572 and
go-xkms #2183 merged with no Codex review).

The code under test is read out of the workflow file, not copied. Each marker
must be found exactly once, or the test stops with FATAL (exit 9) and
measures nothing. Nothing reaches the network.

  A. THE REQUIRED NAME: exactly one job is named `Code Review (codex)`, the
     `gate` job; it needs the review job and runs `if: always()`, so no `if:`
     can skip it. The review job is `Codex review`, and the twin waits read
     that name, never the gate's.
  B. THE NO-REVIEW LIST, run under `grep -E` as the gate runs it: docs/,
     any *.md, .github/, .gitea/ and changelog.d/ pass; code, go.mod,
     Makefile, .claude/, CODEOWNERS, .gitignore and LICENSE do not.
  C. THE EXEMPTION: a change whose every file (old path of a rename too) is
     on the list is exempt; one file off the list, an empty list or a list
     of 300 or more files is not.
  D. THE VERDICT, run under jq as the gate runs it: only the reviewer's
     latest standing APPROVED on the head is APPROVED. No review (the PR
     had no labels), a COMMENTED or dismissed review, an approval of another
     head or by another user, and a later REQUEST_CHANGES are not.
  E. THE ONLY GREEN EXITS: the gate's script exits 0 only on the exemption
     and on the APPROVED case; every other case calls fail.

Run: python3 -I software/templates/github-actions/testdata/code-review-v5111-tests.py
"""
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys

# v5.21.0: cr_facts (the forge's trees and dependency blobs) and cr_gen_re (no generated file verified) are stubbed in this suite: every changed path is a
# regular file at both commits and every dependency change a version bump. code-review-v5210-tests.py runs the
# real one against a stub forge.
CR_FACTS_STUB = r"""cr_facts() { jq -c '[.[]? | objects | .filename, .previous_filename | strings] as $n
  | {modes: ($n | map({key: ., value: {base: {mode: "100644"}, head: {mode: "100644"}}}) | from_entries),
     deps: ($n | map({key: ., value: "pass"}) | from_entries)}' "$1" 2>/dev/null || echo null; }
cr_gen_re() { :; }
"""

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOW = HERE.parent / "code-review.yml"


# v5.19.0 (Tenant review B1): the head approval's env, HEAD_APPROVAL_JQ and
# its inputs, read from the workflow; every approval_of reads it.
def head_env(src):
    out = {}
    m = re.search(r"\n  HEAD_APPROVAL_JQ: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["HEAD_APPROVAL_JQ"] = "".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else ""
    for k in ("TENANT_APPROVER_ID", "SENSITIVE_PATHS", "SENSITIVE_WORDS", "SENSITIVE_PARTS"):
        m = re.search(r"\n  " + k + r": '([^']*)'\n", src)
        out[k] = m.group(1) if m else ""
    # v5.19.0: no repository list here (code-review-v5190-tests.py tests the reader).
    out["SENSITIVE_REPO_PATHS"] = ""
    # v5.20.1: skip_cause, which both gates eval (CR_SKIP_SH in the workflow env).
    m = re.search(r"\n  CR_SKIP_SH: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["CR_SKIP_SH"] = "".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else ""
    # v5.21.0: the not-code split (NOT_CODE_SH, eval'd by the code steps and both gates); the commit status
    # `Code Review` is stubbed here (code-review-v5210-tests.py runs the real one).
    m = re.search(r"\n  NOT_CODE_SH: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["NOT_CODE_SH"] = ("".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else "") + CR_FACTS_STUB
    out["CR_STATUS_SH"] = "cr_status() { :; }; cr_gate_trap() { :; }"
    out["SENSITIVE_REPO_SH"] = "cr_repo_paths() { SENSITIVE_REPO_PATHS=; export SENSITIVE_REPO_PATHS; }"
    # v5.21.0 (second review, A): cr_held, which every approval site runs, and cr_sensitive read these.
    for k in ("NON_CODE_PATHS", "REVIEWED_PATHS", "CONFIG_ONLY_EXCLUDE"):
        m = re.search(r"\n  " + k + r": '([^']*)'\n", src)
        out[k] = m.group(1) if m else ""
    # A direct cr_head_approval reads no held dependency file; a step that runs cr_held sets its own.
    out["CR_HELD"] = "[]"
    return out


HEAD_ENV = head_env(WORKFLOW.read_text())
# The Tenant as GitHub's review API names it: its App's bot account, by id.
TENANT_USER = {"login": "automatethethings-agent[bot]", "id": int(HEAD_ENV["TENANT_APPROVER_ID"] or 0), "type": "Bot"}
FAILS = []


def fatal(msg):
    print(f"FATAL: {msg}")
    sys.exit(9)


def once(pattern, text, what):
    found = re.findall(pattern, text, re.S)
    if len(found) != 1:
        fatal(f"{what}: found {len(found)} times in {WORKFLOW.name}, want 1")
    return found[0]


def check(ok, what):
    print(("ok   " if ok else "FAIL ") + what)
    if not ok:
        FAILS.append(what)


def main():
    for tool in ("jq", "grep"):
        if shutil.which(tool) is None:
            fatal(f"{tool} is not on PATH")
    src = WORKFLOW.read_text()
    gate = once(r"\n  gate:\n(.*?)\Z", src, "the gate job (last in the file)")

    # A
    # v5.12.9: the gate's name is an expression that is `Code Review (codex)`
    # only when the gate runs (code-review-v5129-tests.py evaluates it).
    # v5.13.0: two names carry the expression, the hosted gate's (fork heads
    # and Gitea) and the codex job's (a GitHub head in this repository);
    # their clauses are disjoint, so one job is named it per run
    # (code-review-v5130-tests.py evaluates both for every case).
    # v5.14.0: a third, the merge queue job's, true on merge_group alone
    # (code-review-v5140-tests.py evaluates it).
    v514 = re.search(r"^# code-review-template: v5\.(1[4-9]|[2-9]\d)\.\d+\b", src, re.M) is not None
    # v5.19.0: a fourth, the hosted norunner job's, true while the codex
    # runner probe reads absent; the codex job's is false then
    # (code-review-v5190-tests.py).
    v519 = re.search(r"^# code-review-template: v5\.(19|[2-9]\d)\.\d+\b", src, re.M) is not None
    # v5.20.0 (B2): norunner no longer carries it; the hosted gate does on the Claude route.
    v520 = re.search(r"^# code-review-template: v5\.([2-9]\d)\.\d+\b", src, re.M) is not None
    check(len(re.findall(r"\n    name: [^\n]*Code Review \(codex\)", src)) == 0
          and src.count("&& 'Code Review (codex)' ||") == (3 if v520 else 4 if v519 else 3 if v514 else 2),
          "A1 one job is named Code Review (codex)")
    # v5.12.10: the name and if: are the draft clause alone
    # (code-review-v51210-tests.py evaluates them).
    check(gate.startswith("    # v5.12.9") and "\n      && 'Code Review (codex)' || 'Code Review (not requested)' }}\n" in gate,
          "A2 that job is the gate")
    check(re.search(r"\n    needs: \[scope, review(, runner(, norunner)?)?\]\n", gate) is not None,
          "A3 the gate needs the review job (and, from v5.12.1, the scope job)")
    # v5.14.0: and never on merge_group.
    check(re.search(r"\n    if: >-\n      always\(\) && (github\.event_name != 'merge_group'\n      && )?github\.event\.pull_request\.draft != true\n", gate) is not None,
          "A4 the gate runs if: always() (v5.12.10: and not a draft)")
    # v5.13.0: the review job's name is an expression; off the folded case
    # (Gitea, a fork head, a draft) it is still `Codex review`.
    check(re.search(r"\n  review:\n(?:    #[^\n]*\n)*    name: >-\n(?:      [^\n]*\n)*?      && 'Code Review \(codex\)' \|\| 'Codex review' \}\}\n", src) is not None,
          "A5 the review job is named Codex review")
    # v5.12.7: the handoff step re-runs a newer gate by its name; the verdict
    # step (the first) still never waits on it.
    first = gate.split("\n      - name: ")[1]
    # v5.13.0: the twin read counts a `Code Review (codex)` job only with the
    # `codex` label (the folded review job, a review twin); the hosted
    # gate's name alone is still never waited on.
    bare = [l for l in first.splitlines() if '.name == "Code Review (codex)"' in l and 'index("codex")' not in l]
    check(not bare, "A6 no twin wait reads the gate's name")

    # B
    rx = once(r"\n  NON_CODE_PATHS: '([^']*)'\n", src, "NON_CODE_PATHS")

    def listed(path):
        out = subprocess.run(["grep", "-Ec", rx], input=path + "\n",
                             capture_output=True, text=True, check=False)
        if out.returncode not in (0, 1):
            fatal(f"grep exit {out.returncode}: {out.stderr.strip()}")
        return out.stdout.strip() == "1"

    for p in ("docs/a.md", "docs/img/x.png", "README.md", "CHANGELOG.md", "sdk/go/README.md",
              "pkg/x/NOTES.md", ".github/workflows/ci.yml", ".gitea/workflows/ci.yml",
              "changelog.d/123.fix", "sdk/go/changelog.d/1.md",
              ".github/CODEOWNERS", ".gitignore", ".gitattributes", "LICENSE",
              # v5.21.0 (owner ruling 2029 (a)): CI and build files, manifests and lockfiles are not code.
              "go.mod", "go.sum", "Makefile", "Dockerfile", "NOTICE", ".github/scripts/x.py"):
        check(listed(p), f"B listed     {p}")
    for p in ("main.go", "pkg/cors/cors.go", "scripts/x.sh", "docs", "README.md.go", "x.md/y.go", "a/docs/b.go",
              ".githubx/y", "changelog.d",
              # v5.21.0 (second review, C): json, yaml and toml are not code only at the root or a named entry.
              ".claude/settings.json"):
        check(not listed(p), f"B not listed {p}")

    # C: the exemption pipeline as the gate runs it
    pipe = once(r"\n          n=\$\(jq 'length' <<<\"\$files\"\)\n(.*?)\n          if \[ \"\$exempt\" = 1 \]",
                gate, "the exemption block")


    # v5.12.1: CI config is exempt only when the scope job (InfoSec's guard)
    # passed; these cases run with it passed, code-review-v5121-tests.py
    # with it not run or refused.
    def exempt(files, scope="true"):
        live = '{"user": {"login": "o-agent[bot]"}, "head": {"repo": {"full_name": "o/r"}}, "base": {"repo": {"full_name": "o/r"}}}'
        script = ("set -euo pipefail\nexempt=0 nocode=0 rnote=''\nfiles=$1\nfail() { echo \"fail: $*\" >&2; exit 3; }\nget() { printf '%s' '" + live + "'; }\n"
                  "n=$(jq 'length' <<<\"$files\")\n" + pipe + "\necho \"$exempt\"\n")
        out = subprocess.run(["bash", "-c", script, "x", json.dumps(files)],
                             capture_output=True, text=True, check=False,
                             env={"PATH": "/usr/bin:/bin", "PR_NUM": "7", "NON_CODE_PATHS": rx, "NOT_CODE_SH": HEAD_ENV["NOT_CODE_SH"],
                                  # v5.14.7: the paths never read as no-code.
                                  "REVIEWED_PATHS": once(r"\n  REVIEWED_PATHS: '([^']*)'\n", src, "REVIEWED_PATHS"),
                                  "CONFIG_ONLY_EXCLUDE": once(r"\n  CONFIG_ONLY_EXCLUDE: '([^']*)'\n", src, "CONFIG_ONLY_EXCLUDE"),
                                  "TRUSTED_AUTHORS": once(r"\n  TRUSTED_AUTHORS: '([^']*)'\n", src, "TRUSTED_AUTHORS"),
                                  "TRUSTED_PR": once(r"\n  TRUSTED_PR: '([^']*)'\n", src, "TRUSTED_PR")})
        if out.returncode != 0:
            fatal(f"exemption block exit {out.returncode}: {out.stderr.strip()}")
        return out.stdout.strip().splitlines()[-1] == "1"

    f = lambda *ps: [{"filename": p} for p in ps]
    check(exempt(f("docs/a.md", ".github/actionlint.yaml")), "C1 docs and CI config only: exempt")
    # v5.14.7: a workflow file is never no-code (REVIEWED_PATHS).
    check(not exempt(f("docs/a.md", ".github/workflows/ci.yml")), "C1b docs and a workflow: not exempt (v5.14.7)")
    check(not exempt(f("docs/a.md", "pkg/cors/cors.go")), "C2 one code file: not exempt")
    check(not exempt([]), "C3 no files read: not exempt")
    check(not exempt(f(*[f"docs/{i}.md" for i in range(300)])), "C4 300 files: not exempt")
    check(not exempt([{"filename": "docs/cors.md", "previous_filename": "pkg/cors.go"}]),
          "C5 code renamed into docs/: not exempt")
    check(exempt(f(*[f"docs/{i}.md" for i in range(299)])), "C6 299 docs files: exempt")

    # D: the verdict jq
    # v5.16.0 (ruling 590): the verdict is approval_of's, over the allowlist;
    # with REVIEW_APPROVERS empty (the Gitea value) only $REVIEWER counts,
    # which is the verdict these cases pin (code-review-v5160-tests.py).
    v516 = "approval_of() {" in gate
    v519 = "cr_head_approval(" in gate
    if v519:
        # v5.19.0 (B1): approval_of runs HEAD_APPROVAL_JQ's cr_head_approval,
        # here on a change with no sensitive path.
        prog = HEAD_ENV["HEAD_APPROVAL_JQ"] + '{reviews: ., files: ["cmd/app/main.go"]} | cr_head_approval($u; $l; $s; $a)'
    elif v516:
        # The gate job and the queue job after it each hold a verbatim copy.
        progs = re.findall(r"jq -c --arg u \"\$REVIEWER\" --arg l \"\$\{REVIEW_APPROVERS:-\}\" --arg s \"\$2\" --arg a \"\$3\" '\n(.*?)' <<<\"\$1\"",
                           gate, re.S)
        if not progs or len(set(progs)) != 1:
            fatal(f"the verdict jq program: {len(progs)} copies, {len(set(progs))} distinct, want 1 distinct")
        prog = progs[0]
    else:
        prog = once(r"jq -r --arg u \"\$REVIEWER\" --arg s \"\$EVENT_SHA\" '\n(.*?)'\) \|\|", gate,
                    "the verdict jq program")
    H, O, U = "a" * 40, "b" * 40, "codex[bot]"

    def rv(state, sha=H, user=U, t="2026-11-13T22:00:00Z", i=1, dismissed=None):
        r = {"id": i, "state": state, "commit_id": sha, "user": {"login": user}, "submitted_at": t}
        if dismissed is not None:
            r["dismissed"] = dismissed
        return r

    def verdict(reviews):
        args = (["jq", "-r", "--arg", "u", U, "--arg", "l", "", "--arg", "s", H, "--arg", "a", "row-author",
                 prog + " | .state"] if v516 else ["jq", "-r", "--arg", "u", U, "--arg", "s", H, prog])
        out = subprocess.run(args,
                             input=json.dumps(reviews), capture_output=True, text=True, check=False,
                             env={**os.environ, **HEAD_ENV})
        if out.returncode != 0:
            fatal(f"jq exit {out.returncode}: {out.stderr.strip()}")
        return out.stdout.strip()

    check(verdict([]) == "NONE", "D1 no review (no labels): NONE")
    check(verdict([rv("APPROVED")]) == "APPROVED", "D2 approval of the head: APPROVED")
    check(verdict([rv("APPROVED", sha=O)]) == "NONE", "D3 approval of another head: NONE")
    check(verdict([rv("APPROVED", user="someone")]) == "NONE", "D4 approval by another user: NONE")
    check(verdict([rv("COMMENTED")]) == "NONE", "D5 a COMMENTED review: NONE")
    check(verdict([rv("APPROVED", dismissed=True)]) == "NONE", "D6 a dismissed approval: NONE")
    check(verdict([rv("APPROVED", i=1), rv("CHANGES_REQUESTED", t="2026-11-13T23:00:00Z", i=2)])
          == "REQUEST_CHANGES", "D7 a later REQUEST_CHANGES stands")
    check(verdict([rv("REQUEST_CHANGES", i=1), rv("APPROVED", t="2026-11-13T23:00:00Z", i=2)])
          == "APPROVED", "D8 a later APPROVED stands")
    check(verdict([rv("PENDING")]) == "NONE", "D9 a PENDING review: NONE")

    # E
    # v5.12.7: the verdict step only; the handoff step after it runs only
    # on that step's success (code-review-v5127-tests.py).
    first = gate.split("\n      - name: ")[1].split("\n\n      # ")[0]
    script = once(r"\n        run: \|\n(.*)", first, "the gate script")
    # v5.25.0: outstanding() holds the second one, and only when nobody has decided on the head (code-review-v5250-tests.py).
    waits = "\n".join(re.findall(r"(?ms)^ *outstanding\(\) \{.*?^ *\}$", script))
    check(len(re.findall(r"\bexit 0\b", script.replace(waits, ""))) == 1 and len(re.findall(r"\bexit 0\b", waits)) <= 1,
          "E1 one exit 0 (the exemption), and at most one more in outstanding()")
    case = once(r'\n          case "\$verdict" in\n(.*?)\n          esac', script, "the verdict case")
    # v5.14.2: the APPROVED arm reads the attempts and the lineage (each a
    # fail) before its echo.
    arms = [a.strip() for a in re.split(r"\n(?=            \S)", "\n" + case.strip("\n")) if a.strip()]
    check(len(arms) == 3 and arms[0].startswith("APPROVED)")
          and (arms[0].endswith('echo "$REVIEWER approved $EVENT_SHA." ;;')
               or arms[0].endswith('echo "$who approved $EVENT_SHA." ;;'))
          and all("fail " in a for a in arms[1:]) and arms[2].startswith("*)"),
          "E2 only APPROVED is green; REQUEST_CHANGES and everything else fail")
    check(script.rstrip().endswith("esac"), "E3 nothing runs after the verdict case")

    if FAILS:
        print(f"{len(FAILS)} FAILED")
        sys.exit(1)
    print("all passed")


if __name__ == "__main__":
    main()
