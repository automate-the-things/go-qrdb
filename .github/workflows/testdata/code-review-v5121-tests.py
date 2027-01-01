"""code-review-v5121-tests.py -- the regression tests for code-review.yml
v5.12.1 (Tenant Agent rulings 799, 804 and 805; Codex's P1s on go-qrdb
#1616, go-trusted-platform #1986 and trusted-firmware #572), and for the
v5.12.0 re-arm step.

The code under test is read out of the workflow file, not copied, and run
under bash and jq against a fake forge (a `curl` on PATH that answers from
canned bodies and logs every request). Each marker must be found exactly
once, or the test stops with FATAL (exit 9) and measures nothing. Nothing
reaches the network.

  S. INFOSEC'S GUARD IS ONE JOB. A `scope` job carries the guard step (id
     scope, continue-on-error, Y-1 to Y-10, PROTECTED, CI_FILE, GATE_JOB) and
     outputs skip; the review job needs it and does not run when skip is
     true; the gate needs it; no other job carries the guard.
  G. THE GATE (ruling 443; no approval reused on a failure or a hold), run
     end to end: docs only is exempt; CI config is exempt, a workflow file
     never (v5.14.7); otherwise an approval of the head is needed, and it is not
     reused when this run's review job failed or the PR carries needs-owner
     (v5.14.4: needs-coordinator is no hold).
  R. THE RESUME (ruling 799). The guard's resume block, run under bash: a
     fresh owner-resume restarts the count, with a leftover needs-coordinator
     on or off; without one the count stands; a person's removal of
     needs-owner resumes, and since v5.14.5 a leftover needs-coordinator no
     longer blocks it.
  P. THE POSTING STEP takes owner-resume off when it files a resumed round's
     verdict, and nothing otherwise (v5.14.5: never needs-coordinator).
  M. THE RE-ARM STEP (v5.12.0), run end to end: it arms auto-merge pinned to
     the approved head; on GitHub's "clean status" refusal it squash-merges
     pinned to that head (v5.14.1: after reading that the base branch has
     no merge queue; code-review-v5141-tests.py tests the queue); a closed, moved, draft or armed PR, an unreadable
     PR and any other refusal make no mutation, or no merge, and the step
     always exits 0.

Run: python3 -I software/templates/github-actions/testdata/code-review-v5121-tests.py [workflow]
"""
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

# v5.21.0: cr_facts (the forge's trees and dependency blobs) and cr_gen_re (no generated file verified) are stubbed in this suite: every changed path is a
# regular file at both commits and every dependency change a version bump. code-review-v5210-tests.py runs the
# real one against a stub forge.
CR_FACTS_STUB = r"""cr_facts() { jq -c '[.[]? | objects | .filename, .previous_filename | strings] as $n
  | {modes: ($n | map({key: ., value: {base: {mode: "100644"}, head: {mode: "100644"}}}) | from_entries),
     deps: ($n | map({key: ., value: "pass"}) | from_entries)}' "$1" 2>/dev/null || echo null; }
cr_gen_re() { :; }
"""

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOW = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE.parent / "code-review.yml"
_ENV = WORKFLOW.read_text()
NON_CODE = re.search(r"\n  NON_CODE_PATHS: '([^']*)'\n", _ENV).group(1)
# v5.14.7: the paths never read as no-code, which the code step and the gates read with NON_CODE_PATHS.
REVIEWED_ENV = {k: re.search(r"\n  " + k + r": '([^']*)'\n", _ENV).group(1) for k in ("REVIEWED_PATHS", "CONFIG_ONLY_EXCLUDE")}
ROW_BRANCH = re.search(r"\n  ROW_BRANCH: '([^']*)'\n", _ENV).group(1)
TRUSTED_AUTHORS = re.search(r"\n  TRUSTED_AUTHORS: '([^']*)'\n", _ENV).group(1)
TRUSTED_PR = re.search(r"\n  TRUSTED_PR: '([^']*)'\n", _ENV).group(1)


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


HEAD_ENV = head_env(_ENV)
# The Tenant as GitHub's review API names it: its App's bot account, by id.
TENANT_USER = {"login": "automatethethings-agent[bot]", "id": int(HEAD_ENV["TENANT_APPROVER_ID"] or 0), "type": "Bot"}
FAILS = []
HEAD = "a" * 40
BASE = "b" * 40
OTHER = "c" * 40
REVIEWER = "codex-reviewer[bot]"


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


def job(src, name):
    """The body of the top-level job `name`, up to the next job."""
    return once(r"\n  " + re.escape(name) + r":\n(.*?)(?=\n  [a-z][a-z0-9-]*:\n|\Z)", src, f"the job '{name}'")


def step(text, name):
    """The text of the step named `name`, up to the next step."""
    return once(r"\n      - name: " + re.escape(name) + r"\n(.*?)(?=\n      - (?:name|uses): |\Z)",
                text, f"the step '{name}'")


def run_script(text):
    """The `run: |` block of a step, dedented to column 0."""
    body = once(r"\n        run: \|\n(.*)", "\n" + text, "a run block")
    lines = []
    for line in body.split("\n"):
        if line.strip() and not line.startswith("          "):
            break
        lines.append(line[10:])
    return "\n".join(lines) + "\n"


# The fake forge. Every request is appended to $FAKE_LOG as one JSON line
# {method, path, body}; the answer for a path is the first FAKE_ROUTES entry
# (a JSON list of [method, path-glob, code, body]) that matches.
FAKE_CURL = r'''#!/usr/bin/env python3
import fnmatch, json, os, sys
args = sys.argv[1:]
out = fmt = None
method, data, url = "GET", None, None
i = 0
while i < len(args):
    a = args[i]
    if a in ("-o", "-w", "-X", "-H", "--proto", "--max-time", "--retry", "--data-binary"):
        v = args[i + 1]
        if a == "-o": out = v
        elif a == "-w": fmt = v
        elif a == "-X": method = v
        elif a == "--data-binary": data = open(v[1:]).read() if v.startswith("@") else v
        i += 2
        continue
    if not a.startswith("-"):
        url = a
    i += 1
if data is not None and method == "GET":
    method = "POST"
base = os.environ.get("FAKE_BASE", "")
path = url[len(base):] if base and url.startswith(base) else url
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(json.dumps({"method": method, "path": path, "body": data}) + "\n")
code, body = 404, '{"message":"no route"}'
for route in json.loads(os.environ["FAKE_ROUTES"]):
    m, glob, c, b = route[:4]
    # v5.14.1: an optional fifth field the request body must contain.
    if len(route) > 4 and (data is None or route[4] not in data):
        continue
    if m == method and fnmatch.fnmatchcase(path, glob):
        code, body = c, b
        break
# v5.21.0: a change no model reviews passes on a green CI Gate; green unless a route says otherwise.
# v5.21.0: the commit status Code Review (CR_STATUS_SH) is accepted unless a route says otherwise.
if body == '{"message":"no route"}' and "/statuses/" in path:
    code, body = 201, "{}"
if body == '{"message":"no route"}' and "/check-runs?check_name=CI%20Gate" in path:
    code, body = 200, json.dumps({"check_runs": [{"id": 1, "name": "CI Gate", "app": {"slug": "github-actions"},
                                                  "status": "completed", "conclusion": "success"}]})
if out:
    open(out, "w").write(body)
else:
    sys.stdout.write(body)
if fmt:
    sys.stdout.write(str(code))
'''


def fake_env(tmp, routes, base, extra):
    bin_dir = tmp / "bin"
    bin_dir.mkdir(exist_ok=True)
    curl = bin_dir / "curl"
    curl.write_text(FAKE_CURL)
    curl.chmod(0o755)
    log = tmp / "requests.log"
    log.write_text("")
    env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "HOME": str(tmp), "FAKE_LOG": str(log),
           "FAKE_ROUTES": json.dumps(routes), "FAKE_BASE": base}
    env.update(extra)
    return env, log


def requests(log):
    return [json.loads(line) for line in log.read_text().splitlines() if line.strip()]


def run_gate(src, files, scope_skip="", result="success", labels=(), approved=True, scope_result="success"):
    """Runs the gate job's script against the fake forge: `files` is the
    change, `approved` puts the reviewer's APPROVED on the head, and the
    rest are the gate's env (the scope job's skip and result, the review
    job's result) and the live PR's labels. Returns (passed, output)."""
    gate = job(src, "gate")
    gate_script = run_script(step(gate, "Require a Codex approval of the head, or a no-review change"))
    no_review = NON_CODE
    docs_m = None
    docs = docs_m.group(1) if docs_m else ""
    api = "https://api.github.test/repos/o/r"
    with tempfile.TemporaryDirectory() as d:
        tmp = pathlib.Path(d)
        reviews = [{"id": 1, "state": "APPROVED", "commit_id": HEAD, "user": {"login": REVIEWER},
                    "submitted_at": "2026-11-17T00:00:00Z"}] if approved else []
        if approved == "tenant":
            reviews.append({"id": 2, "state": "APPROVED", "commit_id": HEAD, "user": TENANT_USER,
                            "submitted_at": "2026-11-17T00:00:01Z"})
        routes = [
            ["GET", f"/compare/{BASE}...{HEAD}", 200, json.dumps({"files": [{"filename": f} for f in files]})],
            ["GET", "/actions/runs/77", 200, json.dumps({"workflow_id": 5})],
            ["GET", "/actions/workflows/5/runs?*", 200, json.dumps({"workflow_runs": []})],
            ["GET", "/pulls/7", 200, json.dumps({"user": {"login": "o-agent[bot]"}, "head": {"sha": HEAD, "repo": {"full_name": "o/r"}}, "base": {"repo": {"full_name": "o/r"}, "ref": "main"}, "labels": [{"name": n} for n in labels], "changed_files": len(files)})],
            ["GET", "/pulls/7/files?*page=1", 200, json.dumps([{"filename": f} for f in files])],
            ["GET", "/pulls/7/files?*", 200, "[]"],
            ["GET", "/pulls/7/reviews?*page=1", 200, json.dumps(reviews)],
            ["GET", "/pulls/7/reviews?*", 200, "[]"],
        ]
        env, _ = fake_env(tmp, routes, api, {
            "FORGE": "github", "REVIEWER": REVIEWER, "REPO_API": api, "PR_NUM": "7",
            "EVENT_SHA": HEAD, "BASE_SHA": BASE, "BASE_REF": "main", "GITHUB_RUN_ID": "77",
            "GH_API_TOKEN": "<REDACTED>",
            "NON_CODE_PATHS": NON_CODE, **REVIEWED_ENV, "ROW_BRANCH": ROW_BRANCH, "HEAD_REF": "row/1-x", "TRUSTED_AUTHORS": TRUSTED_AUTHORS, "TRUSTED_PR": TRUSTED_PR,
            "SCOPE_SKIP": scope_skip, "SCOPE_RESULT": scope_result, "REVIEW_RESULT": result, **HEAD_ENV})
        out = subprocess.run(["bash", "-c", gate_script], cwd=tmp, env=env,
                             capture_output=True, text=True, check=False, timeout=60)
        return out.returncode == 0, out.stdout + out.stderr


def main():
    for tool in ("jq", "bash", "grep"):
        if shutil.which(tool) is None:
            fatal(f"{tool} is not on PATH")
    src = WORKFLOW.read_text()

    # S
    scope = job(src, "scope") if re.search(r"\n  scope:\n", src) else ""
    review = job(src, "review")
    gate = job(src, "gate")
    check("\n        id: scope\n" in scope and "\n        continue-on-error: true\n" in scope,
          "S1 the scope job carries the guard step (id scope, continue-on-error)")
    check(all(m in scope for m in ("Y-10", "PROTECTED = [", "CI_FILE = ", "GATE_JOB = ", "GUARD_PY")),
          "S2 the guard is InfoSec's (Y-1 to Y-10, PROTECTED, CI_FILE, GATE_JOB)")
    check("skip: ${{ steps.scope.outputs.skip }}" in scope, "S3 the scope job outputs skip")
    # v5.17.0: after the GPU review too (needs: [scope, review-opencode]).
    # v5.19.0: after the codex runner probe (needs: [scope, runner]).
    check(re.search(r"\n    needs: (scope|\[scope, (review-opencode|runner)\])\n", review) is not None
          and "&& needs.scope.outputs.skip != 'true'" in review,
          "S4 the review job needs scope and does not run when the guard passed")
    check(re.search(r"\n    needs: \[scope, review(, runner(, norunner)?)?\]\n", gate) is not None, "S5 the gate needs scope (v5.20.0: and the runner job's route)")
    # v5.13.0: the codex job carries a folded copy for a GitHub head in this
    # repository (the hosted scope job then skips); the two run bodies are
    # byte-identical (code-review-v5130-tests.py), and no other job has one.
    check(len(re.findall(r"\n        id: scope\n", src)) == 2 and "\n        id: scope\n" in review
          and "\n        id: scope\n" not in gate, "S6 no other job carries the guard")

    # G
    def gate_run(files, **kw):
        return run_gate(src, files, **kw)

    # v5.14.7: a workflow file is never no-code (REVIEWED_PATHS); CI
    # configuration that is not a workflow still is.
    wf = ".github/workflows/lint.yml"
    cfg = ".github/actionlint.yaml"
    ok, log = gate_run([cfg], scope_skip="true", approved=False)
    check(ok, "G1 CI config, guard passed, no approval: exempt")
    ok, log = gate_run([wf], scope_skip="true", approved=False)
    check(not ok, "G1b a workflow, guard passed, no approval: not exempt (v5.14.7)")
    ok, log = gate_run([cfg], scope_skip="", approved=False)
    check(ok, "G2 CI config, scope job not run, no approval: no code, passes")
    ok, log = gate_run([".github/workflows/release.yml"], scope_skip="false", approved=False)
    check(not ok, "G3 a workflow the guard refused, no approval: not exempt (v5.14.7)")
    ok, log = gate_run([wf], scope_skip="false", approved=True)
    check(not ok and "sensitive path" in log,
          "G4 a workflow the guard refused, approved by Codex alone: fails (v5.19.0 B1: a sensitive path)")
    ok, log = gate_run([wf], scope_skip="false", approved="tenant")
    check(ok, "G4b ... and approved by Codex and by the Tenant (its user id) at the head: passes")
    ok, log = gate_run(["docs/a.md", "README.md"], scope_skip="", approved=False)
    check(ok, "G5 docs only, scope job not run: exempt")
    ok, log = gate_run(["pkg/x.go"], approved=True)
    check(ok, "G6 code, approved, review job green: passes")
    ok, log = gate_run(["pkg/x.go"], result="skipped", approved=True)
    check(ok, "G7 code, approved, no review requested by this event: passes")
    ok, log = gate_run(["pkg/x.go"], result="failure", approved=True)
    check(not ok and "review job failed" in log, "G8 code, approved, this run's review failed: fails")
    ok, log = gate_run(["pkg/x.go"], labels=("code-review", "needs-coordinator"), approved=True)
    check(ok, "G9 code, approved, needs-coordinator: passes (v5.14.4: no hold)")
    ok, log = gate_run(["pkg/x.go"], labels=("needs-owner",), approved=True)
    check(not ok and "needs-owner" in log, "G10 code, approved, needs-owner: fails")
    ok, log = gate_run(["pkg/x.go"], approved=False)
    check(not ok, "G11 code, no approval: fails")

    # R
    guard = step(review, "Check the container, the request, the head and any standing verdict")
    m = re.search(r"\n(          if \[ \"\$done_rounds\" -ge \"\$limit\" \] && \[ \"\$latest\" != APPROVED \]; then\n.*?\n          fi\n)"
                  r"          if \[ \"\$done_rounds\" -ge \"\$limit\" \] && \[ \"\$latest\" != APPROVED \] && \[ \"\$head_moved\"",
                  guard, re.S)
    if not m:
        fatal("the guard's resume block")
    resume_block = "\n".join(line[10:] for line in m.group(1).split("\n")) + "\n"

    def resume(labels, resume_id="", person=False):
        with tempfile.TemporaryDirectory() as d:
            tmp = pathlib.Path(d)
            out_file = tmp / "out"
            out_file.write_text("")
            timeline = [{"event": "unlabeled", "label": {"name": "needs-owner"},
                         "created_at": "2026-11-17T02:00:00Z", "actor": {"login": "a-person", "type": "User"}}] if person else []
            script = ("set -euo pipefail\n"
                      f"api_all() {{ echo '{json.dumps(timeline)}'; }}\n"
                      "die() { echo \"die: $*\" >&2; exit 4; }\n"
                      f"labels='{json.dumps(list(labels))}'\n"
                      f"resume_id='{resume_id}'\n"
                      "done_rounds=5; limit=5; latest=REQUEST_CHANGES\n"
                      "hist='[{\"at\":\"2026-11-17T01:00:00Z\"}]'\n"
                      + resume_block + "echo \"DONE=$done_rounds\"\n")
            out = subprocess.run(["bash", "-c", script], capture_output=True, text=True, check=False,
                                 env={"PATH": "/usr/bin:/bin", "FORGE": "github", "PR_NUM": "7",
                                      "REVIEWER": REVIEWER, "GITHUB_OUTPUT": str(out_file)})
            if out.returncode != 0:
                fatal(f"resume block exit {out.returncode}: {out.stderr.strip()}")
            done = re.search(r"DONE=(\d+)", out.stdout).group(1)
            return done, out_file.read_text()

    done, out = resume(["code-review", "needs-coordinator", "owner-resume"], resume_id="901")
    check(done == "0" and "owner_resume=label" in out and "owner_resume_id=901" in out,
          "R1 a fresh owner-resume with a leftover needs-coordinator restarts the count (ruling 799)")
    done, out = resume(["code-review", "owner-resume"], resume_id="902")
    check(done == "0" and "owner_resume=label" in out, "R2 a fresh owner-resume restarts it")
    done, out = resume(["code-review", "needs-coordinator"])
    check(done == "5" and "owner_resume" not in out, "R3 a leftover needs-coordinator and no resume: the count stands")
    done, out = resume(["code-review", "needs-coordinator"], person=True)
    check(done == "0", "R4 a person's needs-owner removal resumes with a leftover needs-coordinator on (v5.14.5)")
    done, out = resume(["code-review"], person=True)
    check(done == "0" and "owner_resume" not in out, "R5 a person's needs-owner removal resumes with it off")

    # P
    post = step(review, "Post the verdict")
    block = once(r"\n(          if \[ \"\$OWNER_RESUME\" = label \]; then\n            relabel \"\" owner-resume\n.*?\n          fi\n)", post,
                 "the posting step's owner-resume block")
    block = "\n".join(line[10:] for line in block.split("\n"))

    def posting(owner_resume):
        script = ("set -euo pipefail\nrelabel() { echo \"relabel add=[$1] drop=[$2]\"; }\n" + block)
        out = subprocess.run(["bash", "-c", script], capture_output=True, text=True, check=False,
                             env={"PATH": "/usr/bin:/bin", "OWNER_RESUME": owner_resume,
                                  "PR_NUM": "7", "ROUND": "1"})
        if out.returncode != 0:
            fatal(f"posting block exit {out.returncode}: {out.stderr.strip()}")
        return re.findall(r"drop=\[([^\]]*)\]", out.stdout)

    check(posting("label") == ["owner-resume"],
          "P1 a resumed round's verdict takes owner-resume off, and no other label (v5.14.5)")
    check(posting("") == [], "P2 any other verdict takes neither off")

    # M
    arm = run_script(step(review, "Re-arm auto-merge on the approved head"))
    gh = "https://api.github.test"

    def rearm(pr, graphql=(200, '{"data":{"enablePullRequestAutoMerge":{"pullRequest":{"number":7}}}}'),
              merge=(200, '{"sha":"' + "d" * 40 + '","merged":true}'), pr_code=200,
              queue=(200, '{"data":{"repository":{"mergeQueue":null}}}')):
        with tempfile.TemporaryDirectory() as d:
            tmp = pathlib.Path(d)
            work = tmp / "work"
            work.mkdir()
            (work / "hdr").write_text("Authorization: Bearer t\n")
            (work / "lib.sh").write_text(f'load_token() {{ HDR="{work}/hdr"; }}\nHDR="{work}/hdr"\n')
            # v5.14.1: the merge-queue read is a GraphQL POST too, routed by
            # its body; it precedes the arm route, which takes every other.
            routes = [["GET", "/repos/o/r/pulls/7", pr_code, json.dumps(pr)],
                      ["POST", "/graphql", queue[0], queue[1], "mergeQueue(branch:"],
                      ["POST", "/graphql", graphql[0], graphql[1]],
                      ["PUT", "/repos/o/r/pulls/7/merge", merge[0], merge[1]]]
            env, log = fake_env(tmp, routes, gh, {
                "WORK": str(work), "PR_NUM": "7", "EVENT_SHA": HEAD, "FORGE": "github",
                "REPO_API": f"{gh}/repos/o/r", "FORGE_API": gh})
            out = subprocess.run(["bash", "-c", arm], env=env, capture_output=True, text=True,
                                 check=False, timeout=60)
            return out.returncode, requests(log), out.stdout + out.stderr

    def pr(**kw):
        p = {"state": "open", "head": {"sha": HEAD}, "draft": False, "auto_merge": None, "node_id": "PR_n7",
             "base": {"ref": "main", "repo": {"full_name": "o/r"}}}
        p.update(kw)
        return p

    def mutations(reqs):
        # v5.14.1: the merge-queue read is a GraphQL POST, not a mutation.
        return [r for r in reqs if r["method"] != "GET" and "mergeQueue(branch:" not in (r["body"] or "")]

    rc, reqs, _ = rearm(pr())
    muts = mutations(reqs)
    arm_vars = json.loads(muts[0]["body"])["variables"] if muts and muts[0]["body"] else {}
    check(rc == 0 and len(muts) == 1 and muts[0]["path"] == "/graphql"
          and arm_vars.get("h") == HEAD and arm_vars.get("id") == "PR_n7"
          and "expectedHeadOid:$h" in json.loads(muts[0]["body"])["query"],
          "M1 arms auto-merge once, pinned to the approved head; no merge call")
    rc, reqs, _ = rearm(pr(), graphql=(200, '{"errors":[{"message":"Pull request is in clean status"}]}'))
    muts = mutations(reqs)
    check(rc == 0 and [m["method"] for m in muts] == ["POST", "PUT"]
          and json.loads(muts[1]["body"]) == {"merge_method": "squash", "sha": HEAD},
          "M2 a clean-status refusal squash-merges, pinned to the approved head")
    rc, reqs, _ = rearm(pr(), graphql=(200, '{"errors":[{"message":"Pull request is in clean status"}]}'),
                        merge=(409, '{"message":"Head branch was modified"}'))
    check(rc == 0 and len(mutations(reqs)) == 2, "M3 a refused pinned merge ends the step green, no retry")
    rc, reqs, _ = rearm(pr(head={"sha": OTHER}))
    check(rc == 0 and mutations(reqs) == [], "M4 a moved head: no mutation")
    rc, reqs, _ = rearm(pr(state="closed"))
    check(rc == 0 and mutations(reqs) == [], "M5 a closed PR: no mutation")
    rc, reqs, _ = rearm(pr(draft=True))
    check(rc == 0 and mutations(reqs) == [], "M6 a draft: no mutation")
    rc, reqs, _ = rearm(pr(auto_merge={"merge_method": "SQUASH"}))
    check(rc == 0 and mutations(reqs) == [], "M7 already armed: no mutation")
    rc, reqs, _ = rearm(pr(), pr_code=500)
    check(rc == 0 and mutations(reqs) == [], "M8 an unreadable PR: no mutation")
    rc, reqs, _ = rearm(pr(), graphql=(200, '{"errors":[{"message":"Auto-merge is not allowed for this repository"}]}'))
    check(rc == 0 and [m["path"] for m in mutations(reqs)] == ["/graphql"],
          "M9 any other refusal: no merge call")
    rc, reqs, _ = rearm(pr(node_id=""))
    check(rc == 0 and mutations(reqs) == [], "M10 no node id: no mutation")

    if FAILS:
        print(f"{len(FAILS)} FAILED")
        sys.exit(1)
    print("all passed")


if __name__ == "__main__":
    main()
