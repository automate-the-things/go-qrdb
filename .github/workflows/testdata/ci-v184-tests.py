"""ci.yml v1.84.0 (go-qrdb): the CODE_PATTERN scope, and ci:full keeping the
path scopes under the merge queue.

The handbook's testdata/ci-v184-tests.py, adapted to go-qrdb: CODE_PATTERN
is narrowed (S0 checks it is set, not that it is `.`); the code and full
jobs' `if:` are pinned by test/buildgates/ci_tiers_test.go to read
integration-image's it_image, so S0 checks that the integration-image job
skips on code_paths false (leaving it_image empty) instead of a code_paths
term in each job's `if:`;
CI Gate reads its needs through RESULT_* variables. The preflight step `Is
every changed file docs or markdown?` is read out of ci.yml and run under
bash -e against a temporary git repository; CI Gate's `Fail closed on any
non-success` is run with its RESULT_* variables set.

  S0  the shape: CODE_PATTERN is set; preflight exports code_paths; the diff
      step reads CI_MERGE_QUEUE; integration-image builds no integration image
      on code_paths false while toolchain still builds; every code and full job
      reads it_image or carries the code_paths term; CI Gate reads
      CODE_SEL.
  R1  the repository's CODE_PATTERN leaves out the root CHANGELOG.md,
      ROADMAP.md, icon.svg and icon-trans.svg and matches Go, go.mod, the
      Makefile, ci.yml, docs/, the web trees and a new directory's Go file.
  C1  queue, a diff that misses CODE_PATTERN: code_paths=false and
      integration_paths=false.
  C2  queue, a diff with one file matching CODE_PATTERN: code_paths=true.
  C3  no queue (CI_MERGE_QUEUE unset or not `true`): code_paths=true.
  C4  queue, `.`: code_paths=true.
  C5  queue, an empty CODE_PATTERN: code_paths=true.
  C6  queue, a CODE_PATTERN grep refuses: code_paths=true.
  C7  queue, an unreadable diff: code_paths=true, docs_only=false.
  C8  push and merge_group: code_paths=true, integration_paths=true.
  F1  queue, ci:full, docs-only diff: docs_only=true, integration_paths=false.
  F2  queue, ci:full, a web-only diff: web_only=true.
  F3  no queue, ci:full, docs-only diff: docs_only=false, code_paths=true
      (v1.41, unchanged).
  F4  no queue, no label, docs-only diff: docs_only=true (v1.24, unchanged).
  G1  CI Gate, PR, CODE_SEL false: skipped code and full jobs pass.
  G2  CI Gate, PR, CODE_SEL false: a skipped `pr` job still fails.
  G3  CI Gate, merge_group: CODE_SEL false proves nothing.
  G4  CI Gate, PR, CODE_SEL unset: a skipped code job fails.

Run: python3 -I .github/workflows/testdata/ci-v184-tests.py [ci.yml]
"""
import os
import re
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
YML = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(HERE), "ci.yml")
FAILS = []


def check(cond, msg):
    print(("ok   " if cond else "FAIL ") + msg)
    if not cond:
        FAILS.append(msg)


TEXT = open(YML).read()


def job_block(name):
    i = TEXT.find("\n  " + name + ":\n")
    if i < 0:
        sys.exit("FAIL: no job " + name)
    m = re.compile(r"\n  [a-z][\w-]*:\n").search(TEXT, i + 1)
    return TEXT[i:m.start() if m else len(TEXT)]


def step_script(text, name):
    m = re.search(r"\n      - name: " + re.escape(name) + r"\n(?:        [^\n]*\n|          [^\n]*\n)*?        run: \|\n((?:          [^\n]*\n|\n)*)", text)
    if not m:
        sys.exit("FAIL: no step " + name)
    return "\n".join(line[10:] for line in m.group(1).splitlines()) + "\n"


def job_if(name):
    m = re.search(r"\n    if: \$\{\{(.*)\}\}", job_block(name))
    return m.group(1) if m else ""


# S0: shape.
m = re.search(r"\n  CODE_PATTERN: '([^'\n]*)'\n", TEXT)
CODE = m.group(1) if m else None
check(CODE not in (None, ""), "S0 CODE_PATTERN is set")
pre = job_block("preflight")
check("      code_paths: ${{ steps.diff.outputs.code_paths }}" in pre, "S0 preflight exports code_paths")
check("MERGE_QUEUE: ${{ vars.CI_MERGE_QUEUE }}" in pre, "S0 the diff step reads CI_MERGE_QUEUE")
check("needs.preflight.outputs.code_paths != 'false'" in job_if("integration-image")
      and "make docker-build-it" in job_block("integration-image"),
      "S0 integration-image builds no integration image on code_paths false")
check("code_paths" not in job_if("toolchain") and "make docker-build-toolchain" in job_block("toolchain"),
      "S0 toolchain still builds the toolchain image on code_paths false")
gate = job_block("ci-gate")
codejobs = re.findall(r"check ([\w-]+) \"\$RESULT_\w+\" (code|full)", gate)
check(len(codejobs) >= 8, f"S0 CI Gate tags {len(codejobs)} jobs code or full")
for job, tier in codejobs:
    if job == "template-harness":
        continue
    # mf2192a (#2192): a job that needs only the toolchain image (which builds
    # on code_paths false) carries the code_paths term itself.
    check("needs.integration-image.outputs.it_image != ''" in job_if(job)
          or "needs.preflight.outputs.code_paths != 'false'" in job_if(job),
          f"S0 {job} ({tier}) skips on code_paths false (integration-image's it_image or its own code_paths term)")
check("CODE_SEL: ${{ needs.preflight.outputs.code_paths != 'false' }}" in gate, "S0 CI Gate reads CODE_SEL")


def matches(pat, path):
    return subprocess.run(["grep", "-qE", "--", pat], input=path + "\n", text=True).returncode == 0


# R1: the repository's own pattern.
if CODE:
    for f in ("CHANGELOG.md", "ROADMAP.md", "icon.svg", "icon-trans.svg"):
        check(not matches(CODE, f), f"R1 CODE_PATTERN leaves out {f}")
    for f in ("pkg/x/x.go", "go.mod", "sdk/go/go.sum", "Makefile", ".github/workflows/ci.yml", ".dockerignore",
              "docs/cluster-verification/examples/a.yaml", "docs/a.md", "sdk/typescript/package-lock.json",
              "sdk/typescript/src/wails.ts", "build/docker/devcontainer/Dockerfile", "scripts/ci-image.sh",
              "test/integration/x_test.go", "lockstep-baseline", "assets/logo.svg", "newdir/x.go", "newdir/Makefile"):
        check(matches(CODE, f), f"R1 CODE_PATTERN matches {f}")

DIFF = step_script(pre, "Is every changed file docs or markdown?")


def git(d, *a):
    subprocess.run(["git", "-C", d, *a], check=True, capture_output=True)


WF_ENV = {k: re.search(r"\n  " + k + r": '([^'\n]*)'\n", TEXT).group(1)
          for k in ("WEB_ONLY_PATTERN", "WEB_GO_PATTERN", "CLUSTERPROOF_PATTERN")}


def scenario(files, event="pull_request", full="false", queue="true", code=r"\.go$|(^|/)go\.(mod|sum)$|^Makefile$",
             integ=r"^pkg/", bad_base=False):
    with tempfile.TemporaryDirectory() as d:
        git(d, "init", "-q", "-b", "main")
        git(d, "config", "user.email", "t@example.invalid")
        git(d, "config", "user.name", "t")
        git(d, "config", "commit.gpgsign", "false")
        for f in ("go.mod", "main.go", "README.md", "Makefile"):
            open(os.path.join(d, f), "w").write("base\n")
        git(d, "add", "-A")
        git(d, "commit", "-qm", "base")
        base = subprocess.run(["git", "-C", d, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        for f in files:
            p = os.path.join(d, f)
            os.makedirs(os.path.dirname(p) or d, exist_ok=True)
            open(p, "a").write("change\n")
        git(d, "add", "-A")
        git(d, "commit", "-qm", "head")
        head = subprocess.run(["git", "-C", d, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        out = os.path.join(d, "out")
        env = dict(os.environ, BASE=("0" * 40 if bad_base else base), HEAD=head, EVENT=event,
                   CI_FULL_LABEL=full, MERGE_QUEUE=queue, GITHUB_OUTPUT=out, CODE_PATTERN=code,
                   DOCS_ONLY_PATTERN=r"(\.md$|^docs/)", INTEGRATION_PATTERN=integ, **WF_ENV)
        r = subprocess.run(["bash", "-e", "-c", DIFF], cwd=d, env=env, capture_output=True, text=True)
        o = dict(l.split("=", 1) for l in open(out).read().split()) if os.path.exists(out) else {}
        return r.returncode, o


ROOT = ["CHANGELOG.md", "icon.svg"]
rc, o = scenario(["icon.svg"])
check(rc == 0 and o.get("code_paths") == "false" and o.get("integration_paths") == "false" and o.get("docs_only") == "false",
      "C1 queue, a diff that misses CODE_PATTERN: code_paths=false, integration_paths=false")
if CODE:
    rc, o = scenario(ROOT, code=CODE)
    check(rc == 0 and o.get("code_paths") == "false", "C1 queue, root CHANGELOG.md and icon.svg, the repository's pattern: code_paths=false")
rc, o = scenario(["icon.svg", "pkg/a.go"])
check(rc == 0 and o.get("code_paths") == "true", "C2 queue, one Go file: code_paths=true")
for q in ("", "false", "TRUE"):
    rc, o = scenario(["icon.svg"], queue=q)
    check(rc == 0 and o.get("code_paths") == "true", f"C3 CI_MERGE_QUEUE={q!r}: code_paths=true")
rc, o = scenario(["icon.svg"], code=".")
check(rc == 0 and o.get("code_paths") == "true", "C4 '.': code_paths=true")
rc, o = scenario(["icon.svg"], code="")
check(rc == 0 and o.get("code_paths") == "true", "C5 an empty CODE_PATTERN: code_paths=true")
rc, o = scenario(["icon.svg"], code="(")
check(rc == 0 and o.get("code_paths") == "true", "C6 a CODE_PATTERN grep refuses: code_paths=true")
rc, o = scenario(["icon.svg"], bad_base=True)
check(rc == 0 and o.get("code_paths") == "true" and o.get("docs_only") == "false", "C7 an unreadable diff: code_paths=true")
for ev in ("push", "merge_group"):
    rc, o = scenario(["icon.svg"], event=ev)
    check(rc == 0 and o.get("code_paths") == "true" and o.get("integration_paths") == "true",
          f"C8 {ev}: code_paths=true, integration_paths=true")

rc, o = scenario(["docs/plan.md"], full="true")
check(rc == 0 and o.get("docs_only") == "true" and o.get("integration_paths") == "false",
      "F1 queue, ci:full, docs-only: docs_only=true, integration_paths=false")
rc, o = scenario(["sdk/typescript/src/client.ts"], full="true")
check(rc == 0 and o.get("web_only") == "true", "F2 queue, ci:full, web-only: web_only=true")
rc, o = scenario(["docs/plan.md"], full="true", queue="")
check(rc == 0 and o.get("docs_only") == "false" and o.get("code_paths") == "true",
      "F3 no queue, ci:full, docs-only: every scope off (v1.41)")
rc, o = scenario(["docs/plan.md"], queue="")
check(rc == 0 and o.get("docs_only") == "true", "F4 no queue, no label, docs-only: docs_only=true (v1.24)")

GATE = step_script(gate, "Fail closed on any non-success")
RESULTS = dict(re.findall(r"\n          (RESULT_\w+): \$\{\{ needs\.([\w-]+)\.result \}\}", gate))


def run_gate(results, event, **kw):
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "FULL_TIER": "false", "NIGHTLY": "false",
           "DRAFT": "false", "DOCS_ONLY": "false", "DOCS_PUSH": "false", "WEB_ONLY": "false", "CLUSTERPROOF": "false", "CONFORMANCE": "false",
           "INTEGRATION_SEL": "true", "CODE_SEL": "true", "VERDICT": "run", "PROOF": "", "PR_PROVEN_JOBS": "",
           "PULL": "true" if event == "pull_request" else "false"}
    for var, job in RESULTS.items():
        env[var] = results.get(job, "success")
    env.update(kw)
    env = {k: v for k, v in env.items() if v is not None}
    r = subprocess.run(["bash", "-e", "-c", GATE], env=env, capture_output=True, text=True)
    return r.returncode, r.stdout + r.stderr


SKIPPED = {j: "skipped" for j, _ in codejobs}
base = {"soak": "skipped", "clusterproof-soak": "skipped",
        "etcd-conformance-image": "skipped", "etcd-conformance": "skipped", "etcd-conformance-result": "skipped"}
rc, log = run_gate(dict(base, **SKIPPED), "pull_request", CODE_SEL="false", FULL_TIER="true", INTEGRATION_SEL="false")
check(rc == 0 and "SKIP image (no changed file matches CODE_PATTERN" in log, "G1 PR, CODE_SEL false: skipped code and full jobs pass")
rc, log = run_gate(dict(base, lint="skipped", **SKIPPED), "pull_request", CODE_SEL="false", INTEGRATION_SEL="false")
check(rc != 0 and "FAIL lint (skipped)" in log, "G2 PR, CODE_SEL false: a skipped pr job fails")
rc, log = run_gate(dict(base, row="skipped", image="skipped"), "merge_group", FULL_TIER="true", CODE_SEL="false")
check(rc != 0 and "FAIL image (skipped)" in log, "G3 merge_group: CODE_SEL proves nothing")
rc, log = run_gate(dict(base, image="skipped"), "pull_request", CODE_SEL=None)
check(rc != 0 and "FAIL image (skipped)" in log, "G4 PR, CODE_SEL unset: a skipped code job fails")

print(f"ci-v184-tests: {len(FAILS)} failure(s)")
sys.exit(1 if FAILS else 0)
