"""Behavioural tests of ci-template v1.80's merge_group pull request proof:
a pull_request run records the tree it tests as the `tested-tree` annotation
on its Preflight job; a merge_group run whose commit has a tree that a
pull_request run of the queued head recorded, with CI Gate and every
fast-tier job green, takes the verdict `pr-proven`; anything else leaves `run`.
CUSTOMIZE (go-qrdb): the guard step is `Is this pull request run held?
(v1.67)`; the job names are go-qrdb's. The guard step runs under bash with a
fake curl on PATH that answers by URL:
  R1   same tree, a green PR run: pr-proven, proof its id
  R1a  the reads name the PR, this commit, the PR run filter and the PR run's
       Preflight annotations, and not the PR head commit
  R2   the recorded tree differs (main moved, a group of PRs): run
  R3   CI Gate not success: run
  R4   a fast-tier job missing (a held or docs-only PR run): run
  R5   a fast-tier job skipped or failed: run
  R6   the newest run that passes is taken
  R7   a failed read (pulls, commits, runs, jobs, annotations): run, warning,
       empty proof
  R8   a head ref that is not gh-readonly-queue/<base>/pr-<n>-*: run, warning
  R9   a push to main makes no PR proof call; a pull_request run reads only
       its own commit and records its tree; a failed read warns
  R10  CI Gate excuses a skipped job only when it is in PR_PROVEN_JOBS, and
       docker-build and the full tier are not in it
"""
import json
import os
import re
import stat
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
CI = os.path.join(os.path.dirname(HERE), "ci.yml")
failures = []
SHA = "a" * 40
HEAD = "c" * 40
TREE = "e" * 40


def check(cond, msg):
    if not cond:
        failures.append(msg)
        print(f"FAIL: {msg}")
    else:
        print(f"PASS: {msg}")


def step_script(text, name):
    m = re.search(r"\n      - name: " + re.escape(name) + r"\n(?:        [^\n]*\n)*?        run: \|\n((?:          [^\n]*\n|\n)*)", text)
    if not m:
        return None
    return "\n".join(line[10:] for line in m.group(1).splitlines())


FAKE_CURL = r"""#!/bin/bash
out= url=
while [ $# -gt 0 ]; do
  case "$1" in -o) out=$2; shift 2;; -H|-w|--max-time) shift 2;; -*) shift;; *) url=$1; shift;; esac
done
echo "$url" >> "$FAKE_DIR/urls"
case "$url" in
  */actions/workflows/ci.yml/runs\?*) f="$FAKE_DIR/runs";;
  */actions/runs/*/jobs\?*) id=${url%/jobs\?*}; id=${id##*/}; f="$FAKE_DIR/jobs.$id";;
  */pulls/*) f="$FAKE_DIR/pull";;
  */git/commits/*) f="$FAKE_DIR/commit.${url##*/}";;
  */check-runs/*/annotations\?*) id=${url%/annotations\?*}; id=${id##*/}; f="$FAKE_DIR/ann.$id";;
  *) f=/nonexistent;;
esac
if [ ! -f "$f" ]; then printf 404; exit 0; fi
head -1 "$f" | tr -d '\n'; tail -n +2 "$f" > "${out:-/dev/null}"
"""

FAST = ["Preflight", "Devcontainer images", "Devcontainer image [lint]", "Lint Gates [toolchain image]",
        "Devcontainer image [build]"] + [f"Unit [make coverage-leg {l}]" for l in ("tenant", "sdk")] + [
        "Unit [make coverage-merge]", "Unit [make test-clusterproof]", "Unit [make coverage-fts]",
        "Test (TypeScript SDK + desktop frontend)", "Integration (cluster)",
        "Template Harness [hosted, python3]", "Signatures", "CI Gate"] + [
        f"Unit [make test-tags-leg {l}]" for l in ("lint", "cbor")]
GREEN = [(n, "success") for n in FAST]


def write(d, name, code, obj):
    with open(os.path.join(d, name), "w") as f:
        f.write(f"{code}\n{json.dumps(obj)}\n")


def run(script, event="merge_group", ref="refs/heads/gh-readonly-queue/main/pr-12-" + "b" * 40,
        head_ref=None, pull=(200, HEAD), trees=(TREE, TREE), commit_code=200,
        runs=None, jobs=None, token="placeholder", ann_code=200):
    with tempfile.TemporaryDirectory() as d:
        bindir = os.path.join(d, "bin")
        os.mkdir(bindir)
        p = os.path.join(bindir, "curl")
        with open(p, "w") as f:
            f.write(FAKE_CURL)
        os.chmod(p, stat.S_IRWXU)
        write(d, "pull", pull[0], {"number": 12, "head": {"sha": pull[1]}})
        write(d, f"commit.{SHA}", commit_code, {"sha": SHA, "tree": {"sha": trees[0]}})
        write(d, f"commit.{HEAD}", commit_code, {"sha": HEAD, "tree": {"sha": trees[1]}})
        if runs is not None:
            write(d, "runs", runs[0], {"total_count": len(runs[1]), "workflow_runs": runs[1]})
        for i, (code, js) in (jobs or {}).items():
            write(d, f"jobs.{i}", code, {"jobs": [{"id": i * 1000 + k, "name": n, "conclusion": c}
                                                  for k, (n, c) in enumerate(js)]})
            # the PR run's Preflight (index 0) recorded trees[1] as its tested tree
            write(d, f"ann.{i * 1000}", ann_code, [{"title": "tested-tree", "message": trees[1]}])
        out = os.path.join(d, "output")
        open(out, "w").close()
        env = {"PATH": bindir + ":" + os.environ.get("PATH", "/usr/bin:/bin"),
               "FAKE_DIR": d, "RUNNER_TEMP": d, "GITHUB_OUTPUT": out,
               "HOLD": "", "EVENT": event, "REF": ref, "SHA": SHA,
               "MG_HEAD_REF": ref if head_ref is None else head_ref,
               "GH_RUNS_API": "https://api.github.com/repos/o/r/actions/workflows/ci.yml/runs",
               "GH_REPO_API": "https://api.github.com/repos/o/r",
               "JOB_TOKEN": token}
        if event != "merge_group":
            env["MG_HEAD_REF"] = ""
        r = subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True)
        o = open(out).read()
        up = os.path.join(d, "urls")
        urls = open(up).read().split() if os.path.exists(up) else []
    v = re.search(r"^verdict=(.*)$", o, re.M)
    pr = re.search(r"^proof=(.*)$", o, re.M)
    return (v.group(1) if v else None), (pr.group(1) if pr else None), r.stdout + r.stderr, urls


def prun(i, sha=HEAD, event="pull_request"):
    return {"id": i, "event": event, "head_sha": sha, "conclusion": "success", "status": "completed"}


def main():
    text = open(CI).read()
    guard = step_script(text, "Is this pull request run held? (v1.67)")
    check(guard is not None and "${{" not in guard, "R0 the guard step is found and its script reads only env")
    if guard is None:
        sys.exit(1)
    check("MG_HEAD_REF: ${{ github.event.merge_group.head_ref }}" in text, "R0a the guard reads merge_group.head_ref")

    v, p, out, urls = run(guard, runs=(200, [prun(7)]), jobs={7: (200, GREEN)})
    check(v == "pr-proven" and p == "7", f"R1 same tree and a green PR run: {v!r} {p!r} {out[-300:]}")
    check(any(u.endswith("/pulls/12") for u in urls) and any(u.endswith("/git/commits/" + SHA) for u in urls)
          and not any(u.endswith("/git/commits/" + HEAD) for u in urls)
          and any("event=pull_request" in u and f"head_sha={HEAD}" in u and "status=success" in u for u in urls)
          and any("/check-runs/7000/annotations" in u for u in urls),
          f"R1a the reads name the PR, this commit, the PR run filter and its Preflight annotations: {urls}")

    v, p, out, urls = run(guard, trees=(TREE, "f" * 40), runs=(200, [prun(7)]), jobs={7: (200, GREEN)})
    check(v == "run" and p == "" and "full suite runs" in out,
          f"R2 the recorded tree differs: {v!r} {p!r} {urls}")

    bad_gate = [(n, "failure" if n == "CI Gate" else c) for n, c in GREEN]
    v, p, _, _ = run(guard, runs=(200, [prun(7)]), jobs={7: (200, bad_gate)})
    check(v == "run" and p == "", f"R3 CI Gate not success: {v!r} {p!r}")

    for missing in ("Unit [make test-tags-leg ", "Lint Gates [toolchain image]", "Integration (cluster)"):
        js = [(n, c) for n, c in GREEN if not n.startswith(missing)]
        v, p, _, _ = run(guard, runs=(200, [prun(7)]), jobs={7: (200, js)})
        check(v == "run" and p == "", f"R4 {missing} missing: {v!r} {p!r}")
    js = [(n, c) for n, c in GREEN if not n.startswith("Unit [make coverage-leg")]
    v, p, _, _ = run(guard, runs=(200, [prun(7)]), jobs={7: (200, js)})
    check(v == "run" and p == "", f"R4 no coverage leg: {v!r} {p!r}")

    for concl in ("skipped", "failure", "cancelled"):
        js = [(n, concl if n == "Unit [make coverage-leg sdk]" else c) for n, c in GREEN]
        v, p, _, _ = run(guard, runs=(200, [prun(7)]), jobs={7: (200, js)})
        check(v == "run" and p == "", f"R5 a coverage leg {concl}: {v!r} {p!r}")
        js = [(n, concl if n == "Unit [make test-tags-leg cbor]" else c) for n, c in GREEN]
        v, p, _, _ = run(guard, runs=(200, [prun(7)]), jobs={7: (200, js)})
        check(v == "run" and p == "", f"R5 a test-tags leg {concl}: {v!r} {p!r}")

    v, p, _, _ = run(guard, runs=(200, [prun(5), prun(9), prun(8)]),
                     jobs={9: (200, bad_gate), 8: (200, GREEN), 5: (200, GREEN)})
    check(v == "pr-proven" and p == "8", f"R6 the newest passing run is taken: {v!r} {p!r}")

    for label, kw in (("pulls", {"pull": (500, HEAD)}), ("commits", {"commit_code": 502}),
                      ("runs", {"runs": (500, [])}), ("jobs", {"jobs": {7: (502, [])}}),
                      ("annotations", {"ann_code": 502})):
        kw.setdefault("runs", (200, [prun(7)]))
        kw.setdefault("jobs", {7: (200, GREEN)})
        v, p, out, _ = run(guard, **kw)
        check(v == "run" and p == "" and "could not be read" in out, f"R7 a failed {label} read: {v!r} {p!r}")

    v, p, out, urls = run(guard, head_ref="refs/heads/main", runs=(200, [prun(7)]), jobs={7: (200, GREEN)})
    check(v == "run" and p == "" and urls == [] and "could not be read" in out, f"R8 an unexpected head ref: {v!r} {p!r} {urls}")

    v, p, _, urls = run(guard, runs=(200, [prun(7)]), jobs={7: (200, GREEN)}, token="")
    check(v == "run" and p == "" and urls == [], f"R8a no job token: {v!r} {p!r} {urls}")

    v, p, out, urls = run(guard, event="pull_request", ref="refs/pull/12/merge", runs=(200, [prun(7)]), jobs={7: (200, GREEN)})
    check(v == "run" and p == "" and urls == ["https://api.github.com/repos/o/r/git/commits/" + SHA]
          and "::notice title=tested-tree::" + TREE in out,
          f"R9 a pull_request run reads only its commit and records its tree: {v!r} {p!r} {urls}")
    v, p, out, _ = run(guard, event="pull_request", ref="refs/pull/12/merge", commit_code=502)
    check(v == "run" and "::notice title=tested-tree::" not in out and "could not be read" in out,
          f"R9b a pull_request run whose tree cannot be read records none and warns: {v!r} {out[-200:]}")
    v, p, _, urls = run(guard, event="push", ref="refs/heads/main", runs=(200, []))
    check(not any("/pulls/" in u or "/git/commits/" in u for u in urls), f"R9 a push to main makes no PR proof call: {urls}")

    m = re.search(r"PR_PROVEN_JOBS: ([^\n]*)", text)
    jobs = m.group(1).split() if m else []
    check(bool(jobs) and not {"preflight", "docker-build", "signatures", "row", "integration-standalone",
                              "integration-features", "fips", "soak", "clusterproof-soak"} & set(jobs),
          f"R10 PR_PROVEN_JOBS excuses no build, full-tier or nightly job: {jobs}")
    for j in jobs:
        jm = re.search(r"\n  " + re.escape(j) + r":\n(?:    [^\n]*\n|\s*#[^\n]*\n)*?    if: ([^\n]*)", text)
        cond = jm.group(1) if jm else ""
        check("pr-proven" in cond or "verdict == 'run'" in cond, f"R10a {j} skips on pr-proven: {cond[:120]!r}")
    check("needs.preflight.outputs.verdict == 'pr-proven'" in text, "R10b docker-build runs on pr-proven")

    print(f"\n{len(failures)} failure(s)")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
