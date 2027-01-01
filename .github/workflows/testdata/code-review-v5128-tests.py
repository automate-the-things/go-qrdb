"""code-review-v5128-tests.py -- the regression tests for code-review.yml
v5.12.8 (hosted load: a new head cancels the PR's runs on older heads, and
never a run on its own head).

The `supersede` job's step is read out of the workflow file, not copied, and
run under bash and jq against a fake forge (a `curl` on PATH that answers
from canned bodies and logs every request with its method). Nothing reaches
the network.

  S. THE JOB: GitHub only, `synchronize` or `reopened` only, on a hosted
     image; `actions: write` and `pull-requests: read` and nothing else; no
     checkout, no concurrency group; nothing needs it; the gate still needs
     exactly scope and review, and no workflow-level group takes a `labeled`
     run (v5.9.4; v5.12.18 added one for head-changing events only).
  C. THE CANCEL: a queued or running run of the same PR on an older head is
     cancelled. Never: a run on this head (a `labeled` twin), a run whose
     head_sha or run-name head is this head (either one is enough to keep
     it), another PR's run (PR #70 is not PR #7), this run, a run with no
     run-name match, a run whose review is in progress. A live head that is
     not the event's head, or a closed PR, cancels nothing.
  E. ERRORS: every API error (the PR, this run, a listing, a run's jobs, the
     cancel) is a warning and exit 0; nothing after it is cancelled.

Run: python3 -I software/templates/github-actions/testdata/code-review-v5128-tests.py [workflow]
"""
import json
import pathlib
import re
import subprocess
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOW = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE.parent / "code-review.yml"
FAILS = []
HEAD = "a" * 40
OLD = "c" * 40
OLDER = "d" * 40
API = "https://api.github.test/repos/o/r"
STEP = "Cancel this PR's runs on an older head"
STATUSES = ("queued", "in_progress", "waiting", "pending", "requested")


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
    return once(r"\n  " + re.escape(name) + r":\n(.*?)(?=\n  [a-z][a-z0-9-]*:\n|\Z)", src, f"the job '{name}'")


def step(text, name):
    return once(r"\n      - name: " + re.escape(name) + r"\n(.*?)(?=\n      - (?:name|uses): |\Z)",
                text, f"the step '{name}'")


def run_script(text):
    body = once(r"\n        run: \|\n(.*)", "\n" + text, "a run block")
    lines = []
    for line in body.split("\n"):
        if line.strip() and not line.startswith("          "):
            break
        lines.append(line[10:])
    return "\n".join(lines) + "\n"


FAKE_CURL = r'''#!/usr/bin/env python3
import fnmatch, json, os, sys
args = sys.argv[1:]
out = fmt = None
url = None
method = "GET"
i = 0
while i < len(args):
    a = args[i]
    if a in ("-o", "-w", "-X", "-H", "--proto", "--max-time", "--retry", "--data-binary"):
        if a == "-o": out = args[i + 1]
        elif a == "-w": fmt = args[i + 1]
        elif a == "-X": method = args[i + 1]
        i += 2
        continue
    if not a.startswith("-"):
        url = a
    i += 1
base = os.environ["FAKE_BASE"]
path = url[len(base):] if url.startswith(base) else url
req = method + " " + path
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(req + "\n")
code, body = 404, '{"message":"no route"}'
for glob, c, b in json.loads(os.environ["FAKE_ROUTES"]):
    if fnmatch.fnmatchcase(req, glob):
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


def title(pr, sha, base="main"):
    return f"Code Review: PR #{pr} into {base} at {sha}"


def routes(runs, jobs=None, live=HEAD, state="open", pr_code=200, me_code=200,
           list_code=200, jobs_code=200, cancel_code=202):
    """runs: {status: [(id, head_sha, display_title)]}; jobs: {id: review status}. This run is 9000."""
    jobs = jobs or {}
    r = [["GET /pulls/7", pr_code, json.dumps({"state": state, "head": {"sha": live}})],
         ["GET /actions/runs/9000", me_code, json.dumps({"workflow_id": 5})]]
    for st in STATUSES:
        body = json.dumps({"workflow_runs": [
            {"id": i, "head_sha": h, "display_title": t, "status": st} for i, h, t in runs.get(st, [])]})
        r.append([f"GET /actions/workflows/5/runs?event=pull_request_target&status={st}&*", list_code, body])
    for i, rs in jobs.items():
        r.append([f"GET /actions/runs/{i}/jobs?*", jobs_code, json.dumps({"jobs": [
            {"name": "Review scope (InfoSec guard)", "status": "completed"},
            {"name": "Codex review", "status": rs}]})])
    r.append(["GET /actions/runs/*/jobs?*", jobs_code, json.dumps({"jobs": [
        {"name": "Review scope (InfoSec guard)", "status": "queued"},
        {"name": "Codex review", "status": "queued"}]})])
    r.append(["POST /actions/runs/*/cancel", cancel_code, ""])
    return r


def run(script, rts):
    with tempfile.TemporaryDirectory() as d:
        tmp = pathlib.Path(d)
        bin_dir = tmp / "bin"
        bin_dir.mkdir()
        (bin_dir / "curl").write_text(FAKE_CURL)
        (bin_dir / "curl").chmod(0o755)
        log = tmp / "requests.log"
        log.write_text("")
        env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "HOME": str(tmp), "FAKE_LOG": str(log),
               "FAKE_ROUTES": json.dumps(rts), "FAKE_BASE": API, "REPO_API": API,
               "PR_NUM": "7", "EVENT_SHA": HEAD, "GITHUB_RUN_ID": "9000", "GH_API_TOKEN": "<REDACTED>"}
        out = subprocess.run(["bash", "-c", script], cwd=tmp, env=env,
                             capture_output=True, text=True, check=False, timeout=60)
        return out.returncode, out.stdout + out.stderr, log.read_text().splitlines()


def cancels(reqs):
    return sorted(int(r.split("/")[3]) for r in reqs if r.startswith("POST /actions/runs/") and r.endswith("/cancel"))


def main():
    if not WORKFLOW.is_file():
        fatal(f"no workflow at {WORKFLOW}")
    src = WORKFLOW.read_text()
    once(r"^# code-review-template: (v5\.12\.([89]|\d\d)|v5\.(1[3-9]|[2-9]\d)\.\d+)\b", src, "a version at or above v5.12.8")
    sup = job(src, "supersede")
    script = run_script(step(sup, STEP))

    # S. The job.
    check("name: Cancel superseded runs\n" in sup, "S1 the job is named `Cancel superseded runs`")
    cond = once(r"\n    if: >-\n(.*?)\n    runs-on:", "\n" + sup, "the job's if")
    check("github.server_url == 'https://github.com'" in cond, "S2 GitHub only")
    check("github.event.action == 'synchronize'" in cond and "github.event.action == 'reopened'" in cond
          and "labeled" not in cond, "S3 synchronize or reopened only, never labeled")
    check("runs-on: ${{ github.server_url == 'https://github.com' && 'ubuntu-latest' || 'bigdisk' }}" in sup,
          "S4 hosted on github.com")
    perms = once(r"\n    permissions:\n(.*?)\n    env:", "\n" + sup, "the job's permissions")
    keys = sorted(re.findall(r"^      ([a-z-]+):", perms, re.M))
    check(keys == ["actions", "pull-requests"] and "actions: write" in perms
          and "pull-requests: read" in perms, f"S5 actions: write, pull-requests: read only ({keys})")
    check("checkout" not in sup and "concurrency" not in sup, "S6 no checkout, no concurrency group")
    # v5.13.0: the codex job carries a folded copy of the step (its body
    # names supersede-api.json), so the word alone no longer proves it;
    # no job's needs: names the job, and none reads its result or outputs.
    rest = re.sub(r"\n  supersede:\n.*?(?=\n  [a-z][a-z0-9-]*:\n)", "\n", src, flags=re.S).split("\njobs:\n", 1)[1]
    check(re.search(r"\n    needs:[^\n]*supersede", rest) is None and "needs.supersede" not in rest,
          "S7 nothing needs the job")
    check(re.search(r"\n    needs: \[scope, review(, runner(, norunner)?)?\]\n", job(src, "gate")) is not None, "S8 the gate needs exactly scope and review (v5.20.0: and the route)")
    # v5.12.18: a workflow group came, but a `labeled` run stays out of
    # every shared group (v5.9.4); code-review-v51218-tests.py evaluates it.
    wg = re.search(r"^concurrency:\n  group: (.*)$", src, re.M)
    check(wg is None or "github.event.action != 'labeled'" in wg.group(1) and "github.run_id" in wg.group(1),
          "S9 no workflow-level group that a `labeled` run shares (v5.9.4, v5.12.18)")
    posts = set(re.findall(r'api POST "([^"]+)"', script))
    check(posts == {"/actions/runs/$id/cancel"}, f"S10 the only write is the run cancel ({posts})")

    # C. The cancel.
    old = (101, OLD, title(7, OLD))
    rc, out, reqs = run(script, routes({"queued": [old], "in_progress": [(102, OLDER, title(7, OLDER))]}))
    check(rc == 0 and cancels(reqs) == [101, 102], f"C1 two older-head runs of the PR are cancelled ({cancels(reqs)})")
    same = [(201, HEAD, title(7, HEAD)), (202, HEAD, title(7, HEAD, "release"))]
    rc, out, reqs = run(script, routes({"queued": same, "in_progress": [(203, HEAD, title(7, HEAD))]}))
    check(rc == 0 and cancels(reqs) == [], "C2 runs on this head (labeled twins, another base) are never cancelled")
    rc, out, reqs = run(script, routes({"queued": [(301, HEAD, title(7, OLD)), (302, OLD, title(7, HEAD))]}))
    check(rc == 0 and cancels(reqs) == [], "C3 either head_sha or the run-name head on this head keeps the run")
    rc, out, reqs = run(script, routes({"queued": [(401, OLD, title(70, OLD)), (402, OLD, title(17, OLD))]}))
    check(rc == 0 and cancels(reqs) == [], "C4 another PR's run (#70, #17) is never cancelled")
    rc, out, reqs = run(script, routes({"in_progress": [(9000, OLD, title(7, OLD))]}))
    check(rc == 0 and cancels(reqs) == [], "C5 this run is never cancelled")
    rc, out, reqs = run(script, routes({"queued": [(501, OLD, "Code Review"), (502, OLD, None),
                                                   (503, OLD, title(7, OLD) + " x")]}))
    check(rc == 0 and cancels(reqs) == [], "C6 a run whose run-name is not the template's is never cancelled")
    rc, out, reqs = run(script, routes({"in_progress": [(601, OLD, title(7, OLD)), (602, OLDER, title(7, OLDER))]},
                                       jobs={601: "in_progress", 602: "completed"}))
    check(rc == 0 and cancels(reqs) == [602] and "Run 601: its review is in progress" in out,
          f"C7 a run whose review is in progress is left alone ({cancels(reqs)})")
    rc, out, reqs = run(script, routes({"queued": [old]}, live=OLDER))
    check(rc == 0 and cancels(reqs) == [] and not any("/actions/workflows/" in r for r in reqs),
          "C8 a live head that is not the event's head cancels nothing and lists nothing")
    rc, out, reqs = run(script, routes({"queued": [old]}, state="closed"))
    check(rc == 0 and cancels(reqs) == [], "C9 a closed PR cancels nothing")
    rc, out, reqs = run(script, routes({"queued": [old], "waiting": [old]}))
    check(rc == 0 and cancels(reqs) == [101], "C10 a run listed under two statuses is cancelled once")
    rc, out, reqs = run(script, routes({}))
    check(rc == 0 and cancels(reqs) == [] and "No run of PR 7 on an older head" in out, "C11 nothing to cancel")
    newer = (9500, OLDER, title(7, OLDER))
    rc, out, reqs = run(script, routes({"queued": [old, newer], "in_progress": [(9001, OLDER, title(7, OLDER))]}))
    check(rc == 0 and cancels(reqs) == [101],
          f"C12 a run newer than this one (a later head's) is never cancelled, only older ones ({cancels(reqs)})")

    # E. Errors: a warning, exit 0, nothing more cancelled.
    for what, kw in (("the PR", {"pr_code": 500}), ("this run", {"me_code": 500}),
                     ("a listing", {"list_code": 502}), ("a run's jobs", {"jobs_code": 500})):
        rc, out, reqs = run(script, routes({"queued": [old]}, **kw))
        check(rc == 0 and cancels(reqs) == [] and "::warning::Cancel superseded runs:" in out,
              f"E {what} answering an error: a warning, exit 0, no cancel")
    rc, out, reqs = run(script, routes({"queued": [old, (102, OLDER, title(7, OLDER))]}, cancel_code=409))
    check(rc == 0 and cancels(reqs) == [101] and "::warning::" in out,
          "E the cancel answering an error: a warning, exit 0, nothing after it")

    print(f"{'ALL PASS' if not FAILS else f'{len(FAILS)} FAILED'}")
    sys.exit(1 if FAILS else 0)


main()
