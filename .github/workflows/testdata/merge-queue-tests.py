"""Tests for ci-template v1.64 and later (owner direction 12-01): the merge queue and
GitHub-hosted runners by default. ci.yml takes the merge_group trigger; a
queue run is the full pull request gate set, CI Gate reports on the queue
ref under always(), each queue entry has its own concurrency group (no
ejection by a later entry), and every job runs hosted unless the repository
sets CI_RUNNER_POOL=balanced:

v1.67 (the Tenant Agent's order 2026-12-01 18:17Z): a pull_request run is the
fast tier and the merge_group run the full tier (M15-M17), a pull_request run
is held by preflight (M18-M20), and automerge re-runs a held run when a hold
label comes off (M22). automerge v13.6 also restarts a held run on its CI run's
completion, each such run in its own concurrency group (M22c), and v13.7
re-runs only the newest CI run on the head (M22d; v13.8: of the PR's own, M22e), with no schedule and no
job that merges (M23).

  python3 -I software/templates/github-actions/testdata/merge-queue-tests.py
"""
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CI = os.path.join(os.path.dirname(HERE), "ci.yml")
AUTOMERGE = os.path.join(os.path.dirname(HERE), "automerge.yml")
failures = []
QREF = "refs/heads/gh-readonly-queue/main/pr-{n}-{sha}"


def check(cond, msg):
    print(f"{'PASS' if cond else 'FAIL'}: {msg}")
    if not cond:
        failures.append(msg)


def evaluate(expr, ctx):
    """&& / || select a value as Python's and / or do; == compares."""
    py = re.sub(r"contains\(github\.event\.pull_request\.labels\.\*\.name, '([^']*)'\)",
                lambda m: repr(m.group(1) in ctx.get("labels", ())), expr)
    py = re.sub(r"format\('([^']*)', github\.([a-z_]+)\)",
                lambda m: repr(m.group(1).replace("{0}", ctx[m.group(2)])), py)
    py = re.sub(r"startsWith\(github\.([a-z_]+), '([^']*)'\)",
                lambda m: repr(ctx[m.group(1)].startswith(m.group(2))), py)
    py = re.sub(r"(github|vars)\.([A-Za-z_]+) (==|!=) '([^']*)'",
                lambda m: repr((ctx.get(m.group(2), "") == m.group(4)) == (m.group(3) == "==")), py)
    py = re.sub(r"(github|vars)\.([A-Za-z_]+)", lambda m: repr(ctx.get(m.group(2), "")), py)
    py = py.replace("&&", " and ").replace("||", " or ").replace("!", " not ")
    return eval(py, {"__builtins__": {}})


def main():
    text = open(CI).read()
    hv = re.match(r"# ci-template: v1\.(\d+)(?:\.\d+)? ", text)
    check(hv is not None and int(hv.group(1)) >= 64, "M0 the header names v1.64 or later")

    on = re.search(r"\non:\n(.*?)\n(?=\S)", text, re.S)
    check(on is not None and "\n  merge_group:\n    types: [checks_requested]" in on.group(1),
          "M1 on: takes merge_group, types [checks_requested]")
    check(on is not None and not re.search(r"\n  merge_group:\n    types: \[checks_requested\]\n    branches", on.group(1)),
          "M2 merge_group carries no branch filter (the ruleset scopes the queue)")

    m = re.search(r"\nconcurrency:\n  group: \$\{\{ github\.workflow \}\}-\$\{\{ (.*) \}\}\n", text)
    check(m is not None, "M3 the concurrency group is found")
    if m:
        g = lambda **kw: evaluate(m.group(1), dict({"repository": "o/r", "sha": "s"}, **kw))
        a = g(event_name="merge_group", ref=QREF.format(n=1, sha="a" * 40), sha="q1")
        b = g(event_name="merge_group", ref=QREF.format(n=2, sha="b" * 40), sha="q2")
        pr = g(event_name="pull_request", ref="refs/pull/1/merge")
        main = g(event_name="push", ref="refs/heads/main", sha="m1")
        check(a == QREF.format(n=1, sha="a" * 40), f"M4 a queue run groups by its queue ref, got {a!r}")
        check(len({a, b, pr, main}) == 4, "M5 two queue entries, the PR and main share no group: no ejection")

    tier = re.search(r"\n  CI_FULL_TIER: \$\{\{ (.*) \}\}\n", text)
    check(tier is not None and evaluate(tier.group(1), {"event_name": "merge_group", "ref": QREF.format(n=1, sha="a" * 40)}) is True,
          "M6 CI_FULL_TIER is true on merge_group: the full gate set")

    pre = re.search(r"\n  preflight:\n(.*?)\n  [a-z]", text, re.S)
    # v1.76 (Tenant Agent order 17:34Z, item 412): preflight runs on
    # ubuntu-latest on every event; the v1.65/v1.66 balanced placement is
    # withdrawn, so no form of it and no CI_PREFLIGHT_RUNS_ON read is left.
    # v1.89.1 (Tenant Agent order 2026-12-26 16:29Z): v1.89.0's merge queue
    # unit for a merge_group run is withdrawn too.
    ro = pre and re.findall(r"\n    runs-on: (.*)\n", pre.group(1))
    # v1.95.0: only the first attempt of a same-repository pull request's run
    # may leave ubuntu-latest, by the exact text below; a merge_group never.
    light = ("github.server_url == 'https://github.com' && vars.CI_RUNNER_POOL == 'balanced' && "
             "github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository && "
             "github.run_attempt == 1 && contains(fromJSON('[\"light\",\"bigdisk\",\"bigdisk-docker\"]'), vars.CI_LIGHT_RUNNER) && "
             "fromJSON(format('[\"self-hosted\",\"linux\",\"x64\",\"{0}\",\"pr-tier\"]', vars.CI_LIGHT_RUNNER)) || ")
    check(ro == ["${{ " + light + "'ubuntu-latest' }}   # a light job"],
          f"M7 preflight runs on ubuntu-latest in a merge_group run and on every event but a same-repository pull request: {ro}")
    code = "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("#"))
    check("vars.CI_PREFLIGHT_RUNS_ON" not in code,
          "M8 CI_PREFLIGHT_RUNS_ON is read nowhere (CI_RUNNER_POOL stays in the selection step for the later jobs)")

    # v1.76 (item 412): a ci:full PR runs Integration only when a changed
    # file matches INTEGRATION_PATTERN; the output is false on no other event.
    # CUSTOMIZE (go-qrdb): the template's integration job is go-qrdb's
    # integration-features and integration-standalone, whose if: puts the
    # term inside the parentheses before the ruling 214 draft skip.
    out = pre and "integration_paths: ${{ steps.diff.outputs.integration_paths }}" in pre.group(1)
    # CUSTOMIZE (go-qrdb, #2130): the template's INTEGRATION_PATTERN is '.'
    # (every file); go-qrdb narrows it to the paths that can change what the
    # Integration jobs test. The check reads the pattern from the env, refuses
    # an ERE construct Python's re reads differently from grep -E
    # (back-references, \d \w \s \b classes, \< \>, (? groups), and requires
    # it to match every path below that must run Integration and none that
    # must not.
    pat = re.search(r"\n  INTEGRATION_PATTERN: '([^'\n]*)'\n", text)
    pat_ok = False
    if pat is not None and re.search(r"\\[1-9dDwWsSbB<>]|\(\?", pat.group(1)) is None:
        try:
            ipat = re.compile(pat.group(1))
        except re.error:
            ipat = None
        must = ("pkg/server/server.go", "cmd/qrdbd/main.go", "sdk/go/node/node.go", "test/integration/x_test.go",
                "go.mod", "Makefile", ".github/workflows/ci.yml", "build/docker/devcontainer/Dockerfile")
        never = ("docs/SPEC.md", "sdk/typescript/src/rest.ts", "ROADMAP.md")
        pat_ok = (ipat is not None and all(ipat.search(p) for p in must)
                  and not any(ipat.search(p) for p in never))
    for job in ("integration-features", "integration-standalone"):
        integ = re.search(r"\n  " + job + r":\n(?:.*\n)*?    if: \$\{\{ (.*) \}\}[^\n]*\n", text)
        check(integ is not None and "&& needs.preflight.outputs.integration_paths != 'false' &&" in integ.group(1) and out
              and pat_ok,
              f"M24 {job} needs preflight's integration_paths, and INTEGRATION_PATTERN (ERE-safe) matches the"
              " Go code, integration test, module, Makefile, ci.yml and devcontainer paths but not docs,"
              " ROADMAP or the TypeScript SDK")
    diff = pre and re.search(r"integration_paths=true\n(.*?)\n          fi\n          if \[", pre.group(1), re.S)
    check(diff is not None and diff.group(1).lstrip().startswith('if [ "$EVENT" = pull_request ] && [ "$CI_FULL_LABEL" = true ]; then')
          and diff.group(1).count("integration_paths=false") == 1,
          "M24a integration_paths turns false only on a ci:full pull_request whose read, non-empty diff misses the pattern")
    check('elif [ "$3" = full ] && [ "${PULL}" = true ] && [ "${INTEGRATION_SEL}" != true ]; then' in text,
          "M24b CI Gate passes a skipped full job only on a pull request without integration paths")

    gate = re.search(r"\n  ci-gate:\n(?:.*\n)*?    if: \$\{\{ (.*) \}\}\n", text)
    check(gate is not None, "M9 the ci-gate if: is found")
    if gate:
        expr = (gate.group(1).replace("needs.preflight.outputs.verdict", "github.verdict")
                .replace("needs.preflight.outputs.hold", "github.hold").replace("needs.preflight.result", "github.presult"))
        for ev in ("merge_group", "pull_request"):
            for cancelled in (False, True):
                e = expr.replace("always()", "True").replace("cancelled()", repr(cancelled))
                got = evaluate(e, {"event_name": ev, "verdict": "run", "hold": "", "presult": "success"})
                check(bool(got), f"M10 CI Gate runs on {ev}, cancelled={cancelled}, so it never reads as a skip")
        e = expr.replace("always()", "True").replace("cancelled()", "True")
        check(not evaluate(e, {"event_name": "push", "verdict": "run", "hold": "", "presult": "success"}), "M11 a cancelled push run keeps !cancelled()")

    # v1.86.1 (owner order 12-11): CI_RUNNER_POOL is hosted, self-hosted or
    # balanced; any other value fails preflight; hosted emits hosted and exits.
    val = re.search(r'case "\$\{POOL:-\}" in\n *hosted \| self-hosted \| balanced\) ;;\n *\*\)\n(.*?);;\n *esac\n', text, re.S)
    check(val is not None and "::error::" in val.group(1) and "exit 1" in val.group(1),
          "M12a the selection fails on a CI_RUNNER_POOL that is not hosted, self-hosted or balanced")
    sel = re.search(r'if \[ "\$POOL" = hosted \]; then\n(.*?)\n *fi\n', text, re.S)
    check(sel is not None and 'emit "$HOSTED" "$HOSTED"' in sel.group(1) and "exit 0" in sel.group(1),
          "M12 the selection emits hosted and exits when CI_RUNNER_POOL is hosted")
    check("POOL: ${{ vars.CI_RUNNER_POOL }}" in text, "M13 the selection reads vars.CI_RUNNER_POOL")
    i_pool, i_fork = text.find('"$POOL" = hosted'), text.find("v1.52", text.find('"$POOL" = hosted'))
    check(0 < i_pool < i_fork, "M14 the hosted default comes before the v1.52 fork case")

    # v1.67: the tier split.
    if tier:
        t = lambda **kw: evaluate(tier.group(1), kw)
        check(t(event_name="pull_request", ref="refs/pull/1/merge") is False,
              "M15 CI_FULL_TIER is false on a pull_request: the fast tier")
        check(t(event_name="pull_request", ref="refs/pull/1/merge", labels=("ci:full",)) is True,
              "M16 CI_FULL_TIER is true on a pull_request labelled ci:full")
        full = [t(event_name="merge_group", ref=QREF.format(n=1, sha="a" * 40)),
                t(event_name="push", ref="refs/heads/main"), t(event_name="schedule", ref="refs/heads/main"),
                t(event_name="workflow_dispatch", ref="refs/heads/main")]
        check(all(x is True for x in full) and t(event_name="workflow_dispatch", ref="refs/heads/x") is False,
              "M17 CI_FULL_TIER is true on merge_group, a push to main, a schedule run and a dispatch on main; false on a dispatch off main")
    # CUSTOMIZE (go-qrdb): the template's integration job is go-qrdb's
    # integration-features and integration-standalone, whose if: wraps the
    # tier and the code-tier terms in one pair of parentheses before the
    # ruling 214 draft skip (test/buildgates ci_tiers_test fullTierIf).
    for job in ("integration-features", "integration-standalone"):
        integ = re.search(r"\n  " + job + r":\n(?:.*\n)*?    if: \$\{\{ \((.*) \}\}[^\n]*\n", text)
        check(tier is not None and integ is not None and integ.group(1).startswith(tier.group(1) + " && "),
              f"M15a the {job} job's if: begins with CI_FULL_TIER's expression")
        res = "RESULT_" + job.upper().replace("-", "_")
        check(f'check {job} "${res}" full' in text, f"M15b CI Gate reads {job} as full")
    # v1.67: held runs.
    # CUSTOMIZE (go-qrdb): ruling 214 keeps preflight's v1.26 draft skip
    # (test/buildgates ci_draft_skip_test: every job but CI Gate skips on a
    # draft, and the gate fails a draft), so a draft never reaches the hold
    # step; preflight's only job-level if: is that draft skip.
    pre_ifs = re.findall(r"\n    if: ([^\n]*)", pre.group(1).split("    steps:\n")[0]) if pre else []
    check(pre is not None and [i.split("   #")[0] for i in pre_ifs] == ["${{ !github.event.pull_request.draft }}"],
          "M18 preflight's only job-level if: is the ruling 214 draft skip")
    steps = re.findall(r"\n      - (?:name: ([^\n]*)|uses: [^\n]*)\n((?:        [^\n]*\n)*)", pre.group(1) + "\n") if pre else []
    check(bool(steps) and steps[0][0] == "Hold a pull request run (v1.67)"
          and "        if: ${{ github.event_name == 'pull_request' }}\n" in steps[0][1],
          "M19 preflight's first step is the hold step, on pull_request only")
    later = steps[2:]
    # CUSTOMIZE (go-qrdb): a step with its own condition (the go-objstore
    # import check, on a docs-only PR) puts the held term first, joined by &&.
    check(len(later) >= 4 and all("if: ${{ steps.guard.outputs.verdict != 'held' }}" in s[1]
                                  or "if: ${{ steps.guard.outputs.verdict != 'held' && " in s[1] for s in later),
          "M20 every preflight step after the guard skips on a held run")
    check('elif [ "$EVENT" = pull_request ] && [ -n "$HOLD" ]; then' in text and text.count("verdict=held") == 1,
          "M20a the guard sets held on a pull_request only")
    am = open(AUTOMERGE).read()
    # M21 (v13.4's update_branch under CI_MERGE_QUEUE) went with the merge job in v13.7.
    rj = re.search(r"\n  restart-held:\n(.*)", am, re.S)
    check(rj is not None and "github.server_url == 'https://github.com'" in rj.group(1)
          and "github.event.action == 'unlabeled'" in rj.group(1)
          and "github.event.label.name == 'needs-owner'\n" in rj.group(1)
          and "actions/runs/$id/rerun" in rj.group(1),
          "M22 automerge re-runs a held run when needs-owner is removed, on github.com only")
    check(rj is not None and "needs-coordinator" not in rj.group(1) and "do-not-finish" not in rj.group(1),
          "M22a v13.5: no abolished label restarts a held run")
    check(rj is not None and "github.event_name == 'workflow_run' && github.event.workflow_run.name == 'CI'" in rj.group(1)
          and "github.event.workflow_run.event == 'pull_request'" in rj.group(1)
          and "format('ci-run-{0}', github.event.workflow_run.id)" in am,
          "M22c v13.6: a completed pull_request CI run reaches the restart, in a concurrency group of its own")
    check(re.match(r"# automerge v13\.8\b", am) is not None and rj is not None
          and "HEAD_BRANCH: ${{ github.event.workflow_run.head_branch }}" in rj.group(1)
          and rj.group(1).index('newest=$(latest)') < rj.group(1).index("actions/runs/$id/rerun"),
          "M22d v13.7: the restart lists the head's CI runs before any re-run and reads the run's branch through env")
    check(rj is not None and "(.number | tostring) == env.PR" in rj.group(1)
          and ".head_branch == env.PR_HEAD_REF" in rj.group(1)
          and ".head_repository.full_name? == env.PR_HEAD_REPO" in rj.group(1),
          "M22e v13.8: the restart counts only the PR's own CI runs (named, else its head branch and repository), read through env")
    # M23 v13.7: event-only, one job, and nothing in it merges.
    on = re.search(r"\non:\n((?:  [^\n]*\n|\s*\n)*)", am)
    triggers = re.findall(r"^  ([a-z_]+):", on.group(1), re.M) if on else None
    check(triggers == ["pull_request_target", "workflow_run"],
          f"M23 automerge's triggers are pull_request_target and workflow_run only: {triggers}")
    check(not re.search(r"^\s*(schedule|cron)\s*:", am, re.M) and "'*/" not in am,
          "M23a automerge has no schedule trigger and no cron")
    jobs_block = am[am.index("\njobs:\n"):] if "\njobs:\n" in am else ""
    job_ids = re.findall(r"^  ([a-z][a-z0-9_-]*):\s*$", jobs_block, re.M)
    check(job_ids == ["restart-held"], f"M23b automerge has one job, restart-held: {job_ids}")
    merges = [m for m in (r"/merge\b", r"\bgh pr merge\b", r"enablePullRequestAutoMerge", r"\bgit (?:push|merge)\b",
                          r"/update\?style=", r"secrets\.", r"contents: write", r"pull-requests: write")
              if re.search(m, am)]
    check(not merges, f"M23c no job in automerge merges, pushes, arms auto-merge, writes contents or PRs, or reads a secret: {merges}")
    hl = re.findall(r"\n          HOLD_LABELS: '([^']*)'", text)
    check(hl == ["needs-owner"], f"M22b v1.69: the hold step's HOLD_LABELS is needs-owner only: {hl}")

    print(f"{'ALL PASS' if not failures else f'{len(failures)} FAILED'}")
    sys.exit(1 if failures else 0)


main()
