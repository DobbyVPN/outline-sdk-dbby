#!/usr/bin/env python3
"""Maintain independently released SDK modules using stable upstream tags."""
import base64
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

LOCK = Path("dobby/upstream.json")
CONTEXT = "SDK verification"
WORKFLOW = "/actions/workflows/upstream.yml"


def git(*args, data=None, env=None):
    return subprocess.check_output(["git", *args], input=data, text=True, env=env).strip()


def go(*args):
    subprocess.run(["go", "-C", "x", *args], check=True)


def api(method, path, body=None, missing=False, repository=None):
    request = urllib.request.Request(
        "https://api.github.com/repos/" + (repository or os.environ["GITHUB_REPOSITORY"]) + path,
        data=None if body is None else json.dumps(body).encode(), method=method,
        headers={"Authorization": "Bearer " + os.environ["GH_TOKEN"],
                 "Accept": "application/vnd.github+json", "Content-Type": "application/json",
                 "User-Agent": "outline-sdk-dbby-updater"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.load(response) if response.status != 204 else None
    except urllib.error.HTTPError as error:
        if missing and error.code == 404:
            return None
        raise RuntimeError(f"GitHub {method} {path}: HTTP {error.code}") from None


def stable_version(tag, module):
    prefix = "x/" if module == "x" else ""
    match = re.fullmatch(re.escape(prefix) + r"v(\d+)\.(\d+)\.(\d+)", tag)
    return tuple(map(int, match.groups())) if match else None


def latest_tag(tags, module):
    candidates = [(stable_version(tag, module), tag) for tag in tags]
    candidates = [item for item in candidates if item[0] is not None]
    if not candidates:
        raise RuntimeError(f"No stable upstream tags for {module}")
    return max(candidates)[1]


def published_upstream_tags():
    tags, page = [], 1
    while True:
        releases = api("GET", f"/releases?per_page=100&page={page}", repository="OutlineFoundation/outline-sdk")
        tags.extend(r["tag_name"] for r in releases if not r["draft"] and not r["prerelease"] and r.get("published_at"))
        if len(releases) < 100:
            return tags
        page += 1


def next_release(old, tag):
    previous, prefix = old.get("release_tag") or "", tag + "-dbby."
    return prefix + str(int(previous[len(prefix):]) + 1 if previous.startswith(prefix) else 1)


def select_update(lock, tags):
    for module in ("core", "x"):
        current = lock["modules"][module]
        tag = latest_tag(tags, module)
        if stable_version(tag, module) > stable_version(current["upstream_tag"], module):
            return module, tag
        if module == "x" and current.get("core_release") != lock["modules"]["core"]["release_tag"]:
            return module, current["upstream_tag"]
    return None


def outputs(**values):
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as target:
        for key, value in values.items():
            if "\n" in str(value) or "\r" in str(value):
                raise RuntimeError("Invalid multiline output")
            target.write(f"{key}={value}\n")
    print(json.dumps(values))


def guard(lock):
    if os.environ.get("GITHUB_REPOSITORY") != lock["repository"]:
        raise RuntimeError("Unexpected repository")
    if os.environ.get("GITHUB_REF") != "refs/heads/main":
        raise RuntimeError("Updater/publication requires canonical main")
    if os.environ.get("GITHUB_EVENT_NAME") not in ("schedule", "workflow_dispatch"):
        raise RuntimeError("Updater/publication requires schedule or workflow_dispatch")


def tag_path(tag):
    return urllib.parse.quote(tag, safe="/")


def tag_exists(tag):
    return api("GET", "/git/ref/tags/" + tag_path(tag), missing=True) is not None


def recovery_target(lock, module, base, expected_object=None):
    """Pin both the immutable ref object and the commit checked by validation."""
    data = lock["modules"][module]
    tag = data["release_tag"]
    ref = "refs/tags/" + tag
    # Both privileged jobs use full checkouts. Never trust a stale local tag.
    obj = git("rev-parse", "--verify", ref)
    if expected_object is not None and obj != expected_object:
        raise RuntimeError("Release tag changed during validation")
    commit = git("rev-parse", "--verify", ref + "^{commit}")
    git("merge-base", "--is-ancestor", commit, base)
    declared = json.loads(git("show", commit + ":dobby/upstream.json"))
    if declared["repository"] != lock["repository"] or declared["modules"][module] != data:
        raise RuntimeError("Tagged commit does not declare the accepted module release")
    remote = api("GET", "/git/ref/tags/" + tag_path(tag), missing=True)
    if remote is None or remote["object"]["sha"] != obj:
        raise RuntimeError("Release tag disappeared or changed; never overwrite it")
    return commit, obj


def apply_module_update(module, old, new):
    # Stable releases of one module may contain unreleased code in the other.
    paths = ["x"] if module == "x" else [
        ".", ":(top,exclude)x", ":(top,exclude).github", ":(top,exclude)dobby"]
    patch = subprocess.check_output(["git", "diff", "--binary", old, new, "--", *paths])
    if patch:
        subprocess.run(["git", "apply", "--3way", "--index"], input=patch, check=True)


def prepare():
    lock = json.loads(LOCK.read_text())
    guard(lock)
    # Public scheduled workflows otherwise expire after 60 inactive days.
    # Refresh the workflow through the API without dummy commits/releases.
    api("PUT", WORKFLOW + "/enable")
    base = git("rev-parse", "HEAD")
    if git("status", "--porcelain"):
        raise RuntimeError("Update checkout is dirty")
    for module in ("core", "x"):
        tag = lock["modules"][module].get("release_tag")
        if tag and not tag_exists(tag):
            outputs(mode="release", module=module, base=base, revision=base)
            return
        if tag and api("GET", "/releases/tags/" + tag_path(tag), missing=True) is None:
            commit, obj = recovery_target(lock, module, base)
            outputs(mode="recover", module=module, base=base, revision=commit, tag_object=obj)
            return
    if "upstream" not in git("remote").splitlines():
        git("remote", "add", "upstream", lock["upstream"])
    if git("remote", "get-url", "upstream") != lock["upstream"]:
        raise RuntimeError("Unexpected upstream remote")
    git("fetch", "--no-tags", "upstream", "+refs/tags/*:refs/upstream/tags/*")
    tags = published_upstream_tags()
    for module, current in lock["modules"].items():
        resolved = git("rev-parse", "refs/upstream/tags/" + current["upstream_tag"] + "^{commit}")
        if resolved != current["upstream_commit"]:
            raise RuntimeError(f"Previously accepted upstream tag moved: {module}")
    update = select_update(lock, tags)
    if update is None:
        outputs(mode="none", module="", base=base, revision=base)
        return
    module, tag = update
    current = lock["modules"][module]
    commit = git("rev-parse", "refs/upstream/tags/" + tag + "^{commit}")
    if tag != current["upstream_tag"]:
        apply_module_update(module, current["upstream_commit"], commit)
    current.update(upstream_tag=tag, upstream_commit=commit, release_tag=next_release(current, tag))
    if module == "x":
        core = lock["modules"]["core"]
        if not tag_exists(core["release_tag"]):
            raise RuntimeError("Release root before pinning it in x")
        go("mod", "edit",
            "-require=golang.getoutline.org/sdk@" + core["upstream_tag"],
            "-replace=golang.getoutline.org/sdk=github.com/" + lock["repository"] + "@" + core["release_tag"])
        go("mod", "tidy")
        current["core_release"] = core["release_tag"]
    LOCK.write_text(json.dumps(lock, indent=2) + "\n")
    git("config", "user.name", "github-actions[bot]")
    git("config", "user.email", "41898282+github-actions[bot]@users.noreply.github.com")
    git("add", "--all")
    date = str(int(git("show", "-s", "--format=%ct", base)) + 1) + " +0000"
    git("commit", "-m", f"chore(upstream): update {module} to {tag}", env={
        **os.environ, "GIT_AUTHOR_DATE": date, "GIT_COMMITTER_DATE": date})
    revision = git("rev-parse", "HEAD")
    branch = f"automation/{module}-{tag.replace('/', '-')}-{base[:12]}"
    auth = base64.b64encode(("x-access-token:" + os.environ["GH_TOKEN"]).encode()).decode()
    git("push", "origin", f"HEAD:refs/heads/{branch}", env={
        **os.environ, "GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "http.https://github.com/.extraheader",
        "GIT_CONFIG_VALUE_0": "AUTHORIZATION: basic " + auth})
    outputs(mode="update", module=module, base=base, revision=revision)


def finish():
    lock = json.loads(LOCK.read_text())
    guard(lock)
    sha, base = os.environ["CANDIDATE_SHA"], os.environ["BASE_SHA"]
    if not re.fullmatch(r"[0-9a-f]{40}", sha) or not re.fullmatch(r"[0-9a-f]{40}", base):
        raise RuntimeError("Invalid candidate/base commit")
    mode, module = os.environ["UPDATE_MODE"], os.environ["UPDATE_MODULE"]
    if mode not in ("update", "release", "recover") or module not in ("core", "x"):
        raise RuntimeError("Invalid publication mode/module")
    result = os.environ.get("VALIDATION_RESULT")
    if result in ("cancelled", "abandoned"):
        print(f"SDK validation {result} due to runner capacity/infrastructure; "
              "no commit status or publication changes; validation will retry on the next run.")
        return
    passed = result == "success"
    api("POST", "/statuses/" + sha, {
        "state": "success" if passed else "failure", "context": CONTEXT,
        "description": "SDK tests, patch contract, static and license checks",
        "target_url": os.environ["GITHUB_SERVER_URL"] + "/" + lock["repository"] + "/actions/runs/" + os.environ["GITHUB_RUN_ID"]})
    if not passed:
        raise RuntimeError("SDK validation failed; main and releases are held")
    if api("GET", "/git/ref/heads/main")["object"]["sha"] != base:
        raise RuntimeError("Main advanced during validation; refusing an untested update")
    if mode == "update":
        git("fetch", "origin", sha)
        if git("rev-parse", sha + "^") != base:
            raise RuntimeError("Candidate is not based on validated main")
        api("PATCH", "/git/refs/heads/main", {"sha": sha, "force": False})
    elif mode == "release" and sha != base:
        raise RuntimeError("Invalid publication mode")
    git("fetch", "origin", "main")
    if mode == "recover" and git("rev-parse", "FETCH_HEAD") != base:
        raise RuntimeError("Main advanced during release recovery")
    git("merge-base", "--is-ancestor", sha, "FETCH_HEAD")
    released_lock = json.loads(git("show", sha + ":dobby/upstream.json"))
    data = released_lock["modules"][module]
    tag = data["release_tag"]
    if mode != "recover":
        existing = api("GET", "/git/ref/tags/" + tag_path(tag), missing=True)
        if existing is None:
            api("POST", "/git/refs", {"ref": "refs/tags/" + tag, "sha": sha})
        elif existing["object"]["sha"] != sha:
            raise RuntimeError("Release tag points elsewhere; never overwrite it")
    release = api("GET", "/releases/tags/" + tag_path(tag), missing=True)
    if mode == "recover":
        target, _ = recovery_target(lock, module, base, os.environ.get("TAG_OBJECT", ""))
        if target != sha:
            raise RuntimeError("Validation did not cover the tagged commit")
    if release is None:
        api("POST", "/releases", {
            "tag_name": tag, "target_commitish": sha, "name": tag, "draft": False, "prerelease": False,
            "make_latest": "false",
            "body": f"Tested {module} module.\n\nUpstream: {data['upstream_tag']} at {data['upstream_commit']}.\n\nDobby commit: {sha}.\n\nRetains GOST/transport patches. No application deployment."})
    print(f"Published {tag} from tested canonical main commit {sha}")
    if module == "core":
        # Token-created pushes do not trigger push workflows; explicitly run x.
        api("POST", WORKFLOW + "/dispatches", {"ref": "main"})


def verify_x():
    lock = json.loads(LOCK.read_text())
    current = lock["modules"]["x"]
    if current["release_tag"] is None:
        print("Initial x release is pending the first released root; no Dobby x release is declared.")
        return
    module = json.loads(subprocess.check_output([
        "go", "-C", "x", "list", "-m", "-json", "golang.getoutline.org/sdk"]))
    replacement = module.get("Replace", {})
    if (replacement.get("Path"), replacement.get("Version")) != (
            "github.com/" + lock["repository"], current["core_release"]):
        raise RuntimeError("x does not resolve its declared released Dobby root")
    go("test", "-race", "-count=1", "../dobby/contract/contract_test.go")


if __name__ == "__main__":
    try:
        {"prepare": prepare, "finish": finish, "verify-x": verify_x}[sys.argv[1]]()
    except (RuntimeError, subprocess.CalledProcessError) as error:
        print(str(error), file=sys.stderr)
        sys.exit(1)
