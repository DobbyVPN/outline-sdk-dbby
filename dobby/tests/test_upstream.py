import importlib.util
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("upstream", Path(__file__).parents[1] / "upstream.py")
U = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(U)
ROOT = Path(__file__).resolve().parents[2]


class ReleaseSelectionTests(unittest.TestCase):
    def setUp(self):
        self.lock = json.loads((ROOT / "dobby/upstream.json").read_text())
        self.lock["modules"]["x"]["core_release"] = self.lock["modules"]["core"]["release_tag"]

    def test_stable_modules_exclude_prereleases_and_other_module(self):
        tags = ["v0.1.0", "v0.2.0-rc1", "x/v0.3.0", "v0.1.0-dbby.1", "x/v0.4.0-alpha"]
        self.assertEqual(U.latest_tag(tags, "core"), "v0.1.0")
        self.assertEqual(U.latest_tag(tags, "x"), "x/v0.3.0")

    def test_semver_sort_is_numeric(self):
        self.assertEqual(U.latest_tag(["v0.9.0", "v0.10.0"], "core"), "v0.10.0")

    def test_numeric_draft_and_prerelease_tags_are_not_updates(self):
        releases = [
            {"tag_name": "v0.1.0", "draft": False, "prerelease": False, "published_at": "date"},
            {"tag_name": "v0.2.0", "draft": True, "prerelease": False, "published_at": None},
            {"tag_name": "x/v0.4.0", "draft": False, "prerelease": True, "published_at": "date"},
        ]
        with patch.object(U, "api", return_value=releases):
            self.assertEqual(U.published_upstream_tags(), ["v0.1.0"])

    def test_root_release_precedes_x_update(self):
        self.assertEqual(U.select_update(self.lock, ["v0.2.0", "x/v0.4.0"]), ("core", "v0.2.0"))

    def test_x_pin_tracks_published_root_even_without_upstream_x_release(self):
        self.lock["modules"]["x"]["core_release"] = None
        self.assertEqual(U.select_update(self.lock, ["v0.1.0", "x/v0.3.0"]), ("x", "x/v0.3.0"))

    def test_no_downgrade(self):
        self.assertIsNone(U.select_update(self.lock, ["v0.0.23", "x/v0.2.2"]))

    def test_current_releases_are_a_noop(self):
        self.assertIsNone(U.select_update(self.lock, ["v0.1.0", "x/v0.3.0"]))


class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(os.environ, {
            "GITHUB_REPOSITORY": "DobbyVPN/outline-sdk-dbby", "GITHUB_REF": "refs/heads/main",
            "GITHUB_EVENT_NAME": "workflow_dispatch", "CANDIDATE_SHA": "a" * 40,
            "BASE_SHA": "b" * 40, "VALIDATION_RESULT": "success", "UPDATE_MODE": "update",
            "UPDATE_MODULE": "core", "GITHUB_SERVER_URL": "https://github.com", "GITHUB_RUN_ID": "1"})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.cwd = os.getcwd()
        os.chdir(ROOT)
        self.addCleanup(os.chdir, self.cwd)

    def test_failure_does_not_move_main_or_create_release(self):
        for result in ("failure", "cancelled", "skipped", ""):
            with self.subTest(result=result), patch.dict(os.environ, VALIDATION_RESULT=result), patch.object(U, "api") as api:
                with self.assertRaisesRegex(RuntimeError, "validation failed"):
                    U.finish()
                self.assertEqual(api.call_count, 1)
                self.assertEqual(api.call_args.args[2]["state"], "failure")

    def test_advancing_main_blocks_untested_merge(self):
        with patch.object(U, "api", side_effect=[{}, {"object": {"sha": "c" * 40}}]) as api:
            with self.assertRaisesRegex(RuntimeError, "Main advanced"):
                U.finish()
            self.assertFalse(any(c.args[0] == "PATCH" for c in api.call_args_list))

    def test_old_repair_branch_cannot_publish(self):
        with patch.dict(os.environ, GITHUB_REF="refs/heads/repair"), patch.object(U, "api") as api:
            with self.assertRaisesRegex(RuntimeError, "canonical main"):
                U.finish()
            api.assert_not_called()

    def test_candidate_with_wrong_parent_never_moves_main(self):
        def git(*args):
            return "c" * 40 if args[0] == "rev-parse" else ""

        with patch.object(U, "api", side_effect=[{}, {"object": {"sha": "b" * 40}}]) as api, patch.object(U, "git", side_effect=git):
            with self.assertRaisesRegex(RuntimeError, "not based on validated main"):
                U.finish()
            self.assertFalse(any(c.args[0] == "PATCH" for c in api.call_args_list))

    def test_repeated_publication_preserves_tag_and_release(self):
        lock = json.loads(U.LOCK.read_text())
        tag = lock["modules"]["x"]["release_tag"]
        state = {"tag": None, "release": None}
        writes = []

        def api(method, path, body=None, **kwargs):
            if method == "GET":
                if path == "/git/ref/heads/main":
                    return {"object": {"sha": "a" * 40}}
                if path == "/git/ref/tags/" + tag:
                    return state["tag"]
                if path == "/releases/tags/" + tag:
                    return state["release"]
            if method == "POST":
                writes.append((path, body))
                if path == "/git/refs":
                    self.assertIsNone(state["tag"])
                    state["tag"] = {"object": {"sha": body["sha"]}}
                elif path == "/releases":
                    self.assertIsNone(state["release"])
                    state["release"] = body
                elif not path.startswith("/statuses/"):
                    self.fail(f"Unexpected write: {method} {path}")
                return {}
            self.fail(f"Unexpected API request: {method} {path}")

        def git(*args):
            return json.dumps(lock) if args[0] == "show" else ""

        with patch.dict(os.environ, UPDATE_MODE="release", UPDATE_MODULE="x", BASE_SHA="a" * 40), patch.object(U, "git", side_effect=git), patch.object(U, "api", side_effect=api):
            U.finish()
            U.finish()
        self.assertEqual(sum(path == "/git/refs" for path, _ in writes), 1)
        self.assertEqual(sum(path == "/releases" for path, _ in writes), 1)
        self.assertEqual(state["tag"]["object"]["sha"], "a" * 40)

    def test_existing_tag_cannot_be_retargeted(self):
        lock = json.loads(U.LOCK.read_text())

        def api(method, path, body=None, **kwargs):
            if path.startswith("/statuses/"):
                return {}
            if path == "/git/ref/heads/main":
                return {"object": {"sha": "a" * 40}}
            if path.startswith("/git/ref/tags/"):
                return {"object": {"sha": "c" * 40}}
            self.fail(f"Unexpected API request: {method} {path}")

        def git(*args):
            return json.dumps(lock) if args[0] == "show" else ""

        with patch.dict(os.environ, UPDATE_MODE="release", UPDATE_MODULE="x", BASE_SHA="a" * 40), patch.object(U, "git", side_effect=git), patch.object(U, "api", side_effect=api):
            with self.assertRaisesRegex(RuntimeError, "never overwrite"):
                U.finish()


class PreparationTests(unittest.TestCase):
    def test_no_update_does_not_change_main_or_publish(self):
        lock = json.loads((ROOT / "dobby/upstream.json").read_text())

        def git(*args):
            if args == ("rev-parse", "HEAD"):
                return "a" * 40
            if args[0] == "status":
                return ""
            if args == ("remote",):
                return "origin\nupstream"
            if args == ("remote", "get-url", "upstream"):
                return lock["upstream"]
            if args[0] == "fetch":
                return ""
            if args[0] == "rev-parse":
                for data in lock["modules"].values():
                    if args[1] == "refs/upstream/tags/" + data["upstream_tag"] + "^{commit}":
                        return data["upstream_commit"]
            self.fail(f"Unexpected Git operation: {args}")

        with tempfile.TemporaryDirectory() as directory:
            lock_path = Path(directory) / "upstream.json"
            lock_path.write_text(json.dumps(lock))
            env = {"GITHUB_REPOSITORY": lock["repository"], "GITHUB_REF": "refs/heads/main", "GITHUB_EVENT_NAME": "schedule"}
            with patch.dict(os.environ, env), patch.object(U, "LOCK", lock_path), patch.object(U, "git", side_effect=git), patch.object(U, "tag_exists", return_value=True), patch.object(U, "api", return_value={"id": 1}) as api, patch.object(U, "published_upstream_tags", return_value=["v0.1.0", "x/v0.3.0"]), patch.object(U, "outputs") as outputs:
                U.prepare()
                outputs.assert_called_once_with(mode="none", module="", base="a" * 40, revision="a" * 40)
                self.assertEqual(api.call_args_list[0].args, ("PUT", U.WORKFLOW + "/enable"))
                self.assertTrue(all(call.args[0] == "GET" for call in api.call_args_list[1:]))
                self.assertEqual(json.loads(lock_path.read_text()), lock)


class StableDeltaTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        cwd = os.getcwd()
        self.addCleanup(os.chdir, cwd)
        os.chdir(temporary.name)
        subprocess.run(["git", "init", "-q"], check=True)
        U.git("config", "user.name", "Test")
        U.git("config", "user.email", "test@example.invalid")
        self.base = self.commit({
            "root.txt": "stable root\n",
            "x/code.txt": "stable x\n",
            ".github/policy.txt": "our policy\n",
            "dobby/policy.txt": "our updater\n",
        })

    def commit(self, files):
        for name, contents in files.items():
            target = Path(name)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(contents)
        U.git("add", ".")
        U.git("commit", "-qm", "fixture")
        return U.git("rev-parse", "HEAD")

    def test_x_release_cannot_import_unreleased_root_or_replace_our_workflow(self):
        new = self.commit({"root.txt": "unreleased root\n", "x/code.txt": "new stable x\n", ".github/policy.txt": "upstream workflow\n"})
        U.git("reset", "--hard", self.base)
        self.commit({"gost.txt": "retained patch\n"})
        U.apply_module_update("x", self.base, new)
        self.assertEqual(Path("x/code.txt").read_text(), "new stable x\n")
        self.assertEqual(Path("root.txt").read_text(), "stable root\n")
        self.assertEqual(Path(".github/policy.txt").read_text(), "our policy\n")
        self.assertEqual(Path("gost.txt").read_text(), "retained patch\n")

    def test_core_release_preserves_x_workflows_and_updater(self):
        new = self.commit({"root.txt": "new stable root\n", "x/code.txt": "unreleased x\n", ".github/policy.txt": "upstream workflow\n", "dobby/policy.txt": "upstream path collision\n"})
        U.git("reset", "--hard", self.base)
        self.commit({"gost.txt": "retained patch\n"})
        U.apply_module_update("core", self.base, new)
        self.assertEqual(Path("root.txt").read_text(), "new stable root\n")
        self.assertEqual(Path("x/code.txt").read_text(), "stable x\n")
        self.assertEqual(Path(".github/policy.txt").read_text(), "our policy\n")
        self.assertEqual(Path("dobby/policy.txt").read_text(), "our updater\n")
        self.assertEqual(Path("gost.txt").read_text(), "retained patch\n")

    def test_compatible_three_way_update_retains_same_file_patch(self):
        lines = [f"line {number}\n" for number in range(12)]
        base = self.commit({"root.txt": "".join(lines)})
        upstream = lines.copy()
        upstream[-1] = "upstream fix\n"
        new = self.commit({"root.txt": "".join(upstream)})
        U.git("reset", "--hard", base)
        ours = lines.copy()
        ours[0] = "GOST adapter\n"
        self.commit({"root.txt": "".join(ours)})
        U.apply_module_update("core", base, new)
        upstream[0] = ours[0]
        self.assertEqual(Path("root.txt").read_text(), "".join(upstream))

    def test_three_way_conflict_fails_without_moving_accepted_commit(self):
        new = self.commit({"root.txt": "upstream cipher change\n"})
        U.git("reset", "--hard", self.base)
        accepted = self.commit({"root.txt": "GOST cipher change\n"})
        with self.assertRaises(subprocess.CalledProcessError):
            U.apply_module_update("core", self.base, new)
        self.assertEqual(U.git("rev-parse", "HEAD"), accepted)
        self.assertTrue(U.git("ls-files", "--unmerged"))


if __name__ == "__main__":
    unittest.main()
