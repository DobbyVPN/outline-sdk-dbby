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
        with patch.dict(os.environ, VALIDATION_RESULT="failure"), patch.object(U, "api") as api:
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


class StableDeltaTests(unittest.TestCase):
    def test_x_release_cannot_import_unreleased_root_or_replace_our_workflow(self):
        with tempfile.TemporaryDirectory() as directory:
            cwd = os.getcwd()
            os.chdir(directory)
            try:
                subprocess.run(["git", "init", "-q"], check=True)
                U.git("config", "user.name", "Test")
                U.git("config", "user.email", "test@example.invalid")
                Path("x").mkdir()
                Path(".github").mkdir()
                Path("root.txt").write_text("stable root\n")
                Path("x/code.txt").write_text("stable x\n")
                Path(".github/policy.txt").write_text("our policy\n")
                U.git("add", ".")
                U.git("commit", "-qm", "stable")
                base = U.git("rev-parse", "HEAD")
                Path("root.txt").write_text("unreleased root\n")
                Path("x/code.txt").write_text("new stable x\n")
                Path(".github/policy.txt").write_text("upstream workflow\n")
                U.git("add", ".")
                U.git("commit", "-qm", "x release")
                new = U.git("rev-parse", "HEAD")
                U.git("reset", "--hard", base)
                Path("gost.txt").write_text("retained patch\n")
                U.git("add", ".")
                U.git("commit", "-qm", "our patch")
                U.apply_module_update("x", base, new)
                self.assertEqual(Path("x/code.txt").read_text(), "new stable x\n")
                self.assertEqual(Path("root.txt").read_text(), "stable root\n")
                self.assertEqual(Path(".github/policy.txt").read_text(), "our policy\n")
                self.assertEqual(Path("gost.txt").read_text(), "retained patch\n")
            finally:
                os.chdir(cwd)


if __name__ == "__main__":
    unittest.main()
