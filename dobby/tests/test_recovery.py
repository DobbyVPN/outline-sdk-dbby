"""Release recovery with real Git history and an in-memory GitHub API."""
import json
import os
from pathlib import Path
from unittest.mock import patch

from test_upstream import LockfileTests, U


class RecoveryTests(LockfileTests):
    def setUp(self):
        super().setUp()
        self.tag = "x/v0.3.0-dbby.4"
        self.lock["modules"]["x"]["release_tag"] = self.tag
        Path("dobby").mkdir()
        self.path = Path("dobby/upstream.json")
        self.enterContext(patch.object(U, "LOCK", self.path))
        self.path.write_text(json.dumps(self.lock))
        U.git("init", "-q", "-b", "main")
        U.git("config", "user.name", "Test")
        U.git("config", "user.email", "test@example.invalid")
        U.git("config", "commit.gpgsign", "false")
        U.git("remote", "add", "origin", ".")
        U.git("add", "dobby", "upstream.json")
        self.target = self.commit("declare x release")
        U.git("tag", "-a", self.tag, "-m", "SDK/x")
        self.obj = U.git("rev-parse", "refs/tags/" + self.tag)
        self.base = self.commit("later maintenance")
        self.main = self.base
        self.release = None
        self.posts = []
        self.enterContext(patch.dict(os.environ, {
            "GITHUB_REPOSITORY": self.lock["repository"], "GITHUB_REF": "refs/heads/main",
            "GITHUB_EVENT_NAME": "schedule", "GITHUB_SERVER_URL": "https://github.com",
            "GITHUB_RUN_ID": "1", "VALIDATION_RESULT": "success"}))
        self.enterContext(patch.object(U, "api", side_effect=self.api))
        self.outputs = self.enterContext(patch.object(U, "outputs"))

    def commit(self, message):
        U.git("commit", "-qam", message, "--allow-empty")
        return U.git("rev-parse", "HEAD")

    def api(self, method, path, body=None, **kwargs):
        if method == "PUT" and path == U.WORKFLOW + "/enable":
            return
        if method == "GET":
            if path == "/git/ref/heads/main":
                return {"object": {"sha": self.main}}
            if path == "/git/ref/tags/" + self.tag:
                return {"object": {"sha": self.obj}} if self.obj else None
            if path == "/releases/tags/" + self.tag:
                return self.release
            if path.endswith("/v0.1.0-dbby.1"):
                return {"id": 1}
        if method == "POST":
            self.posts.append((path, body))
            if path.startswith("/statuses/"):
                return
            if path == "/releases":
                self.release = body
                return body
        self.fail(f"Unexpected API operation {method} {path}")

    def prepare(self):
        U.prepare()
        self.outputs.assert_called_once_with(mode="recover", module="x", base=self.base,
                                             revision=self.target, tag_object=self.obj)
        os.environ.update(UPDATE_MODE="recover", UPDATE_MODULE="x", BASE_SHA=self.base,
                          CANDIDATE_SHA=self.target, TAG_OBJECT=self.obj)

    def test_annotated_tag_after_main_advanced(self):
        self.assertNotEqual(self.obj, self.target)
        self.prepare()
        U.finish()
        U.finish()
        self.assertEqual(self.posts[0][0], "/statuses/" + self.target)
        self.assertEqual([p for p, _ in self.posts].count("/releases"), 1)
        self.assertEqual(self.release["tag_name"], self.tag)
        self.assertIn(self.target, self.release["body"])
        self.assertEqual(U.git("rev-parse", "HEAD"), self.base)
        self.assertEqual(U.git("rev-parse", "refs/tags/" + self.tag), self.obj)

    def test_lightweight_tag(self):
        U.git("tag", "-d", self.tag)
        U.git("tag", self.tag, self.target)
        self.obj = self.target
        self.prepare()
        U.finish()
        self.assertIsNotNone(self.release)

    def test_changed_declaration_rejected(self):
        self.lock["modules"]["x"]["upstream_commit"] = "9" * 40
        self.path.write_text(json.dumps(self.lock))
        self.commit("different upstream")
        with self.assertRaises(RuntimeError):
            U.prepare()
        self.outputs.assert_not_called()

    def test_unmerged_tag_rejected(self):
        U.git("switch", "-q", "--detach", self.target)
        U.git("commit", "-qam", "unmerged", "--allow-empty")
        self.obj = U.git("rev-parse", "HEAD")
        U.git("tag", "-d", self.tag)
        U.git("tag", self.tag)
        U.git("switch", "-q", "main")
        with self.assertRaises(U.subprocess.CalledProcessError):
            U.prepare()
        self.outputs.assert_not_called()

    def test_recovery_rechecks_target_and_never_recreates_a_missing_tag(self):
        self.prepare()
        for obj in (None, self.base, self.target):
            with self.subTest(obj=obj), self.assertRaises(RuntimeError):
                self.obj = obj
                U.finish()
        self.assertIsNone(self.release)

    def test_wrong_validation_commit(self):
        self.prepare()
        os.environ["CANDIDATE_SHA"] = self.base
        with self.assertRaises(RuntimeError):
            U.finish()
        self.assertIsNone(self.release)

    def test_main_moved(self):
        self.prepare()
        self.main = "f" * 40
        with self.assertRaisesRegex(RuntimeError, "Main advanced"):
            U.finish()
        self.assertIsNone(self.release)

    def test_main_advanced_between_api_check_and_fetch(self):
        self.prepare()
        self.commit("main advanced while publishing")
        with self.assertRaisesRegex(RuntimeError, "Main advanced"):
            U.finish()
        self.assertIsNone(self.release)

    def test_failed_validation_cannot_recover(self):
        self.prepare()
        os.environ["VALIDATION_RESULT"] = "failure"
        with self.assertRaisesRegex(RuntimeError, "validation failed"):
            U.finish()
        self.assertIsNone(self.release)
