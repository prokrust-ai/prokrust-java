"""Exercise the append-only repository and release recovery against local fixtures."""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import distribute as dist


class DistributionTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.remote = self.root / "remote.git"
        dist.run("git", "init", "--bare", "-q", "-b", "maven", self.remote)
        self.files = self.root / "files"
        self.files.mkdir()

    def prepare(self, version):
        with tempfile.TemporaryDirectory() as work:
            dist.run("git", "init", "-q", "-b", "maven", work)
            dist.run("git", "-C", work, "remote", "add", "origin", self.remote)
            path = Path("ai/prokrust/prokrust-sdk") / version
            commit = dist.prepare_branch(work, self.files, path, version)
            if commit:
                dist.run(
                    "git", "-C", work, "push", "origin", commit + ":refs/heads/maven"
                )
            return commit

    def test_first_release_retry_conflict_and_append(self):
        jar = self.files / "artifact.jar"
        sig = self.files / "artifact.jar.asc"
        jar.write_bytes(b"first")
        sig.write_bytes(b"signature")
        self.assertTrue(self.prepare("0.1.0-rc.1"))
        sig.write_bytes(b"new signature")
        self.assertIsNone(self.prepare("0.1.0-rc.1"))
        self.assertEqual(sig.read_bytes(), b"signature")
        jar.write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "overwrite"):
            self.prepare("0.1.0-rc.1")
        self.assertTrue(self.prepare("0.1.0-rc.2"))
        self.assertEqual(
            dist.run("git", "-C", self.remote, "rev-list", "--count", "maven"), b"2\n"
        )

    def test_asset_conflict_and_immutable_release(self):
        tag = "v0.1.0-rc.1"
        jar = self.files / "artifact.jar"
        jar.write_bytes(b"jar")
        release = {
            "tag_name": tag,
            "draft": False,
            "prerelease": True,
            "immutable": False,
            "assets": [],
        }
        with patch.object(dist, "run", side_effect=lambda *args: json.dumps(release)):
            self.assertEqual(dist.pending_assets(tag, [jar]), [jar])
            release["immutable"] = True
            with self.assertRaisesRegex(ValueError, "immutable"):
                dist.pending_assets(tag, [jar])
            release["assets"].append(
                {
                    "name": jar.name,
                    "state": "uploaded",
                    "digest": "sha256:" + hashlib.sha256(b"jar").hexdigest(),
                }
            )
            self.assertEqual(dist.pending_assets(tag, [jar]), [])
            jar.write_bytes(b"modified")
            with self.assertRaisesRegex(ValueError, "Conflicting"):
                dist.pending_assets(tag, [jar])
