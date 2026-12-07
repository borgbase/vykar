import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

from vykar_testbench import config


class ConfigTests(unittest.TestCase):
    def test_resolve_local_repo_root_defaults_to_mnt_repos(self) -> None:
        with mock.patch.dict("os.environ", {}, clear=True):
            self.assertEqual(config.resolve_local_repo_root(), Path("/mnt/repos"))

    def test_resolve_local_repo_root_sanitizes_out_of_tree_override(self) -> None:
        with mock.patch.dict("os.environ", {"REPO_ROOT": "/tmp/bench-root"}, clear=True):
            self.assertEqual(config.resolve_local_repo_root(), Path("/mnt/repos/bench-root"))

    def test_resolve_local_repo_root_preserves_in_tree_override(self) -> None:
        with mock.patch.dict("os.environ", {"REPO_ROOT": "/mnt/repos/custom/root"}, clear=True):
            self.assertEqual(config.resolve_local_repo_root(), Path("/mnt/repos/custom/root"))

    def test_corpus_root(self) -> None:
        with mock.patch.dict("os.environ", {"HOME": "/home/u"}, clear=True):
            self.assertEqual(config.load_defaults().corpus_root, "/home/u/corpora")
        with mock.patch.dict("os.environ", {"CORPUS_ROOT": "/data/c"}, clear=True):
            self.assertEqual(config.load_defaults().corpus_root, "/data/c")

    def test_service_data_defaults_are_outside_testbench_namespaces(self) -> None:
        with mock.patch.dict("os.environ", {}, clear=True):
            d = config.load_defaults()
        for path in d.service_data_dirs():
            for namespace in ("bench", "bench-vykar", "scenario", "stress", "net-ab", "mem-ab"):
                self.assertFalse(path.startswith(f"/mnt/repos/{namespace}/"), path)


class WriteVykarConfigTests(unittest.TestCase):
    def write(self, **kw) -> dict:
        with mock.patch.dict("os.environ", {}, clear=True):
            defaults = config.load_defaults()
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "sub", "vykar.yaml")
            config.write_vykar_config(path, defaults=defaults, **kw)
            self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)
            with open(path) as f:
                return yaml.safe_load(f)

    def test_testbench_config(self) -> None:
        data = self.write(backend="local", repo_url="/mnt/repos/x", repo_label="scenario-a", source="/corpus")
        self.assertEqual(data["repositories"], [{"label": "scenario-a", "url": "/mnt/repos/x"}])
        self.assertEqual(data["compression"], {"algorithm": "zstd", "zstd_level": 3})
        self.assertEqual(data["sources"], [{"path": "/corpus", "label": "corpus"}])
        self.assertFalse(data["xattrs"]["enabled"])
        self.assertNotIn("limits", data)

    def test_backend_credentials(self) -> None:
        rest = self.write(backend="rest", repo_url="http://127.0.0.1:8585", repo_label="r")["repositories"][0]
        self.assertTrue(rest["allow_insecure_http"])
        self.assertEqual(rest["access_token"], "vger-e2e-local-token")
        s3 = self.write(backend="s3", repo_url="s3+http://127.0.0.1:9000/b/p", repo_label="r")["repositories"][0]
        self.assertEqual((s3["region"], s3["access_key_id"], s3["secret_access_key"]),
                         ("us-east-1", "minioadmin", "minioadmin"))

    def test_minimal_config_with_overrides(self) -> None:
        data = self.write(backend="local", repo_url="/r", repo_label="bench", minimal=True, cache_dir="/c",
                          threads=4, connections=2)
        self.assertEqual(set(data), {"repositories", "compression", "cache_dir", "limits"})
        self.assertEqual(data["compression"], {"algorithm": "zstd"})
        self.assertEqual(data["limits"], {"threads": 4, "connections": 2})


if __name__ == "__main__":
    unittest.main()
