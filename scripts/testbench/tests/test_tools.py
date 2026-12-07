import os
import tempfile
import unittest
from unittest import mock

import yaml

from vykar_testbench import backends, config, tools


def _defaults() -> config.Defaults:
    with mock.patch.dict("os.environ", {}, clear=True):
        return config.load_defaults()


S3 = backends.S3Location("127.0.0.1:9000", False, "vykar-bench", "bench/run1/r1.x", "us-east-1", "AK", "SK")
S3_TARGET = backends.Target("s3", S3.vykar_url, s3=S3)
LOCAL_TARGET = backends.Target("local", "/mnt/repos/bench/run1/repos/r1.x.repo", path="/mnt/repos/bench/run1/repos/r1.x.repo")


def ctx(target: backends.Target, **kw) -> tools.RepoContext:
    return tools.RepoContext(target, "/state/r1.x", "pw", **kw)


class ResticTests(unittest.TestCase):
    def test_local(self) -> None:
        t, c = tools.ResticTool(), ctx(LOCAL_TARGET)
        self.assertEqual(t.env(c), {"RESTIC_PASSWORD": "pw", "RESTIC_REPOSITORY": LOCAL_TARGET.path})
        self.assertEqual(t.init(c)[0].argv, ["restic", "--cache-dir", "/state/r1.x/cache", "init"])
        self.assertEqual(t.restore(c, "/dest").argv[-4:], ["restore", "latest", "--target", "/dest"])

    def test_s3(self) -> None:
        t, c = tools.ResticTool(), ctx(S3_TARGET)
        env = t.env(c)
        self.assertEqual(env["RESTIC_REPOSITORY"], "s3:http://127.0.0.1:9000/vykar-bench/bench/run1/r1.x")
        self.assertEqual((env["AWS_ACCESS_KEY_ID"], env["AWS_SECRET_ACCESS_KEY"]), ("AK", "SK"))
        argv = t.backup(c, "/data", "full").argv
        self.assertEqual(argv, ["restic", "--cache-dir", "/state/r1.x/cache", "-o", "s3.region=us-east-1",
                                "-o", "s3.bucket-lookup=path", "backup", "/data"])


class RusticTests(unittest.TestCase):
    def test_s3_uses_opendal_options_from_env(self) -> None:
        t, c = tools.RusticTool(), ctx(S3_TARGET)
        env = t.env(c)
        self.assertEqual(env["RUSTIC_REPOSITORY"], "opendal:s3")
        self.assertEqual(env["RUSTIC_REPO_OPT_ENDPOINT"], "http://127.0.0.1:9000")
        self.assertEqual(env["RUSTIC_REPO_OPT_BUCKET"], "vykar-bench")
        self.assertEqual(env["RUSTIC_REPO_OPT_ROOT"], "/bench/run1/r1.x")
        self.assertEqual(env["AWS_ACCESS_KEY_ID"], "AK")
        self.assertNotIn("RUSTIC_REPO_OPT_ACCESS_KEY_ID", env)  # rustic maps it to an option opendal ignores
        cmd = t.restore(c, "/dest")
        self.assertEqual(cmd.argv, ["rustic", "--cache-dir", "/state/r1.x/cache", "restore", "latest", "/dest"])
        self.assertEqual(cmd.cwd, "/state/r1.x")  # never picks up a stray ./rustic.toml
        self.assertNotIn("SK", " ".join(cmd.argv))

    def test_local(self) -> None:
        self.assertEqual(tools.RusticTool().env(ctx(LOCAL_TARGET))["RUSTIC_REPOSITORY"], LOCAL_TARGET.path)


class KopiaTests(unittest.TestCase):
    def test_s3_create(self) -> None:
        t, c = tools.KopiaTool(), ctx(S3_TARGET)
        create, policy = t.init(c)
        self.assertEqual(create.argv[:3], ["kopia", "--config-file", "/state/r1.x/kopia.repository.config"])
        self.assertEqual(create.argv[3:6], ["repository", "create", "s3"])
        for flag in ("--bucket=vykar-bench", "--endpoint=127.0.0.1:9000", "--prefix=bench/run1/r1.x/",
                     "--region=us-east-1", "--disable-tls", "--cache-directory=/state/r1.x/cache"):
            self.assertIn(flag, create.argv)
        self.assertEqual(policy.argv[3:], ["policy", "set", "--global", "--compression=zstd"])
        self.assertEqual(t.env(c)["AWS_SECRET_ACCESS_KEY"], "SK")
        self.assertNotIn("SK", " ".join(create.argv))

    def test_local_create_and_restore_of_last_source(self) -> None:
        t, c = tools.KopiaTool(), ctx(LOCAL_TARGET, last_source="/data")
        self.assertIn(f"--path={LOCAL_TARGET.path}", t.init(c)[0].argv)
        self.assertEqual(t.restore(c, "/dest").argv[3:], ["snapshot", "restore", "/data", "/dest", "--snapshot-time", "latest"])
        with self.assertRaises(RuntimeError):
            t.restore(ctx(LOCAL_TARGET), "/dest")


class BorgTests(unittest.TestCase):
    def test_local_only(self) -> None:
        t = tools.BorgTool()
        self.assertTrue(t.supports("local"))
        self.assertFalse(t.supports("s3"))
        with self.assertRaises(ValueError):
            t.check_target(ctx(S3_TARGET))

    def test_restore_extracts_last_archive_in_dest(self) -> None:
        t, c = tools.BorgTool(), ctx(LOCAL_TARGET, last_name="full")
        cmd = t.restore(c, "/dest")
        self.assertEqual((cmd.argv, cmd.cwd), (["borg", "extract", "::full"], "/dest"))
        self.assertEqual(t.backup(c, "/data", "seed").argv, ["borg", "create", "--compression", "zstd,3", "::seed", "/data"])
        self.assertEqual(t.env(c)["BORG_BASE_DIR"], "/state/r1.x")
        self.assertEqual(t.cache_dirs(c), ["/state/r1.x/.cache/borg"])


class VykarTests(unittest.TestCase):
    def test_commands(self) -> None:
        t = tools.VykarTool("/bin/vykar-a", defaults=_defaults(), repo_label="mem-ab", snapshot_label="corpus",
                            env={"K": "V"})
        c = ctx(LOCAL_TARGET)
        self.assertEqual(t.backup(c, "/data", "x").argv,
                         ["/bin/vykar-a", "--config", "/state/r1.x/vykar.yaml", "backup", "-R", "mem-ab", "-l", "corpus", "/data"])
        self.assertEqual(t.restore(c, "/d").argv[-4:], ["-R", "mem-ab", "latest", "/d"])
        self.assertEqual(t.env(c), {"VYKAR_PASSPHRASE": "pw", "K": "V"})
        self.assertEqual(t.delete(c).argv[-2:], ["mem-ab", "--yes-delete-this-repo"])

    def test_config_is_written_per_target_with_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            t = tools.VykarTool(defaults=_defaults(), threads=2, connections=8)
            c = tools.RepoContext(S3_TARGET, os.path.join(tmp, "state"), "pw")
            t.prepare(c)
            data = yaml.safe_load(open(t.config_path(c)))
        repo = data["repositories"][0]
        self.assertEqual(repo["url"], S3.vykar_url)
        self.assertTrue(repo["allow_insecure_http"])
        self.assertEqual(repo["access_key_id"], "minioadmin")
        self.assertEqual(data["compression"], {"algorithm": "zstd"})  # minimal: vykar's own defaults
        self.assertEqual(data["limits"], {"threads": 2, "connections": 8})
        self.assertEqual(data["cache_dir"], os.path.join(tmp, "state", "cache"))
        self.assertNotIn("xattrs", data)

    def test_snapshot_id_captured_after_backup(self) -> None:
        t, c = tools.VykarTool(defaults=_defaults()), ctx(LOCAL_TARGET)
        t.after_backup(c, "/data", "seed", "progress\nSnapshot created: abc123\n")
        self.assertEqual(c.snapshots, {"seed": "abc123"})
        self.assertEqual(c.last_source, "/data")


class DisplayTests(unittest.TestCase):
    def test_secrets_are_redacted(self) -> None:
        cmd = tools.Command(["restic", "backup", "/d"], env={"X": "1"})
        shown = cmd.display({"RESTIC_PASSWORD": "pw", "AWS_SECRET_ACCESS_KEY": "SK", "AWS_ACCESS_KEY_ID": "AK"})
        self.assertNotIn("pw", shown.replace("PASSWORD", ""))
        self.assertNotIn("SK", shown.replace("SECRET", "").replace("ACCESS_KEY", ""))
        self.assertIn("X=1", shown)
        self.assertTrue(shown.endswith("restic backup /d"))


class RegistryTests(unittest.TestCase):
    def test_backend_support(self) -> None:
        support = {n: sorted(tools.make_tool(n, _defaults()).backends) for n in tools.TOOL_NAMES}
        self.assertEqual(support["borg"], ["local"])
        self.assertEqual(support["vykar"], ["local", "rest", "s3", "sftp"])
        for n in ("restic", "rustic", "kopia"):
            self.assertEqual(support[n], ["local", "s3"])


if __name__ == "__main__":
    unittest.main()
