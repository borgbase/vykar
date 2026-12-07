import os
import tempfile
import unittest
from unittest import mock

from vykar_testbench import backends, config


def _defaults(**kw) -> config.Defaults:
    with mock.patch.dict("os.environ", {}, clear=True):
        d = config.load_defaults()
    return config.Defaults(**{**d.__dict__, **kw})


class LocalBackendTests(unittest.TestCase):
    def test_creates_run_root_and_removes_only_it(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ns = os.path.join(tmp, "bench")
            b = backends.LocalBackend(os.path.join(ns, "run-1"), _defaults())
            b.preflight(tmp)
            self.assertEqual(b.target("r1.vykar").path, os.path.join(ns, "run-1", "r1.vykar.repo"))
            b.prepare("r1.vykar")
            with open(os.path.join(b.path("r1.vykar"), "f"), "w") as f:
                f.write("x" * 10)
            self.assertGreaterEqual(b.repo_bytes("r1.vykar"), 10)
            b.cleanup("r1.vykar")
            self.assertFalse(os.path.exists(b.path("r1.vykar")))
            os.makedirs(os.path.join(tmp, "other"))
            b.finish()
            self.assertFalse(os.path.exists(ns))  # created by this run, now empty
            self.assertTrue(os.path.isdir(os.path.join(tmp, "other")))

    def test_refuses_an_existing_root(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(RuntimeError, "must be new"):
                backends.LocalBackend(tmp, _defaults()).preflight(tmp)

    def test_refuses_an_uncreatable_root(self) -> None:
        # The working-tree fix: fail once with the command to create the namespace.
        with mock.patch("os.path.exists", side_effect=lambda p: p == "/mnt"), \
                mock.patch("os.access", return_value=False):
            with self.assertRaisesRegex(RuntimeError, "sudo install -d -o \\$USER -g \\$USER /mnt/repos"):
                backends.LocalBackend("/mnt/repos/scenario/run-1", _defaults()).preflight("/tmp")

    def test_refuses_service_data(self) -> None:
        d = _defaults(minio_data_dir="/mnt/repos/bench-vykar/minio-data")
        with self.assertRaisesRegex(ValueError, "overlaps"):
            backends.LocalBackend("/mnt/repos/bench-vykar", d).preflight("/tmp")


class S3BackendTests(unittest.TestCase):
    def test_prefix_per_run_and_tag(self) -> None:
        b = backends.S3Backend(_defaults(), "20260101T000000Z-1", "vykar-bench", "bench")
        t = b.target("r2.restic")
        self.assertEqual(t.backend, "s3")
        self.assertEqual(t.url, "s3+http://127.0.0.1:9000/vykar-bench/bench/20260101T000000Z-1/r2.restic")
        self.assertEqual((t.s3.endpoint, t.s3.bucket, t.s3.prefix, t.s3.secure),
                         ("127.0.0.1:9000", "vykar-bench", "bench/20260101T000000Z-1/r2.restic", False))
        self.assertEqual(b.endpoint(), ("127.0.0.1", 9000))
        for bad in ("", "a/b"):
            with self.assertRaises(ValueError):
                b.prefix(bad)
        with self.assertRaises(ValueError):
            backends.S3Backend(_defaults(), "run", "Bad_Bucket", "bench")

    def test_cleanup_deletes_only_the_tag_prefix(self) -> None:
        b = backends.S3Backend(_defaults(), "run1", "vykar-bench", "bench")
        client = mock.Mock()
        obj = mock.Mock(object_name="bench/run1/r1.kopia/x", size=5)
        listings = [[obj], []]
        client.list_objects.side_effect = lambda *a, **kw: iter(listings.pop(0))
        client.remove_objects.return_value = iter([])
        b._client = client
        with mock.patch.dict("sys.modules", {"minio.deleteobjects": mock.Mock(DeleteObject=lambda n: n)}):
            b.cleanup("r1.kopia")
        self.assertEqual(client.list_objects.call_args_list[0].kwargs["prefix"], "bench/run1/r1.kopia/")
        self.assertEqual(list(client.remove_objects.call_args.args[1]), ["bench/run1/r1.kopia/x"])

    def test_finish_removes_only_a_bucket_it_created_when_empty(self) -> None:
        b = backends.S3Backend(_defaults(), "run1", "vykar-bench", "bench")
        client = mock.Mock()
        client.list_objects.side_effect = lambda *a, **kw: iter([])
        client.remove_objects.return_value = iter([])
        b._client = client
        with mock.patch.dict("sys.modules", {"minio.deleteobjects": mock.Mock(DeleteObject=lambda n: n)}):
            b.finish()
            client.remove_bucket.assert_not_called()
            b.created_bucket = True
            b.finish()
        client.remove_bucket.assert_called_once_with("vykar-bench")


class EnsureBucketTests(unittest.TestCase):
    def test_creates_missing_bucket(self) -> None:
        client = mock.Mock()
        client.bucket_exists.return_value = False
        minio_module = mock.Mock()
        minio_module.Minio.return_value = client
        with mock.patch.dict("sys.modules", {"minio": minio_module}):
            created = backends.ensure_s3_bucket("s3+http://127.0.0.1:9000/vykar-probe/runs", _defaults())
        self.assertTrue(created)
        minio_module.Minio.assert_called_once_with("127.0.0.1:9000", access_key="minioadmin",
                                                   secret_key="minioadmin", secure=False, region="us-east-1")
        client.make_bucket.assert_called_once_with("vykar-probe")

    def test_skips_existing_bucket(self) -> None:
        client = mock.Mock()
        client.bucket_exists.return_value = True
        with mock.patch.dict("sys.modules", {"minio": mock.Mock(Minio=mock.Mock(return_value=client))}):
            self.assertFalse(backends.ensure_s3_bucket("s3+http://127.0.0.1:9000/b-1/x", _defaults()))
        client.make_bucket.assert_not_called()

    def test_missing_minio_package(self) -> None:
        with mock.patch.dict("sys.modules", {"minio": None}):
            with self.assertRaisesRegex(RuntimeError, "minio package is not installed"):
                backends.ensure_s3_bucket("s3+http://127.0.0.1:9000/b-1/x", _defaults())


class MakeBackendTests(unittest.TestCase):
    def test_namespaces(self) -> None:
        d = _defaults()
        sftp = backends.make_backend("sftp", defaults=d, run_id="r", namespace="stress", local_root="/x",
                                     s3_bucket="vykar-stress")
        self.assertTrue(sftp.target("repo").url.endswith("/mnt/repos/stress-sftp/r/repo"))
        rest = backends.make_backend("rest", defaults=d, run_id="r", namespace="x", local_root="/x", s3_bucket="b-1")
        self.assertEqual(rest.endpoint(), ("127.0.0.1", 8585))
        with self.assertRaises(ValueError):
            backends.make_backend("nfs", defaults=d, run_id="r", namespace="x", local_root="/x", s3_bucket="b-1")


if __name__ == "__main__":
    unittest.main()
