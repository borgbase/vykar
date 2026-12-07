import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest import mock

from vykar_testbench import corpus as gen
from vykar_testbench import store

SPEC = {"size": "1mb", "seed": 3, "generations": 2, "files": {"median": "2kb", "sigma": 1.2, "max": "128kb"},
        "tree": {"files_per_dir": 6, "max_depth": 3},
        "churn": {"add": 0.1, "delete": 0.05, "append": 0.05, "insert": 0.05, "overwrite": 0.05, "truncate": 0.05,
                  "touch": 0.05, "rename": 0.05, "new_dirs": 1, "rename_dirs": 1, "delete_dirs": 0,
                  "large_modify": 0}}
QUIET = {"log": lambda _m: None}


class StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.root = t.name
        self.spec = gen.normalize_spec(SPEC)

    def open(self, spec=None, **kw):
        return store.open_corpus(spec=spec or self.spec, name="tiny", root=self.root, jobs=1, **QUIET, **kw)

    def test_builds_once_with_a_manifest(self) -> None:
        with self.open() as c:
            m = c.read_manifest()
            self.assertEqual((m["format"], m["generator_version"], m["seed"]),
                             (store.MANIFEST_FORMAT, gen.GENERATOR_VERSION, 3))
            self.assertEqual(m["spec_hash"], store.spec_hash(self.spec))
            self.assertEqual(len(m["generations"]), 3)
            g1 = m["generations"][1]
            self.assertEqual(g1["files"], g1["linked_files"] + g1["new_files"])
            self.assertIn("hardlinks", m["sharing"])
            for k in range(3):
                self.assertTrue(os.path.isdir(c.gen_dir(k)))
            self.assertFalse(os.path.exists(c.live_path))
            mtime = os.stat(c.manifest_path).st_mtime_ns
        with self.open():  # reused, not rebuilt
            self.assertEqual(os.stat(os.path.join(self.root, "tiny", "manifest.json")).st_mtime_ns, mtime)

    def test_refuses_a_manifest_that_does_not_match(self) -> None:
        with self.open():
            pass
        changed = gen.normalize_spec({**SPEC, "seed": 4})
        with self.assertRaisesRegex(store.CorpusError, "different spec.*corpus build tiny --force"):
            with self.open(spec=changed):
                pass
        path = os.path.join(self.root, "tiny", "manifest.json")
        m = json.load(open(path))
        m["generator_version"] = gen.GENERATOR_VERSION + 1
        json.dump(m, open(path, "w"))
        with self.assertRaisesRegex(store.CorpusError, "generator version"):
            with self.open():
                pass

    def test_live_switching_and_verify_regardless_of_live(self) -> None:
        with self.open() as c:
            self.assertEqual(c.activate(1), c.live_path)
            self.assertFalse(os.path.exists(c.gen_dir(1)))
            self.assertEqual(json.load(open(c.state_path)), {"live": 1, "switching": None})
            self.assertEqual(c.gen_path(1), c.live_path)
            self.assertEqual(c.verify(full=True, **QUIET), [])
            c.activate(2)
            self.assertTrue(os.path.isdir(c.gen_dir(1)))
            self.assertEqual(c.verify(**QUIET), [])
            _, files = c.read_listing(2)
            path = next(iter(files))
            self.assertTrue(os.path.isfile(os.path.join(c.live_path, path)))

    def test_interrupted_switch_is_repaired(self) -> None:
        with self.open() as c:
            c.activate(0)
            # Killed between the two renames of a switch 0 -> 2: nothing is live, the marker says switching.
            with open(c.state_path, "w") as f:
                json.dump({"live": 0, "switching": {"from": 0, "to": 2}}, f)
            os.rename(c.live_path, c.gen_dir(0))
        logs = []
        with store.open_corpus(spec=self.spec, name="tiny", root=self.root, log=logs.append) as c:
            self.assertIsNone(c.current)
            self.assertTrue(any("interrupted switch" in m for m in logs))
            self.assertEqual(json.load(open(c.state_path)), {"live": None, "switching": None})
            # A lost marker: the directories alone say which generation is live.
            c.activate(2)
            os.unlink(c.state_path)
        with self.open() as c:
            self.assertEqual(c.current, 2)

    def test_damaged_layout_is_refused(self) -> None:
        with self.open() as c:
            c.activate(1)
            os.rename(c.gen_dir(0), c.gen_dir(0) + ".x")
        with self.assertRaisesRegex(store.CorpusError, "damaged"):
            with self.open():
                pass

    def test_verify_finds_changes_and_broken_hardlinks(self) -> None:
        with self.open() as c:
            _, files = c.read_listing(1)
            linked = next(p for p, v in files.items() if v[3])
            target = os.path.join(c.gen_dir(1), linked)
            data = open(target, "rb").read()
            os.unlink(target)  # same content and mtime, but a copy instead of a hardlink
            with open(target, "wb") as f:
                f.write(data)
            st = os.lstat(os.path.join(c.gen_dir(0), files[linked][3]))
            os.utime(target, (st.st_mtime, st.st_mtime))
            self.assertTrue(any("no longer a hardlink" in p for p in c.verify(**QUIET)))
            with open(os.path.join(c.gen_dir(0), "stray"), "w") as f:
                f.write("x")
            self.assertTrue(any("unexpected file 'stray'" in p for p in c.verify(**QUIET)))
        with self.assertRaisesRegex(store.CorpusError, "differs from its manifest"):
            with self.open():
                pass

    def test_full_verify_hashes_contents(self) -> None:
        with self.open() as c:
            _, files = c.read_listing(0)
            path, (size, mtime, _d, _s) = next((p, v) for p, v in files.items() if v[0] > 0)
            target = os.path.join(c.gen_dir(0), path)
            with open(target, "r+b") as f:
                b = f.read(1)
                f.seek(0)
                f.write(bytes([b[0] ^ 1]))
            os.utime(target, (mtime, mtime))
            self.assertEqual(c.verify(**QUIET), [])
            self.assertTrue(any("content differs" in p for p in c.verify(full=True, **QUIET)))

    def test_lock_keeps_a_second_run_out(self) -> None:
        with self.open():
            with self.assertRaisesRegex(store.CorpusError, "in use by another run"):
                with self.open():
                    pass

    def test_unfinished_build_is_replaced(self) -> None:
        os.makedirs(os.path.join(self.root, ".tiny.build", "gen-0"))
        with self.open() as c:
            self.assertTrue(c.is_built())
        self.assertFalse(os.path.exists(os.path.join(self.root, ".tiny.build")))

    def test_root_under_repo_root_is_refused(self) -> None:
        with self.assertRaisesRegex(store.CorpusError, "separate disks"):
            store.corpus_root("/mnt/repos/corpora")
        with mock.patch.dict("os.environ", {"CORPUS_ROOT": "/data/corpora"}):
            self.assertEqual(store.corpus_root(), "/data/corpora")

    def test_ephemeral_corpus_is_deleted(self) -> None:
        with store.ephemeral_corpus(self.spec, root=self.root, jobs=1, **QUIET) as c:
            where = c.root
            self.assertTrue(os.path.isfile(c.manifest_path))
        self.assertFalse(os.path.exists(where))
        self.assertEqual(os.listdir(self.root), [])


class SpecFileTests(unittest.TestCase):
    def test_shipped_specs(self) -> None:
        self.assertTrue({"default", "small"} <= set(store.available_specs()))
        name, default = store.load_spec("default")
        self.assertEqual(name, "default")
        self.assertGreaterEqual(default["size"], 10 * 2**30)
        self.assertGreaterEqual(default["generations"], 1)
        _, small = store.load_spec("small")
        self.assertLess(small["size"], 1 << 30)

    def test_unknown_spec(self) -> None:
        with self.assertRaisesRegex(store.CorpusError, "available: .*default"):
            store.load_spec("nope")

    def test_spec_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "mine.yaml")
            with open(path, "w") as f:
                f.write("size: 2mb\nseed: 9\n")
            name, spec = store.load_spec(path)
        self.assertEqual((name, spec["size"], spec["seed"]), ("mine", 2 * 2**20, 9))


class CliTests(unittest.TestCase):
    def test_build_verify_repair_list(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            spec_path = os.path.join(tmp, "tiny.yaml")
            with open(spec_path, "w") as f:
                json.dump(SPEC, f)
            root = os.path.join(tmp, "root")
            out = io.StringIO()
            with redirect_stdout(out), mock.patch("vykar_testbench.store.host.log"):
                self.assertEqual(store.main(["--root", root, "build", spec_path, "--jobs", "1"]), 0)
                self.assertEqual(store.main(["--root", root, "verify", spec_path, "--full"]), 0)
                with store.open_corpus(spec_path, root=root, log=lambda _m: None) as c:
                    c.activate(1)
                with open(os.path.join(root, "tiny", "state.json"), "w") as f:
                    json.dump({"live": 1, "switching": {"from": 1, "to": 2}}, f)
                self.assertEqual(store.main(["--root", root, "repair", spec_path, "--park"]), 0)
                self.assertEqual(store.main(["--root", root, "list"]), 0)
            text = out.getvalue()
            self.assertIn("tiny: OK", text)
            self.assertIn("tiny: consistent; live: -", text)
            self.assertIn("default", text)
            self.assertTrue(os.path.isdir(os.path.join(root, "tiny", "gen-1")))


if __name__ == "__main__":
    unittest.main()
