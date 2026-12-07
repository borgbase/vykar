import os
import tempfile
import unittest

from vykar_testbench import corpus as gen

TINY = {"size": "3mb", "seed": 5, "generations": 2,
        "files": {"median": "2kb", "sigma": 1.5, "max": "512kb"},
        "large": {"count": 1, "min": "1mb", "max": "1mb", "kinds": ["mixed"]},
        "tree": {"files_per_dir": 8, "max_depth": 4},
        "churn": {"add": 0.05, "delete": 0.03, "append": 0.05, "insert": 0.05, "overwrite": 0.05, "truncate": 0.03,
                  "touch": 0.03, "rename": 0.05, "new_dirs": 2, "rename_dirs": 1, "delete_dirs": 1,
                  "large_modify": 1}}


def build_all(spec: dict, root: str, jobs: int = 1) -> list[gen.Plan]:
    plans = []
    prev = None
    for k in range(spec["generations"] + 1):
        plan = gen.plan_gen0(spec) if k == 0 else gen.plan_churn(spec, k, prev)
        gen.build_generation(plan, os.path.join(root, f"gen-{k}"), os.path.join(root, f"gen-{k - 1}") if k else None,
                             spec["seed"], jobs=jobs)
        plans.append(plan)
        prev = plan
    return plans


def tree_state(root: str) -> dict:
    dirs, files = gen.scan_tree(root)
    return {"dirs": sorted(dirs),
            "files": {p: (st.st_size, int(st.st_mtime), st.st_mode, gen.file_digest(os.path.join(root, p)))
                      for p, st in files.items()}}


class SpecTests(unittest.TestCase):
    def test_defaults_and_sizes(self) -> None:
        spec = gen.normalize_spec({"size": "1.5gb", "files": {"median": "8KiB"}, "name": "x", "description": "y"})
        self.assertEqual(spec["size"], int(1.5 * 2**30))
        self.assertEqual(spec["files"]["median"], 8192)
        self.assertEqual(spec["files"]["max"], 64 * 2**20)
        self.assertEqual(set(spec["mix"]), set(gen.KINDS))
        self.assertNotIn("name", spec)
        self.assertEqual(gen.normalize_spec(spec), spec)  # idempotent

    def test_rejects_unknown_keys_and_bad_values(self) -> None:
        for bad in ({"sise": 1}, {"churn": {"modify": 0.1}}, {"mix": {"docx": 1}}, {"churn": {"add": 2}},
                    {"files": {"median": "1kb", "max": "1b"}}, {"generations": -1}, {"size": "huge"},
                    {"large": {"count": 1, "kinds": ["png"]}}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                gen.normalize_spec(bad)

    def test_parse_size(self) -> None:
        self.assertEqual(gen.parse_size("100mb"), 100 * 2**20)
        self.assertEqual(gen.parse_size("2 GiB"), 2 * 2**30)
        self.assertEqual(gen.parse_size(123), 123)


class ContentTests(unittest.TestCase):
    def test_streams_are_exact_and_deterministic(self) -> None:
        for kind in ("text", "source", "structured", "binary", "mixed", "sparse"):
            for ext in gen.EXTENSIONS[kind][:2]:
                with self.subTest(kind=kind, ext=ext):
                    a = b"".join(gen.content(kind, ext, 300_000, gen.Rng("t", kind), 1, shared=False))
                    b = b"".join(gen.content(kind, ext, 300_000, gen.Rng("t", kind), 1, shared=False))
                    self.assertEqual(len(a), 300_000)
                    self.assertEqual(a, b)

    def test_text_is_not_a_tiled_block(self) -> None:
        data = b"".join(gen.content("text", ".txt", 1 << 20, gen.Rng("t"), 1))
        self.assertGreater(len(set(data[i:i + 4096] for i in range(0, len(data) - 4096, 4096))), 250)

    def test_shared_files_embed_pool_blobs(self) -> None:
        size = 40 << 20
        a = b"".join(gen.content("binary", ".bin", size, gen.Rng("a"), 9, shared=True))
        b = b"".join(gen.content("binary", ".bin", size, gen.Rng("b"), 9, shared=True))
        blobs = [gen._pool_blob(9, k) for k in range(gen.POOL_BLOBS)]
        self.assertTrue(any(x in a for x in blobs) and any(x in b for x in blobs))


class GenerationTests(unittest.TestCase):
    def setUp(self) -> None:
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.tmp = t.name
        self.spec = gen.normalize_spec(TINY)

    def test_same_spec_and_seed_give_an_identical_tree(self) -> None:
        a = build_all(self.spec, os.path.join(self.tmp, "a"), jobs=1)
        b = build_all(self.spec, os.path.join(self.tmp, "b"), jobs=4)
        for k in range(3):
            self.assertEqual(gen.plan_checksums(a[k]), gen.plan_checksums(b[k]))
            self.assertEqual(tree_state(os.path.join(self.tmp, "a", f"gen-{k}")),
                             tree_state(os.path.join(self.tmp, "b", f"gen-{k}")))
        other = gen.plan_gen0(gen.normalize_spec({**TINY, "seed": 6}))
        self.assertNotEqual([e.path for e in other.entries], [e.path for e in a[0].entries])

    def test_size_distribution_is_long_tailed(self) -> None:
        plan = gen.plan_gen0(gen.normalize_spec({**TINY, "size": "64mb", "large": {"count": 0}}))
        sizes = sorted(e.size for e in plan.entries)
        median = sizes[len(sizes) // 2]
        self.assertLess(median, 16 * 1024)
        self.assertGreater(sizes[-1], 20 * median)
        self.assertGreater(max(p.count("/") for p in plan.dirs), 1)

    def test_churn_never_modifies_a_file_in_place(self) -> None:
        plans = build_all(self.spec, self.tmp)
        before = tree_state(os.path.join(self.tmp, "gen-0"))
        for k in (1, 2):
            prev_dir, cur_dir = os.path.join(self.tmp, f"gen-{k - 1}"), os.path.join(self.tmp, f"gen-{k}")
            prev_inodes = {os.lstat(os.path.join(prev_dir, e.path)).st_ino for e in plans[k - 1].entries}
            linked = changed = 0
            for e in plans[k].entries:
                st = os.lstat(os.path.join(cur_dir, e.path))
                if e.linked:
                    src = os.lstat(os.path.join(prev_dir, e.recipe[1]))
                    self.assertEqual((st.st_ino, st.st_mtime), (src.st_ino, src.st_mtime))
                    self.assertGreater(st.st_nlink, 1)
                    linked += 1
                else:
                    self.assertNotIn(st.st_ino, prev_inodes, e.path)
                    changed += 1
            self.assertGreater(linked, changed)
            self.assertGreater(changed, 0)
        # Building gen-1 and gen-2 left gen-0 exactly as it was.
        self.assertEqual(tree_state(os.path.join(self.tmp, "gen-0")), before)

    def test_churn_applies_every_kind_of_change(self) -> None:
        plans = build_all(self.spec, self.tmp)
        stats = plans[1].stats
        for key in ("deleted", "appended", "inserted", "overwritten", "truncated", "touched", "renamed",
                    "dirs_renamed", "dirs_added", "added", "large_modified"):
            self.assertGreater(stats[key], 0, key)
        ops = {e.recipe[3][0][0] for e in plans[1].entries if e.recipe[0] == "edit"}
        self.assertTrue({"insert", "overwrite", "append", "truncate"} <= ops)
        prev = {e.path: e for e in plans[0].entries}
        for e in plans[1].entries:
            if e.recipe[0] == "edit" and e.recipe[3][0][0] == "insert":
                _, off, n = e.recipe[3][0]
                old = open(os.path.join(self.tmp, "gen-0", e.recipe[1]), "rb").read()
                new = open(os.path.join(self.tmp, "gen-1", e.path), "rb").read()
                self.assertEqual(new[:off] + new[off + n:], old)  # content after the insert shifted
                self.assertEqual(len(new), prev[e.recipe[1]].size + n)
            if e.recipe[0] == "copy":
                self.assertEqual(e.digest, prev[e.recipe[1]].digest)
                self.assertNotEqual(e.mtime, prev[e.recipe[1]].mtime)

    def test_plan_sizes_match_the_written_files(self) -> None:
        plans = build_all(self.spec, self.tmp)
        for k, plan in enumerate(plans):
            _, files = gen.scan_tree(os.path.join(self.tmp, f"gen-{k}"))
            self.assertEqual(set(files), {e.path for e in plan.entries})
            for e in plan.entries:
                self.assertEqual((files[e.path].st_size, int(files[e.path].st_mtime)), (e.size, e.mtime))

    def test_copies_share_content_on_separate_inodes(self) -> None:
        spec = gen.normalize_spec({**TINY, "duplicates": {"copies": 0.2}})
        plan = build_all({**spec, "generations": 0}, self.tmp)[0]
        by_digest: dict[str, list[str]] = {}
        for e in plan.entries:
            by_digest.setdefault(e.digest, []).append(e.path)
        dups = [paths for paths in by_digest.values() if len(paths) > 1]
        self.assertTrue(dups)
        a, b = (os.lstat(os.path.join(self.tmp, "gen-0", p)) for p in dups[0][:2])
        self.assertNotEqual(a.st_ino, b.st_ino)


if __name__ == "__main__":
    unittest.main()
