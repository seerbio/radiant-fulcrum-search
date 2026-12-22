import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from radiant_fulcrum_search import search as search_mod


class _FakeRDD:
    def __init__(self, items):
        self.items = items
        self.resources_seen = None

    def withResources(self, profile):
        self.resources_seen = profile
        return self

    def mapPartitions(self, fn):
        self._fn = fn
        return self

    def collect(self):
        return list(self._fn(self.items))


class _FakeSparkContext:
    def __init__(self, master="spark://cluster:7077", default_parallelism=4):
        self.master = master
        self.defaultParallelism = default_parallelism
        self.last_rdd = None

    def parallelize(self, items, numSlices=1):
        self.last_rdd = _FakeRDD(items)
        return self.last_rdd


class _FakeSpark:
    def __init__(self, master="spark://cluster:7077", exec_cores="2"):
        self.sparkContext = _FakeSparkContext(master=master)
        self.conf = {"spark.executor.cores": exec_cores}


class TestRadiantFulcrumSearch12Fixes(unittest.TestCase):
    def test_parent_uri_preserves_remote_scheme_and_authority(self):
        self.assertEqual(
            search_mod._parent_uri("s3://bucket/data/sample.raw"),
            "s3://bucket/data",
        )
        self.assertEqual(
            search_mod._parent_uri("s3://bucket/sample.raw"),
            "s3://bucket",
        )
        self.assertEqual(
            search_mod._parent_uri("/tmp/data/sample.raw"),
            "/tmp/data",
        )

    def test_parallel_local_does_not_mutate_caller_general_dict(self):
        cfg = {"General": {"threadCount": 8}, "Other": {"k": 1}}
        with tempfile.TemporaryDirectory() as td:
            p1 = Path(td) / "a.raw"
            p2 = Path(td) / "b.raw"
            p1.write_text("x")
            p2.write_text("x")

            with patch.object(
                search_mod,
                "_execute_radiant",
                side_effect=lambda **kw: Path(td)
                / f"{Path(kw['location']).name}.radiantDIA",
            ):
                search_mod._run_parallel_local(
                    location=[p1, p2],
                    library=Path(td) / "lib.tsv",
                    fasta=Path(td) / "db.fasta",
                    config=cfg,
                    executable="RadiantDIA",
                    output_location=td,
                    reuse_existing=False,
                    results_extension="radiantDIA",
                    max_workers=2,
                )
                search_mod._run_parallel_local(
                    location=[p1, p2],
                    library=Path(td) / "lib.tsv",
                    fasta=Path(td) / "db.fasta",
                    config=cfg,
                    executable="RadiantDIA",
                    output_location=td,
                    reuse_existing=False,
                    results_extension="radiantDIA",
                    max_workers=2,
                )

        self.assertEqual(cfg["General"]["threadCount"], 8)

    def test_spark_remote_uri_reuse_existing_no_mutation_and_resource_profile_property(
        self,
    ):
        cfg = {"General": {"threadCount": 8}}
        spark = _FakeSpark(master="spark://cluster:7077", exec_cores="2")
        fake_fs = MagicMock()
        fake_fs.exists.return_value = True

        # Verify ResourceProfileBuilder.build is accessed as a property (not called)
        sentinel_profile = object()

        class _FakeBuilder:
            def require(self, req):
                self.req = req
                return self

            @property
            def build(self):
                return sentinel_profile

        class _FakeTaskResourceRequests:
            def cpus(self, n):
                self.n = n
                return self

        fake_resource_mod = SimpleNamespace(
            ResourceProfileBuilder=_FakeBuilder,
            TaskResourceRequests=_FakeTaskResourceRequests,
        )

        with patch.dict(
            "sys.modules", {"pyspark.resource": fake_resource_mod}
        ), patch.object(
            search_mod._fsspec.core,
            "url_to_fs",
            return_value=(fake_fs, "bucket/data/s1.raw.radiantDIA"),
        ), patch.object(
            search_mod,
            "_stage_readonly_asset",
            side_effect=lambda uri, cache, **kw: uri,
        ), patch.object(
            search_mod, "_execute_radiant"
        ) as mock_exec:
            out = search_mod._run_spark_distributed(
                location=["s3://bucket/data/s1.raw"],
                library="/tmp/lib.tsv",
                fasta="/tmp/db.fasta",
                config=cfg,
                executable="RadiantDIA",
                output_location=None,
                reuse_existing=True,
                results_extension="radiantDIA",
                spark=spark,
            )

        self.assertEqual(out, ["s3://bucket/data/s1.raw.radiantDIA"])
        mock_exec.assert_not_called()
        fake_fs.exists.assert_called_once_with("bucket/data/s1.raw.radiantDIA")
        self.assertEqual(cfg["General"]["threadCount"], 8)
        self.assertIs(
            spark.sparkContext.last_rdd.resources_seen, sentinel_profile
        )

    def test_is_remote_uri_file_and_windows_paths(self):
        self.assertTrue(search_mod._is_remote_uri("file:///tmp/lib.tsv"))
        self.assertTrue(search_mod._is_remote_uri("s3://bucket/lib.tsv"))
        self.assertFalse(search_mod._is_remote_uri("C:\\data\\sample.raw"))
        self.assertFalse(search_mod._is_remote_uri("D:/data/sample.raw"))
        self.assertFalse(search_mod._is_remote_uri("/tmp/lib.tsv"))

    def test_spark_local_input_remote_output_and_failure_log_upload(self):
        cfg = {"General": {"threadCount": 8}}
        spark = _FakeSpark(master="local[2]", exec_cores="0")
        spark.sparkContext.defaultParallelism = 16
        seen_exec = {}
        uploaded = []

        with tempfile.TemporaryDirectory() as td:
            local_in = Path(td) / "local_sample.raw"
            local_in.write_text("raw")
            fake_out_root = "s3://bucket/out"

            def _ok_exec(**kw):
                seen_exec.update(kw)
                out_dir = Path(kw["output_location"])
                out_dir.mkdir(parents=True, exist_ok=True)
                res_p = out_dir / f"{Path(kw['location']).name}.radiantDIA"
                log_p = out_dir / f"{Path(kw['location']).name}.log"
                res_p.write_text("ok")
                log_p.write_text("log ok")
                return res_p

            with patch.object(
                search_mod,
                "_stage_readonly_asset",
                side_effect=lambda uri, cache, **kw: uri,
            ), patch.object(
                search_mod, "_execute_radiant", side_effect=_ok_exec
            ), patch.object(
                search_mod,
                "_upload_file",
                side_effect=lambda src, dst: uploaded.append(
                    (Path(src).name, dst)
                ),
            ):
                out = search_mod._run_spark_distributed(
                    location=[str(local_in)],
                    library="/tmp/lib.tsv",
                    fasta="/tmp/db.fasta",
                    config=cfg,
                    executable="RadiantDIA",
                    output_location=fake_out_root,
                    reuse_existing=False,
                    results_extension="radiantDIA",
                    spark=spark,
                )

            self.assertEqual(Path(seen_exec["location"]), local_in)
            self.assertTrue(Path(seen_exec["output_location"]).name == "out")
            self.assertEqual(
                out, ["s3://bucket/out/local_sample.raw.radiantDIA"]
            )
            self.assertEqual(
                uploaded,
                [
                    (
                        "local_sample.raw.radiantDIA",
                        "s3://bucket/out/local_sample.raw.radiantDIA",
                    ),
                    (
                        "local_sample.raw.log",
                        "s3://bucket/out/local_sample.raw.log",
                    ),
                ],
            )
            # exec_cores defaults to 1 (not defaultParallelism=16)
            staged_cfg = Path(seen_exec["config"]).read_text(encoding="utf-8")
            self.assertIn("threadCount = 1", staged_cfg)

            # Failure path must still upload the log in finally and re-raise
            uploaded.clear()

            def _fail_exec(**kw):
                out_dir = Path(kw["output_location"])
                out_dir.mkdir(parents=True, exist_ok=True)
                (out_dir / f"{Path(kw['location']).name}.log").write_text(
                    "boom"
                )
                raise RuntimeError("radiant failed")

            with patch.object(
                search_mod,
                "_stage_readonly_asset",
                side_effect=lambda uri, cache, **kw: uri,
            ), patch.object(
                search_mod, "_execute_radiant", side_effect=_fail_exec
            ), patch.object(
                search_mod,
                "_upload_file",
                side_effect=lambda src, dst: uploaded.append(dst),
            ):
                with self.assertRaisesRegex(RuntimeError, "radiant failed"):
                    search_mod._run_spark_distributed(
                        location=[str(local_in)],
                        library="/tmp/lib.tsv",
                        fasta="/tmp/db.fasta",
                        config=cfg,
                        executable="RadiantDIA",
                        output_location=fake_out_root,
                        reuse_existing=False,
                        results_extension="radiantDIA",
                        spark=spark,
                    )
            self.assertEqual(
                uploaded, ["s3://bucket/out/local_sample.raw.log"]
            )

    def test_validate_unique_destinations_canonicalizes_local_paths(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td) / "data"
            d.mkdir()
            p1 = d / "sample.raw"
            p2 = d / ".." / "data" / "sample.raw"
            with self.assertRaisesRegex(ValueError, "collision"):
                search_mod._validate_unique_destinations(
                    [p1, p2], None, "radiantDIA"
                )
            # Same basename from different dirs under a shared output_location
            d2 = Path(td) / "other"
            d2.mkdir()
            with self.assertRaisesRegex(ValueError, "collision"):
                search_mod._validate_unique_destinations(
                    [p1, d2 / "sample.raw"],
                    Path(td) / "out",
                    "radiantDIA",
                )
            # Local path vs equivalent file:// URI
            with self.assertRaisesRegex(ValueError, "collision"):
                search_mod._validate_unique_destinations(
                    [p1, p1.as_uri()], None, "radiantDIA"
                )


if __name__ == "__main__":
    unittest.main()
