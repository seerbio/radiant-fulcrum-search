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
                side_effect=lambda **kw: Path(td) / f"{Path(kw['location']).name}.radiantDIA",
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

    def test_spark_remote_uri_reuse_existing_no_mutation_and_resource_profile_property(self):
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

        with patch.dict("sys.modules", {"pyspark.resource": fake_resource_mod}), patch.object(
            search_mod._fsspec.core, "url_to_fs", return_value=(fake_fs, "bucket/data/s1.raw.radiantDIA")
        ), patch.object(
            search_mod, "_stage_readonly_asset", side_effect=lambda uri, cache, **kw: uri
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
        self.assertIs(spark.sparkContext.last_rdd.resources_seen, sentinel_profile)

    def test_is_remote_uri_file_and_windows_paths(self):
        self.assertTrue(search_mod._is_remote_uri("file:///tmp/lib.tsv"))
        self.assertTrue(search_mod._is_remote_uri("s3://bucket/lib.tsv"))
        self.assertFalse(search_mod._is_remote_uri("C:\\data\\sample.raw"))
        self.assertFalse(search_mod._is_remote_uri("D:/data/sample.raw"))
        self.assertFalse(search_mod._is_remote_uri("/tmp/lib.tsv"))


if __name__ == "__main__":
    unittest.main()
