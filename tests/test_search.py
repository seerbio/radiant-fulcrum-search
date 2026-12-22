"""
`test_search` -- unit tests for `radiant_fulcrum_search.search`
"""

import os
import stat
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession
import pytest

from radiant_fulcrum_search.search import run_radiant_search


def _make_mock_radiant(tmp_path: Path) -> Path:
    script = tmp_path / "mock_radiant.py"
    script.write_text(
        """#!/usr/bin/env python3
import sys
from pathlib import Path
import pandas as pd

lib, fasta, cfg, loc = sys.argv[1:5]
out_dir = Path(sys.argv[6]) if len(sys.argv) >= 7 and sys.argv[5] == "--output-folder" else Path(loc).parent
out_dir.mkdir(parents=True, exist_ok=True)
out_file = out_dir / f"{Path(loc).name}.radiantDIA"
df = pd.DataFrame({
    "IsDecoy": [False, True],
    "Charge": [2, 2],
    "Mass": [1000.0, 1000.0],
    "PeptideStringWithMods": ["PEPTIDEK", "DECOYK"],
    "ProteinGroup": ["P1", "DECOY_P1"],
    "ScanNumber": [10, 11],
    "ScanTime": [100.0, 101.0],
    "ClassifierScore": [0.99, 0.01],
})
df.to_parquet(out_file, index=False)
print("OK", cfg)
""",
        encoding="utf-8",
    )
    os.chmod(script, os.stat(script).st_mode | stat.S_IEXEC)
    return script


@pytest.mark.parametrize("mode", ["serial", "parallel", "spark"])
def test_run_radiant_search_modes(tmp_path: Path, mode: str):
    exe = _make_mock_radiant(tmp_path)
    lib = tmp_path / "lib.tsv"
    lib.write_text("x\n")
    fasta = tmp_path / "db.fasta"
    fasta.write_text(">P1\nPEPTIDEK\n")
    cfg = tmp_path / "cfg.radiantConfig"
    cfg.write_text("[General]\nthreadCount = 4\n")
    inputs = []
    for i in range(2):
        f = tmp_path / f"sample_{i}.raw"
        f.write_text("raw")
        inputs.append(f)
    out_dir = tmp_path / f"out_{mode}"

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("test-search")
        .getOrCreate()
    )
    try:
        ds = run_radiant_search(
            location=inputs,
            library=lib,
            fasta=fasta,
            config=cfg,
            executable=exe,
            mode=mode,
            output_location=out_dir,
            spark=spark,
            scoring="nn",
        )
        assert ds.data.count() == 4
        assert (out_dir / "sample_0.raw.radiantDIA").is_file()
        assert (out_dir / "sample_1.raw.radiantDIA").is_file()
    finally:
        spark.stop()
