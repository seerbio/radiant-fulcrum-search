from concurrent.futures import ThreadPoolExecutor as _ThreadPoolExecutor
import hashlib as _hashlib
import logging as _logging
import os as _os
import re as _re
from os import (
    PathLike as _PathLike,
)
from pathlib import (
    Path as _Path,
)
import shutil as _shutil
import subprocess as _subprocess
import tempfile as _tempfile
from time import time as _time
from typing import (
    Iterable as _Iterable,
    List as _List,
    Optional as _Optional,
    Union as _Union,
)
from urllib.parse import urlparse as _urlparse
import uuid as _uuid

import fsspec as _fsspec
import toml as _toml

from wheely.mammoth import (
    PsmDataset as _PsmDataset,
)
from wheely.mammoth.utils import (
    listify as _listify,
)
from wheely_radiant import (
    read_radiant_features as _read_radiant_features,
)

_logger = _logging.getLogger(__name__)


_WINDOWS_DRIVE_RE = _re.compile(r"^[A-Za-z]:[\\/]")


def _is_remote_uri(path_or_uri: _Union[str, _PathLike]) -> bool:
    s = str(path_or_uri)
    if _WINDOWS_DRIVE_RE.match(s):
        return False
    return bool(_urlparse(s).scheme)


def _parent_uri(path_or_uri: str) -> str:
    if not _is_remote_uri(path_or_uri):
        return str(_Path(path_or_uri).parent)
    return path_or_uri.rstrip("/").rsplit("/", 1)[0]


def _dest_exists(path_or_uri: str) -> bool:
    if not _is_remote_uri(path_or_uri):
        return _Path(path_or_uri).exists()
    fs, path = _fsspec.core.url_to_fs(path_or_uri)
    return bool(fs.exists(path))


def _stage_readonly_asset(
    uri: str, cache_dir: _Path, *, cache_scope: _Optional[str] = None
) -> str:
    """Stage a URI per executor node (scoped to cache_scope when given) via atomic rename."""
    if not _is_remote_uri(uri):
        return str(_Path(uri))
    scoped_dir = cache_dir / cache_scope if cache_scope else cache_dir
    scoped_dir.mkdir(parents=True, exist_ok=True)
    digest = _hashlib.sha256(uri.encode("utf-8")).hexdigest()[:16]
    name = _Path(_urlparse(uri).path).name or "asset"
    target = scoped_dir / f"{digest}_{name}"
    if target.exists() and target.stat().st_size > 0:
        return str(target)
    tmp = scoped_dir / f".tmp_{digest}_{_os.getpid()}_{name}"
    with _fsspec.open(uri, "rb") as src, open(tmp, "wb") as dst:
        _shutil.copyfileobj(src, dst, length=8 * 1024 * 1024)
    _os.replace(tmp, target)
    return str(target)


def _loc_basename(loc_str: str) -> str:
    if _is_remote_uri(loc_str):
        return _Path(_urlparse(loc_str).path).name
    return _Path(loc_str).name


def _validate_unique_destinations(
    locations: _List[_PathLike],
    output_location: _Optional[_PathLike],
    results_ext: str,
) -> None:
    out_loc_str = str(output_location) if output_location else ""
    seen: dict = {}
    for loc in locations:
        loc_str = str(loc)
        loc_name = _loc_basename(loc_str)
        dest_folder = out_loc_str or _parent_uri(loc_str)
        sep = "" if dest_folder.endswith("/") else "/"
        dest_result = f"{dest_folder}{sep}{loc_name}.{results_ext}"
        parsed_dest = _urlparse(dest_result)
        if parsed_dest.scheme == "file" and parsed_dest.netloc in (
            "",
            "localhost",
        ):
            from urllib.parse import unquote as _unquote

            canon_dest = str(_Path(_unquote(parsed_dest.path)).resolve())
        elif _is_remote_uri(dest_result):
            canon_dest = dest_result
        else:
            canon_dest = str(_Path(dest_result).resolve())
        if canon_dest in seen:
            raise ValueError(
                f"Output destination collision between {seen[canon_dest]!r} "
                f"and {loc_str!r}: {canon_dest!r}"
            )
        seen[canon_dest] = loc_str


def _upload_file(local_path: _Path, dest_uri: str) -> None:
    token = _uuid.uuid4().hex
    if not _is_remote_uri(dest_uri):
        dest_p = _Path(dest_uri)
        dest_p.parent.mkdir(parents=True, exist_ok=True)
        if local_path.resolve() != dest_p.resolve():
            tmp_p = (
                dest_p.parent / f".tmp_{_os.getpid()}_{token}_{dest_p.name}"
            )
            try:
                _shutil.copy2(local_path, tmp_p)
                _os.replace(tmp_p, dest_p)
            except Exception:
                if tmp_p.exists():
                    tmp_p.unlink()
                raise
        return
    fs, remote_path = _fsspec.core.url_to_fs(dest_uri)
    parent = remote_path.rsplit("/", 1)[0] if "/" in remote_path else ""
    base = remote_path.rsplit("/", 1)[-1]
    tmp_remote = (
        f"{parent}/.tmp_{_os.getpid()}_{token}_{base}"
        if parent
        else f".tmp_{_os.getpid()}_{token}_{base}"
    )
    try:
        with open(local_path, "rb") as src, fs.open(tmp_remote, "wb") as dst:
            _shutil.copyfileobj(src, dst, length=8 * 1024 * 1024)
        fs.mv(tmp_remote, remote_path)
    except Exception:
        try:
            if fs.exists(tmp_remote):
                fs.rm(tmp_remote)
        except Exception:
            pass
        raise


def run_radiant_search(
    location: _Union[_PathLike, _Iterable[_PathLike]],
    library: _PathLike,
    fasta: _PathLike,
    config: _Union[dict, _PathLike],
    executable: _Union[str, _PathLike] = "RadiantDIA",
    mode: str = "serial",
    output_location: _Optional[_PathLike] = None,
    reuse_existing: bool = False,
    _results_extension: str = None,
    spark=None,
    max_workers: int = 2,
    **kwargs,
) -> _PsmDataset:
    """
    Execute Radiant DIA locally or across a Spark cluster to search the given location(s).
    """
    if mode == "auto":
        if spark is not None and not str(spark.sparkContext.master).startswith(
            "local"
        ):
            mode = "spark"
        else:
            mode = "serial"

    if mode not in {"serial", "parallel", "spark"}:
        raise ValueError(
            f"Unsupported mode {mode!r}; expected one of 'serial', 'parallel', 'spark', or 'auto'"
        )

    location = _listify(location)

    if not isinstance(reuse_existing, bool):
        _orig_reuse = reuse_existing
        reuse_existing = bool(reuse_existing)
        _logger.warning(
            'Got non-boolean value reuse_existing = "%s"! Will use value: %s',
            _orig_reuse,
            reuse_existing,
        )

    start = _time()

    if mode == "serial":
        outputs = []
        for loc in location:
            if isinstance(config, dict):
                raise NotImplementedError("TODO: support config in dict")
            out = _execute_radiant(
                executable=executable,
                library=library,
                fasta=fasta,
                config=config,
                location=loc,
                output_location=output_location,
                reuse_existing=reuse_existing,
                results_extension=_results_extension,
            )
            outputs.append(out)
    elif mode == "parallel":
        outputs = _run_parallel_local(
            location=location,
            library=library,
            fasta=fasta,
            config=config,
            executable=executable,
            output_location=output_location,
            reuse_existing=reuse_existing,
            results_extension=_results_extension,
            max_workers=max(1, int(max_workers)),
        )
    else:
        outputs = _run_spark_distributed(
            location=location,
            library=library,
            fasta=fasta,
            config=config,
            executable=executable,
            output_location=output_location,
            reuse_existing=reuse_existing,
            results_extension=_results_extension,
            spark=spark,
        )

    stop = _time()

    _logger.info(
        "Searched %d files in %.02f sec (mode=%s)",
        len(outputs),
        stop - start,
        mode,
    )

    return _read_radiant_features(location=outputs, spark=spark, **kwargs)


def _run_parallel_local(
    *,
    location: _List[_PathLike],
    library: _PathLike,
    fasta: _PathLike,
    config: _Union[dict, _PathLike],
    executable: _Union[str, _PathLike],
    output_location: _Optional[_PathLike],
    reuse_existing: bool,
    results_extension: _Optional[str],
    max_workers: int,
) -> _List[_PathLike]:
    if isinstance(config, dict):
        cfg_dict = dict(config)
    else:
        with open(config, "r", encoding="utf-8") as f:
            cfg_dict = _toml.load(f)

    _validate_unique_destinations(
        location, output_location, results_extension or "radiantDIA"
    )

    n_workers = min(max_workers, max(1, len(location)))
    gen_cfg = dict(cfg_dict.get("General") or {})
    cfg_dict["General"] = gen_cfg
    total_threads = int(gen_cfg.get("threadCount") or (_os.cpu_count() or 1))
    gen_cfg["threadCount"] = max(1, total_threads // n_workers)

    with _tempfile.TemporaryDirectory(prefix="radiant_par_cfg_") as tmpdir:
        worker_cfg = _Path(tmpdir) / "worker.radiantConfig"
        with open(worker_cfg, "w", encoding="utf-8") as f:
            _toml.dump(cfg_dict, f)

        with _ThreadPoolExecutor(max_workers=n_workers) as pool:
            futs = [
                pool.submit(
                    _execute_radiant,
                    executable=executable,
                    library=library,
                    fasta=fasta,
                    config=worker_cfg,
                    location=loc,
                    output_location=output_location,
                    reuse_existing=reuse_existing,
                    results_extension=results_extension,
                )
                for loc in location
            ]
            return [fut.result() for fut in futs]


def _run_spark_distributed(
    *,
    location: _List[_PathLike],
    library: _PathLike,
    fasta: _PathLike,
    config: _Union[dict, _PathLike],
    executable: _Union[str, _PathLike],
    output_location: _Optional[_PathLike],
    reuse_existing: bool,
    results_extension: _Optional[str],
    spark,
) -> _List[str]:
    if spark is None:
        from pyspark.sql import SparkSession as _SparkSession

        spark = _SparkSession.builder.getOrCreate()

    sc = spark.sparkContext
    results_ext = results_extension or "radiantDIA"
    _validate_unique_destinations(location, output_location, results_ext)
    exec_cores = int(spark.conf.get("spark.executor.cores", "0") or 0)
    if exec_cores <= 0:
        exec_cores = 1

    if isinstance(config, dict):
        cfg_dict = dict(config)
    else:
        with _fsspec.open(str(config), "r") as f:
            cfg_dict = _toml.load(f)

    gen_cfg = dict(cfg_dict.get("General") or {})
    gen_cfg["threadCount"] = exec_cores
    cfg_dict["General"] = gen_cfg
    cfg_toml_str = _toml.dumps(cfg_dict)

    lib_str = str(library)
    fasta_str = str(fasta)
    exec_str = str(executable)
    out_loc_str = str(output_location) if output_location else ""
    run_scope = _hashlib.sha256(
        f"{_time()}:{_os.getpid()}:{lib_str}:{fasta_str}".encode("utf-8")
    ).hexdigest()[:16]

    def _run_partition(items):
        scratch_root = _Path(
            _os.environ.get("SPARK_LOCAL_DIRS", _tempfile.gettempdir()).split(
                ","
            )[0]
        )
        asset_cache = scratch_root / "radiant_stage_cache"
        local_lib = _stage_readonly_asset(
            lib_str, asset_cache, cache_scope=run_scope
        )
        local_fasta = _stage_readonly_asset(
            fasta_str, asset_cache, cache_scope=run_scope
        )

        cfg_hash = _hashlib.sha256(cfg_toml_str.encode("utf-8")).hexdigest()[
            :16
        ]
        asset_cache.mkdir(parents=True, exist_ok=True)
        local_cfg = asset_cache / f"{cfg_hash}.radiantConfig"
        if not local_cfg.exists():
            tmp_cfg = (
                asset_cache / f".tmp_{cfg_hash}_{_os.getpid()}.radiantConfig"
            )
            tmp_cfg.write_text(cfg_toml_str, encoding="utf-8")
            _os.replace(tmp_cfg, local_cfg)

        for idx, loc_str in items:
            loc_name = _loc_basename(loc_str)
            dest_folder = out_loc_str or _parent_uri(loc_str)
            sep = "" if dest_folder.endswith("/") else "/"
            dest_result = f"{dest_folder}{sep}{loc_name}.{results_ext}"
            dest_log = f"{dest_folder}{sep}{loc_name}.log"

            if reuse_existing and _dest_exists(dest_result):
                yield (idx, dest_result)
                continue

            if not _is_remote_uri(loc_str) and not _is_remote_uri(dest_folder):
                res_p = _execute_radiant(
                    executable=exec_str,
                    library=local_lib,
                    fasta=local_fasta,
                    config=local_cfg,
                    location=loc_str,
                    output_location=dest_folder,
                    reuse_existing=reuse_existing,
                    results_extension=results_ext,
                )
                yield (idx, str(res_p))
            else:
                with _tempfile.TemporaryDirectory(
                    prefix="radiant_task_"
                ) as td:
                    td_p = _Path(td)
                    if _is_remote_uri(loc_str):
                        local_ms = td_p / loc_name
                        with _fsspec.open(loc_str, "rb") as s, open(
                            local_ms, "wb"
                        ) as d:
                            _shutil.copyfileobj(s, d, length=8 * 1024 * 1024)
                    else:
                        local_ms = _Path(loc_str)
                    local_out = td_p / "out"
                    log_p = local_out / f"{loc_name}.log"
                    try:
                        res_p = _execute_radiant(
                            executable=exec_str,
                            library=local_lib,
                            fasta=local_fasta,
                            config=local_cfg,
                            location=local_ms,
                            output_location=local_out,
                            reuse_existing=False,
                            results_extension=results_ext,
                        )
                        _upload_file(_Path(res_p), dest_result)
                    finally:
                        if log_p.exists():
                            try:
                                _upload_file(log_p, dest_log)
                            except Exception:
                                _logger.warning(
                                    "Failed to upload Radiant log to %s",
                                    dest_log,
                                    exc_info=True,
                                )
                yield (idx, dest_result)

    indexed = list(enumerate(str(p) for p in location))
    n_parts = max(1, len(indexed))
    rdd = sc.parallelize(indexed, numSlices=n_parts)

    is_cluster = not str(sc.master).startswith("local")
    if is_cluster and exec_cores > 1:
        from pyspark.resource import (
            ResourceProfileBuilder,
            TaskResourceRequests,
        )

        treq = TaskResourceRequests().cpus(exec_cores)
        rp = ResourceProfileBuilder().require(treq).build
        rdd = rdd.withResources(rp)

    results = sorted(
        rdd.mapPartitions(_run_partition).collect(), key=lambda x: x[0]
    )
    return [r[1] for r in results]


def _execute_radiant(
    executable: _PathLike,
    library: _PathLike,
    fasta: _PathLike,
    config: _PathLike,
    location: _PathLike,
    reuse_existing: bool,
    output_location: _Optional[_PathLike] = None,
    results_extension: str = None,
) -> _PathLike:
    location = _Path(location)
    folder = _Path(output_location or location.parent)

    results_extension = results_extension or "radiantDIA"

    result = folder / f"{location.name}.{results_extension}"

    if reuse_existing and result.exists():
        return result

    command = list(
        map(
            str,
            [
                executable,
                library,
                fasta,
                config,
                location,
                *(
                    s
                    for s in ["--output-folder", output_location]
                    if output_location
                ),
            ],
        )
    )

    _logger.info("Running command: %s", command)

    folder.mkdir(parents=True, exist_ok=True)

    logpath = folder / f"{location.name}.log"

    # Open a log file -- output from the command will be written there.
    with open(logpath, "w") as logfile:
        # Run the command. Raise an exeception if the exit code indicates an error.
        # All output (including errors!) will be written to the log file!
        _subprocess.run(
            command,
            shell=False,
            check=True,
            stdout=logfile,
            stderr=_subprocess.STDOUT,
            text=True,
        )

    if not result.exists():
        raise RuntimeError(
            f"Radiant result file was not created: {result}; for more details check {logpath}"
        )

    return result
