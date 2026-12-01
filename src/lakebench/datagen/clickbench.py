import logging
import posixpath
from typing import Optional

logger = logging.getLogger(__name__)


class ClickBenchDataGenerator:
    def __init__(self, target_mount_folder_uri: str = None, partitioned_files: bool = True):
        """
        Initialize the ClickBench data generator. Technically, this just downloads the ClickBench data from the ClickHouse datasets repository.

        :param partitioned_files: If True, the downloaded data will be 100 partitioned files, otherwise it is one massive file. Use partitioned files for better download performance.
        """
        self.target_mount_folder_path = target_mount_folder_uri
        self.partitioned_files = partitioned_files

    def run(self):
        """
        Download ClickBench Parquet files to the target folder.

        This method fetches data from the ClickHouse datasets repository and writes
        it to `self.target_mount_folder_path`. If `self.partitioned_files` is True,
        it will download 100 partitioned files using multithreading (hits_0.parquet … hits_99.parquet);
        otherwise it downloads a single file (hits.parquet).

        Notes
        -----
        - Use self.partitioned_files = True for better download performance.
        - Both the partitioned and non-partition parquet data is made up of ~ 180MB row groups so it should
        have little impact on performance for most systems.
        """

        if self.partitioned_files:
            from concurrent.futures import ThreadPoolExecutor

            with ThreadPoolExecutor() as executor:
                executor.map(self.__download_parquet, range(100))
        else:
            self.__download_parquet(None)

    def dataset_manifest(self, include_row_counts: bool = True):
        """
        Describes the downloaded ``hits`` table as a `lakebench.dataset.DatasetManifest` (read-only).

        The target folder is the ``hits`` table folder; the manifest location is its parent.
        ClickBench is one fixed dataset, so the generation scale is ``None``.
        """
        import dataclasses
        import os

        from ..dataset.manifest import GeneratorInfo, build_manifest, table_entry

        source_folder = "athena_partitioned" if self.partitioned_files else "athena"
        generator = GeneratorInfo(
            name="clickbench-download",
            source=f"https://datasets.clickhouse.com/hits_compatible/{source_folder}/",
            identity_parameters={"source_folder": source_folder},
        )
        if self.target_mount_folder_path is None:
            raise ValueError("dataset_manifest() needs the generator's target_mount_folder_uri (the hits folder).")
        target = os.fspath(self.target_mount_folder_path)
        manifest = build_manifest("clickbench", None, generation_scale=None, format="parquet", generator=generator)
        hits = table_entry("clickbench", "hits", target, "parquet", include_row_counts)
        return dataclasses.replace(manifest, tables=(hits,), location=os.path.dirname(target.rstrip("/\\")))

    def __download_parquet(self, file_index: Optional[int] = None):
        file_name = f"hits_{file_index}.parquet" if file_index is not None else "hits.parquet"
        source_folder = "athena_partitioned" if file_index is not None else "athena"

        import urllib.request

        url = f"https://datasets.clickhouse.com/hits_compatible/{source_folder}/{file_name}"
        local_path = posixpath.join(self.target_mount_folder_path, file_name)

        headers = {"User-Agent": "Mozilla/5.0"}
        req = urllib.request.Request(url, headers=headers)

        try:
            with urllib.request.urlopen(req) as response, open(local_path, "wb") as out_file:
                out_file.write(response.read())
            logger.info("Downloaded %s", file_name)
        except Exception as e:
            logger.error("Failed to download %s: %s", file_name, e)
