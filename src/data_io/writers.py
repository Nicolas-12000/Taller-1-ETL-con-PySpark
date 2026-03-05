from __future__ import annotations

from pathlib import Path
from typing import Dict

from pyspark.sql import DataFrame


class ResultWriter:
    def __init__(self, output_dir: Path) -> None:
        self.output_dir = output_dir
        self.output_dir.mkdir(parents=True, exist_ok=True)

    def write_results(self, result_map: Dict[str, DataFrame]) -> None:
        for result_name, dataframe in result_map.items():
            output_path = self.output_dir / result_name
            (
                dataframe.coalesce(1)
                .write.mode("overwrite")
                .option("header", "true")
                .csv(str(output_path))
            )
