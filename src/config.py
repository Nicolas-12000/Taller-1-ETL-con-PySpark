from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class PipelineConfig:
    project_root: Path
    input_path: Path
    output_dir: Path
    app_name: str = "Taller1ETLPySpark"

    @property
    def raw_data_dir(self) -> Path:
        """Directorio donde el downloader guarda el CSV descargado."""
        return self.project_root / "data" / "raw"

    @staticmethod
    def default(project_root: Path) -> "PipelineConfig":
        root = project_root.resolve()
        # Ruta canónica: ucimlrepo descarga y guarda el CSV aquí.
        return PipelineConfig(
            project_root=root,
            input_path=root / "data" / "raw" / "online_retail.csv",
            output_dir=root / "results",
        )
