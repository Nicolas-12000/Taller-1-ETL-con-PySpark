"""
Dataset downloader module.

Responsabilidad única: garantizar que el CSV del dataset esté disponible en
disco, descargándolo a través de `ucimlrepo` solo si todavía no existe.

Principios SOLID aplicados:
- SRP : DatasetDownloader solo se ocupa de garantizar presencia del archivo.
- OCP : Nuevas fuentes se agregan extendiendo AbstractDatasetSource sin tocar
        el código del downloader.
- LSP : Cualquier subclase de AbstractDatasetSource es intercambiable.
- ISP : La interfaz de la fuente expone únicamente lo que el downloader necesita.
- DIP : DatasetDownloader depende de la abstracción, no de un proveedor concreto.
"""
from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from pathlib import Path

import pandas as pd
from ucimlrepo import fetch_ucirepo

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Abstracción de fuente (OCP / DIP)
# ---------------------------------------------------------------------------

class AbstractDatasetSource(ABC):
    """Define cómo obtener los datos y el nombre de archivo de un dataset."""

    @property
    @abstractmethod
    def dataset_id(self) -> int:
        """ID numérico del dataset en el repositorio UCI ML."""

    @property
    @abstractmethod
    def filename(self) -> str:
        """Nombre del archivo CSV que se guardará localmente."""

    def fetch(self) -> pd.DataFrame:
        """
        Descarga el dataset desde UCI y devuelve el DataFrame completo
        (todas las columnas: IDs + features + targets).
        """
        logger.info(
            "Descargando dataset UCI id=%d mediante ucimlrepo …", self.dataset_id
        )
        dataset = fetch_ucirepo(id=self.dataset_id)
        return dataset.data.original


# ---------------------------------------------------------------------------
# Implementación concreta: UCI Online Retail
# ---------------------------------------------------------------------------

class UCIOnlineRetailSource(AbstractDatasetSource):
    """Online Retail Dataset – UCI ML Repository (id=352)."""

    _DATASET_ID = 352
    _FILENAME = "online_retail.csv"

    @property
    def dataset_id(self) -> int:
        return self._DATASET_ID

    @property
    def filename(self) -> str:
        return self._FILENAME


# ---------------------------------------------------------------------------
# Downloader (SRP)
# ---------------------------------------------------------------------------

class DatasetDownloader:
    """
    Garantiza que el archivo del dataset esté disponible en disco.

    Si el archivo ya existe en `destination_dir` no lo descarga de nuevo,
    evitando sobrescrituras innecesarias y tráfico redundante.
    """

    def __init__(self, source: AbstractDatasetSource, destination_dir: Path) -> None:
        self._source = source
        self._destination_dir = destination_dir

    @property
    def local_path(self) -> Path:
        """Ruta completa donde quedará (o ya está) el archivo."""
        return self._destination_dir / self._source.filename

    def ensure_available(self) -> Path:
        """
        Devuelve la ruta local del dataset, descargándolo solo si no existe.

        Returns
        -------
        Path
            Ruta al archivo CSV local listo para leer con Spark.

        Raises
        ------
        Exception
            Cualquier error propagado por `ucimlrepo` o al escribir en disco.
        """
        if self.local_path.exists():
            logger.info(
                "Dataset ya disponible en '%s' — se omite la descarga.",
                self.local_path,
            )
            return self.local_path

        self._destination_dir.mkdir(parents=True, exist_ok=True)

        df = self._source.fetch()
        df.to_csv(self.local_path, index=False, encoding="utf-8")

        logger.info("Dataset guardado en '%s'.", self.local_path)
        return self.local_path


# ---------------------------------------------------------------------------
# Factory de conveniencia
# ---------------------------------------------------------------------------

def build_default_downloader(raw_data_dir: Path) -> DatasetDownloader:
    """Crea un DatasetDownloader preconfigurado con la fuente UCI."""
    return DatasetDownloader(
        source=UCIOnlineRetailSource(),
        destination_dir=raw_data_dir,
    )
