from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


class RetailDataReader(ABC):
    @abstractmethod
    def read(self, spark: SparkSession) -> DataFrame:
        raise NotImplementedError

    @staticmethod
    def _standardize_schema(df: DataFrame) -> DataFrame:
        normalized_columns = [column.strip().replace(" ", "") for column in df.columns]
        renamed_df = df.toDF(*normalized_columns)

        return (
            renamed_df.withColumn("InvoiceNo", F.col("InvoiceNo").cast("string"))
            .withColumn("StockCode", F.col("StockCode").cast("string"))
            .withColumn("Description", F.col("Description").cast("string"))
            .withColumn("Quantity", F.col("Quantity").cast("int"))
            .withColumn("InvoiceDate", F.col("InvoiceDate").cast("string"))
            .withColumn("UnitPrice", F.col("UnitPrice").cast("double"))
            .withColumn("CustomerID", F.col("CustomerID").cast("string"))
            .withColumn("Country", F.col("Country").cast("string"))
        )


class CsvRetailReader(RetailDataReader):
    def __init__(self, input_path: Path) -> None:
        self.input_path = input_path

    def read(self, spark: SparkSession) -> DataFrame:
        if not self.input_path.exists():
            raise FileNotFoundError(f"No existe el archivo CSV en {self.input_path}")

        raw_df = (
            spark.read.format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .load(str(self.input_path))
        )
        return self._standardize_schema(raw_df)


def build_reader(input_path: Path) -> RetailDataReader:
    """Devuelve el lector adecuado según la extensión del archivo."""
    if input_path.suffix.lower() == ".csv":
        return CsvRetailReader(input_path)
    raise ValueError(
        f"Formato no soportado: '{input_path.suffix}'. "
        "El dataset se descarga como CSV mediante ucimlrepo."
    )
