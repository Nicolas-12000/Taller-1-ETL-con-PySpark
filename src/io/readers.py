from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path

import pandas as pd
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


class ExcelRetailReader(RetailDataReader):
    def __init__(self, input_path: Path, temp_csv_path: Path, sheet_name: str) -> None:
        self.input_path = input_path
        self.temp_csv_path = temp_csv_path
        self.sheet_name = sheet_name

    def read(self, spark: SparkSession) -> DataFrame:
        if not self.input_path.exists():
            raise FileNotFoundError(f"No existe el archivo Excel en {self.input_path}")

        self.temp_csv_path.parent.mkdir(parents=True, exist_ok=True)
        pandas_df = pd.read_excel(self.input_path, sheet_name=self.sheet_name)
        pandas_df.to_csv(self.temp_csv_path, index=False, encoding="utf-8")

        raw_df = (
            spark.read.format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .load(str(self.temp_csv_path))
        )
        return self._standardize_schema(raw_df)


def build_reader(input_path: Path, temp_csv_path: Path, sheet_name: str) -> RetailDataReader:
    extension = input_path.suffix.lower()
    if extension == ".csv":
        return CsvRetailReader(input_path)
    if extension in {".xls", ".xlsx"}:
        return ExcelRetailReader(input_path, temp_csv_path, sheet_name)
    raise ValueError(f"Formato no soportado: {extension}. Usa CSV o Excel.")
