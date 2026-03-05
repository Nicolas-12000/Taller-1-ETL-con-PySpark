from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class RetailTransformer:
    @staticmethod
    def clean(df: DataFrame) -> DataFrame:
        return (
            df.dropna(
                subset=[
                    "InvoiceNo",
                    "StockCode",
                    "Description",
                    "Quantity",
                    "InvoiceDate",
                    "UnitPrice",
                    "Country",
                ]
            )
            .withColumn("InvoiceDateTS", F.to_timestamp(F.col("InvoiceDate"), "M/d/yyyy H:mm"))
            .withColumn("Revenue", F.round(F.col("Quantity") * F.col("UnitPrice"), 2))
            .withColumn("InvoiceMonth", F.date_format(F.col("InvoiceDateTS"), "yyyy-MM"))
            .filter(F.col("InvoiceDateTS").isNotNull())
            .filter(F.col("UnitPrice") >= 0)
        )

    @staticmethod
    def positive_sales(df: DataFrame) -> DataFrame:
        return df.filter(F.col("Quantity") > 0)
