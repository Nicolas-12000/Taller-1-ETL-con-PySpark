from __future__ import annotations

from typing import Dict

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


class RetailAnalyzer:
    def run_all(self, df: DataFrame) -> Dict[str, DataFrame]:
        positive_df = df.filter(F.col("Quantity") > 0)

        total_invoices = df.select(F.countDistinct("InvoiceNo").alias("total_invoices"))

        unique_customers = df.filter(F.col("CustomerID").isNotNull()).select(
            F.countDistinct("CustomerID").alias("unique_customers")
        )

        total_revenue = df.select(F.round(F.sum("Revenue"), 2).alias("total_revenue"))

        products_by_qty = (
            positive_df.groupBy("StockCode", "Description")
            .agg(F.sum("Quantity").alias("total_quantity"))
            .orderBy(F.desc("total_quantity"))
        )
        most_sold_product = products_by_qty.limit(1)

        customer_country = df.filter(F.col("CustomerID").isNotNull()).groupBy("CustomerID").agg(
            F.first("Country", ignorenulls=True).alias("Country")
        )

        customer_volume = (
            df.filter(F.col("CustomerID").isNotNull())
            .groupBy("CustomerID")
            .agg(F.round(F.sum("Revenue"), 2).alias("total_spent"))
        )

        customer_volume_joined = customer_volume.join(customer_country, on="CustomerID", how="left")

        top_customer = customer_volume_joined.orderBy(F.desc("total_spent")).limit(1)

        countries_outside_uk = (
            positive_df.filter(F.col("Country") != "United Kingdom")
            .groupBy("Country")
            .agg(
                F.round(F.sum("Revenue"), 2).alias("total_revenue"),
                F.sum("Quantity").alias("total_quantity"),
            )
            .orderBy(F.desc("total_revenue"))
            .limit(5)
        )

        ticket_per_invoice = df.groupBy("InvoiceNo").agg(F.round(F.sum("Revenue"), 2).alias("ticket_total"))
        avg_ticket = ticket_per_invoice.select(F.round(F.avg("ticket_total"), 2).alias("avg_ticket"))

        products_per_invoice = positive_df.groupBy("InvoiceNo").agg(
            F.sum("Quantity").alias("products_per_invoice")
        )
        products_stats = products_per_invoice.agg(
            F.min("products_per_invoice").alias("min_products_per_invoice"),
            F.max("products_per_invoice").alias("max_products_per_invoice"),
            F.round(F.avg("products_per_invoice"), 2).alias("avg_products_per_invoice"),
        )

        monthly_sales = (
            positive_df.groupBy("InvoiceMonth")
            .agg(F.round(F.sum("Revenue"), 2).alias("monthly_revenue"))
            .orderBy(F.desc("monthly_revenue"))
        )
        best_month = monthly_sales.limit(1)

        invoices_with_returns = df.filter(F.col("Quantity") < 0).select("InvoiceNo").distinct()
        total_invoice_count = df.select("InvoiceNo").distinct().count()
        returns_count = invoices_with_returns.count()

        returns_pct = (
            0.0
            if total_invoice_count == 0
            else round((returns_count / total_invoice_count) * 100, 2)
        )
        return_invoices_percentage = df.sparkSession.createDataFrame(
            [(total_invoice_count, returns_count, returns_pct)],
            ["total_invoices", "invoices_with_returns", "returns_invoice_pct"],
        )

        product_rank_window = Window.orderBy(F.desc("total_quantity"))
        customer_rank_window = Window.orderBy(F.desc("total_spent"))

        product_ranking = products_by_qty.withColumn("rank", F.row_number().over(product_rank_window))
        customer_ranking = customer_volume_joined.withColumn(
            "rank", F.row_number().over(customer_rank_window)
        ).orderBy("rank")

        return {
            "q1_total_invoices": total_invoices,
            "q2_unique_customers": unique_customers,
            "q3_total_revenue": total_revenue,
            "q4_most_sold_product": most_sold_product,
            "q5_top_customer_by_spent": top_customer,
            "q6_top5_countries_excl_uk": countries_outside_uk,
            "q7_avg_ticket_per_invoice": avg_ticket,
            "q8_products_per_invoice_stats": products_stats,
            "q9_best_sales_month": best_month,
            "q10_returns_invoice_percentage": return_invoices_percentage,
            "extra_product_ranking": product_ranking,
            "extra_customer_ranking": customer_ranking,
            "support_invoice_ticket_totals": ticket_per_invoice,
            "support_monthly_sales": monthly_sales,
        }
