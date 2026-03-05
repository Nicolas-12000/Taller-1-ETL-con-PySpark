from __future__ import annotations

import argparse
import logging
from pathlib import Path

from pyspark.sql import SparkSession

from analysis.queries import RetailAnalyzer
from config import PipelineConfig
from data_io.downloader import build_default_downloader
from data_io.readers import build_reader
from data_io.writers import ResultWriter
from etl.transformations import RetailTransformer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Taller 1 - ETL con PySpark (Online Retail)")
    parser.add_argument("--input", type=str, default=None, help="Ruta a un CSV alternativo (omite la descarga automática)")
    parser.add_argument("--output", type=str, default=None, help="Carpeta de salida para CSV de resultados")
    return parser.parse_args()


def build_config(args: argparse.Namespace) -> PipelineConfig:
    project_root = Path(__file__).resolve().parents[1]
    default_config = PipelineConfig.default(project_root)

    input_path = Path(args.input).resolve() if args.input else default_config.input_path
    output_dir = Path(args.output).resolve() if args.output else default_config.output_dir

    return PipelineConfig(
        project_root=default_config.project_root,
        input_path=input_path,
        output_dir=output_dir,
        app_name=default_config.app_name,
    )


def create_spark_session(app_name: str) -> SparkSession:
    import os
    # Si SPARK_MASTER está definido (ej: spark://localhost:7077) usa el clúster Docker;
    # si no, corre en modo local (útil para desarrollo sin Docker).
    master = os.environ.get("SPARK_MASTER", "local[*]")
    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def ensure_dataset(config: PipelineConfig) -> None:
    """
    Garantiza que el dataset esté en disco antes de iniciar el pipeline.

    - Si el CSV ya existe en data/raw/ no hace nada.
    - Si no existe, lo descarga vía ucimlrepo y lo guarda como CSV.
    - Si se pasó --input con otra ruta, no interviene.
    """
    canonical_raw = config.project_root / "data" / "raw" / "online_retail.csv"
    if config.input_path.resolve() == canonical_raw.resolve():
        downloader = build_default_downloader(config.raw_data_dir)
        downloader.ensure_available()


def run_pipeline(config: PipelineConfig) -> None:
    ensure_dataset(config)

    if not config.input_path.exists():
        raise FileNotFoundError(
            f"No se encontró el dataset en: {config.input_path}. "
            "Pásalo con --input o ubícalo en la raíz del proyecto."
        )

    spark = create_spark_session(config.app_name)
    try:
        reader = build_reader(config.input_path)
        raw_df = reader.read(spark)

        transformed_df = RetailTransformer.clean(raw_df)

        analyzer = RetailAnalyzer()
        results = analyzer.run_all(transformed_df)

        writer = ResultWriter(config.output_dir)
        writer.write_results(results)
    finally:
        spark.stop()


def main() -> None:
    args = parse_args()
    config = build_config(args)
    run_pipeline(config)
    print(f"ETL completado. Resultados en: {config.output_dir}")


if __name__ == "__main__":
    main()
