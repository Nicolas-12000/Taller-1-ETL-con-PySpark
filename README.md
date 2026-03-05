# Taller 1 – ETL con PySpark (Online Retail Dataset)

Proyecto para resolver el Taller 1 aplicando un proceso ETL en PySpark sobre el dataset **Online Retail** de UCI.

## Estructura

- `src/data_io/readers.py`: lectura de CSV/Excel (Excel se transforma a CSV intermedio).
- `src/etl/transformations.py`: limpieza y columnas derivadas.
- `src/analysis/queries.py`: respuestas a las 10 preguntas + rankings con ventana.
- `src/data_io/writers.py`: exportación a CSV de cada análisis.
- `src/main.py`: orquestación del pipeline.
- `results/`: salidas CSV (una carpeta por análisis).
- `docs/conclusiones.md`: documento corto de conclusiones.

## Requisitos

- Docker Desktop (recomendado para ejecutar PySpark).
- Python 3.11+ para entorno local.

## Uso con venv (local)

1. Crear y activar entorno virtual:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

2. Instalar dependencias:

```powershell
pip install -r requirements.txt
```

3. Ejecutar pipeline:

```powershell
python src/main.py --input "Online Retail.xlsx" --output results
```

## Uso con Docker (recomendado)

```powershell
docker compose build
docker compose up --abort-on-container-exit
```

Si quieres un archivo distinto:

```powershell
docker compose run --rm pyspark-etl python src/main.py --input "/app/data/raw/Online Retail.xlsx" --output /app/results
```

## Preguntas resueltas

El pipeline genera CSV para:

1. Número total de facturas.
2. Número de clientes únicos.
3. Ingreso total (`Quantity * UnitPrice`).
4. Producto más vendido por cantidad.
5. Cliente con mayor volumen de compra en dinero.
6. Top 5 países que más compran fuera de Reino Unido.
7. Ticket promedio por factura.
8. Mínimo, máximo y promedio de productos por factura.
9. Mes del año con más ventas.
10. Porcentaje de facturas con devoluciones.

## Principios de diseño aplicados

- Responsabilidad única por módulo (lectura, transformación, análisis y salida).
- Dependencias desacopladas con clases especializadas por capa.
- Punto único de orquestación en `main.py`.
- Manejo explícito de errores de entrada y formato.

## Entregables

- Script PySpark: `src/main.py` + módulos.
- Resultados CSV: `results/`.
- Documento corto de conclusiones: `docs/conclusiones.md`.
- Link de repositorio GitHub: agrega tu URL en `docs/conclusiones.md`.
