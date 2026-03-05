# Conclusiones - Taller 1 ETL con PySpark

- **Repositorio GitHub:** PENDIENTE_AGREGAR_LINK
- **Dataset utilizado:** Online Retail Dataset (UCI)
- **Fecha de ejecución:** PENDIENTE

## Hallazgos clave

1. **Volumen de facturas:** Revisar `results/q1_total_invoices/`.
2. **Clientes únicos:** Revisar `results/q2_unique_customers/`.
3. **Ingreso total:** Revisar `results/q3_total_revenue/`.
4. **Producto más vendido:** Revisar `results/q4_most_sold_product/`.
5. **Cliente top por gasto:** Revisar `results/q5_top_customer_by_spent/`.
6. **Países top fuera de UK:** Revisar `results/q6_top5_countries_excl_uk/`.
7. **Ticket promedio:** Revisar `results/q7_avg_ticket_per_invoice/`.
8. **Estadísticos por factura:** Revisar `results/q8_products_per_invoice_stats/`.
9. **Mes con más ventas:** Revisar `results/q9_best_sales_month/`.
10. **Porcentaje de devoluciones:** Revisar `results/q10_returns_invoice_percentage/`.

## Conclusión general

El pipeline ETL permite limpiar y transformar el dataset, responder preguntas de negocio con agregaciones y agrupaciones de Spark, y exportar resultados reutilizables en CSV para análisis posterior.

## Recomendaciones

- Separar análisis de ventas netas y devoluciones para comparar comportamiento de compra.
- Incorporar validaciones de calidad de datos antes de publicar métricas.
- Programar ejecución periódica del ETL si se integra con datos incrementales.
