# Guía rápida: capturas de evidencia y dashboard Power BI

Guarda cada captura en `docs/evidencias/` con el nombre indicado (así el README las enlaza solo).

---

## A. Capturas en Microsoft Fabric

| ✔ | Archivo | Dónde sacarla | Qué debe verse |
|---|---|---|---|
| ☐ | `00_workspace_lakehouse.png` | Workspace → vista de elementos | El workspace (Trial) con el Lakehouse y el notebook |
| ☐ | `01_spark_ui_executors.png` | Bajo la celda **PASO 0.2** → *Spark jobs* → **Spark UI** → pestaña **Executors** (o *Monitor* → tu notebook → aplicación Spark → *Spark history server*) | Fila **driver** + los **executors** activos, con cores y tareas completadas |
| ☐ | `02_paso02_paralelismo.png` | Salida de la celda **PASO 0.2** | `sc.defaultParallelism` y la tabla `df_executors` con varios `worker_hostname` / `worker_ip` |
| ☐ | `03_spark_ui_jobs_stages.png` | Spark UI → **Jobs** o **Stages** tras el Ejercicio 1 | Las 4 tareas del `repartition(4)` repartidas entre executors |
| ☐ | `04_monitor_run.png` | **Monitor** (menú izquierdo) → ejecución del notebook | Estado *Succeeded*, duración y recursos asignados |
| ☐ | `05_auditoria_bronze.png` | Salida del **Ejercicio 2** | Tabla de reglas de calidad con filas afectadas |
| ☐ | `06_embudo_silver_scala.png` | Salida de la celda Scala **3.2** | Embudo Bronze → Silver, huérfanos del `joinWith`, segmentos y estados normalizados |
| ☐ | `07_lakehouse_tablas.png` | Lakehouse → carpeta **Tables** | Las 7 tablas Delta (bronze_*, silver_*, gold_*) |
| ☐ | `08_lakehouse_files.png` | Lakehouse → **Files** → `landing_json` | Los 2 JSON de origen (+ `evidencias/resumen_resultados.txt`) |
| ☐ | `09a…09d_preguntas_sql.png` | Salidas de las 4 celdas `%%sql` | Resultado de cada pregunta de negocio |
| ☐ | `09e_optimize_zorder.png` | Celdas OPTIMIZE + `DESCRIBE HISTORY` | Operación `OPTIMIZE` con `zOrderBy` y métricas de ficheros compactados |
| ☐ | `09f_resumen_final.png` | Última celda del notebook | Resumen en texto completo |
| ☐ | `09g_sql_endpoint.png` | Lakehouse → selector superior derecho → **SQL analytics endpoint** | Las 3 tablas gold visibles y consultables con T-SQL |

> Para sacar el `.ipynb` con salidas: notebook → *Edit* (o pestaña *Home*) → **Export → Notebook (.ipynb)**, y sustitúyelo en `notebooks/`.

---

## B. Conectar Power BI Desktop al SQL Analytics Endpoint

1. Lakehouse → **SQL analytics endpoint** → ⚙ *Settings* (o *Copy SQL connection string*) → copia el **servidor** (`xxxx.datawarehouse.fabric.microsoft.com`).
2. Power BI Desktop → **Obtener datos** → **Microsoft Fabric → Lakehouses** (elige el Lakehouse → *Connect* → *SQL endpoint*), **o** *SQL Server* pegando el servidor y como base de datos el nombre del Lakehouse.
3. Autenticación: **Cuenta Microsoft** (la del Trial de Fabric). Modo: **Importar**.
4. Selecciona `gold_dm_sales_performance`, `gold_dm_logistics_sla` y `gold_dm_customer_360_rfm` → **Cargar**.
5. No hace falta relacionar las tablas (cada página usa su datamart). Opcional: una tabla de ciudades para un segmentador común.
6. Captura `10_pbi_conexion_endpoint.png` del navegador de Power BI mostrando las 3 tablas.

**Medidas DAX recomendadas**

```DAX
Facturación = SUM(gold_dm_sales_performance[total_billed_amount])
Pedidos = SUM(gold_dm_sales_performance[total_orders])
Ticket Medio = DIVIDE([Facturación], [Pedidos])
Envíos = SUM(gold_dm_logistics_sla[total_shipments])
% SLA On-Time = DIVIDE(SUMX(gold_dm_logistics_sla, gold_dm_logistics_sla[sla_on_time_pct] * gold_dm_logistics_sla[total_shipments]), [Envíos]) / 100
Retraso Medio = DIVIDE(SUMX(gold_dm_logistics_sla, gold_dm_logistics_sla[avg_delay_days] * gold_dm_logistics_sla[total_shipments]), [Envíos])
Clientes = COUNTROWS(gold_dm_customer_360_rfm)
LTV Total = SUM(gold_dm_customer_360_rfm[monetary_ltv])
```

(`% SLA On-Time` en formato porcentaje; las medias ponderadas evitan el error de promediar porcentajes de grupos con distinto tamaño.)

---

## C. Dashboard de 3 páginas

### Página 1 — Comercial / Ventas (`gold_dm_sales_performance`) → `10_pbi_ventas.png`
- **Tarjetas KPI:** Facturación, Pedidos, Unidades vendidas (`total_units_sold`), Ticket Medio.
- **Gráfico de líneas:** Facturación por `year_month`.
- **Barras horizontales:** Top ciudad + categoría por Facturación (responde a la **P1**; filtro Top N = 5).
- **Matriz / mapa de calor:** `city` × `product_category` con Facturación.
- **Columnas apiladas:** Facturación por `segment` (VIP / ESTANDAR / BASICO).
- **Segmentadores:** `year_month`, `city`, `segment`.

### Página 2 — Operaciones / SLA logístico (`gold_dm_logistics_sla`) → `11_pbi_sla.png`
- **Tarjetas KPI:** Envíos, % SLA On-Time, Retraso Medio, coste medio de envío.
- **Barras:** % SLA On-Time por `carrier`, ordenado ascendente y filtrado a `delivery_status = DELIVERED` (responde a la **P2**; resalta el peor).
- **Columnas agrupadas:** días prometidos vs reales (`avg_promised_days` / `avg_actual_days`) por carrier.
- **Matriz:** `carrier` × `city` con % SLA y formato condicional (rojo < 60 %).
- **Anillo:** Envíos por `delivery_status`.
- **Segmentadores:** `delivery_status`, `city`.

### Página 3 — Fidelización / RFM (`gold_dm_customer_360_rfm`) → `12_pbi_rfm.png`
- **Tarjetas KPI:** Clientes, LTV Total, ticket medio (`avg_ticket`), recencia media.
- **Barras / anillo:** Clientes y LTV por `rfm_tier` (responde a la **P3**).
- **Dispersión:** `frequency_orders` (X) vs `monetary_ltv` (Y), color por `rfm_tier`, tamaño por `avg_ticket`.
- **Tabla:** clientes *At Risk / Churn* con mayor LTV (`full_name`, `city`, `monetary_ltv`, `recency_days`, `last_order_date`): lista de acción para retención.
- **Barras:** `customer_on_time_experience_pct` medio por `rfm_tier` (¿la mala experiencia logística empuja al churn?).
- **Segmentadores:** `city`, `segment`.

La **P4** (% descartado Bronze → Silver) no está en Gold: muéstrala en el informe con la captura `09a…09d` o añade una tarjeta de texto en la portada del dashboard.

Guarda el archivo como `powerbi/Iberian_Logistics_Dashboard.pbix`.
