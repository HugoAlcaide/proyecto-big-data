# Iberian Cloud Logistics — Arquitectura Medallion Polyglot en Microsoft Fabric

Proyecto Final de Big Data · **Caso Práctico Medallion Polyglot (PySpark + Scala `Dataset[T]`)**

**Autor:** Hugo Alcaide Martínez · **Máster:** Máster en Big Data e IA · **Fecha de entrega:** 04/12/2026

Pipeline de extremo a extremo **Bronze → Silver → Gold** sobre **Delta Lake** que ingiere JSON con problemas de calidad, los limpia con **Scala fuertemente tipado**, construye **3 datamarts** con **PySpark**, responde a 4 preguntas de negocio con **Spark SQL** y los sirve a **Power BI**.

---

## 1. Por qué Microsoft Fabric y no Azure Databricks

El enunciado original pide un clúster de Azure Databricks de **1 Driver + 2 Workers**. La suscripción *Azure for Students* tiene una cuota de **4 vCPU**, que no basta para 3 máquinas virtuales. Por eso el proyecto se ejecuta en un **Lakehouse de Microsoft Fabric (Trial)**, que ofrece Spark distribuido gestionado (Driver + Executors) sobre Delta Lake sin consumir esa cuota.

| Databricks (enunciado) | Microsoft Fabric (este repositorio) |
|---|---|
| `%python` / `%scala` / `%sql` | Python por defecto (PySpark) / `%%spark` (Scala) / `%%sql` |
| `dbutils.fs` | `notebookutils.fs` |
| `dbfs:/tmp/iberian_logistics_polyglot/...` | `Files/landing_json/...` del Lakehouse predeterminado |
| `hive_metastore.iberian_logistics_db` + rutas externas | Tablas Delta **gestionadas** del Lakehouse (`saveAsTable("tabla")`) |
| Clúster 1 Driver + 2 Workers | Spark Pool de Fabric (Driver + Executors) |
| Conector Databricks en Power BI | **SQL Analytics Endpoint** del Lakehouse |

La lógica de negocio, los datos generados (`random.seed(42)`) y las reglas de calidad son las mismas que en el enunciado.

---

## 2. Arquitectura

```mermaid
flowchart LR
    A["Landing Zone<br/>Files/landing_json<br/>raw_customers.json<br/>raw_orders_shipments.json"] -->|PySpark<br/>+ _ingestion_timestamp, _source_file| B["BRONZE (Delta)<br/>bronze_customers<br/>bronze_orders_shipments"]
    B -->|"Scala Dataset[T]<br/>SilverRules + joinWith"| C["SILVER (Delta)<br/>silver_customers<br/>silver_orders_shipments"]
    C -->|PySpark agregaciones| D["GOLD (Delta)<br/>gold_dm_sales_performance<br/>gold_dm_logistics_sla<br/>gold_dm_customer_360_rfm"]
    D -->|Spark SQL + OPTIMIZE ZORDER| E["4 preguntas de negocio"]
    D -->|Modelo semántico Direct Lake| F["Power BI<br/>Dashboard de 3 páginas"]
```

| Capa | Lenguaje | Tablas | Qué hace |
|---|---|---|---|
| Bronze | PySpark | `bronze_customers`, `bronze_orders_shipments` | Ingesta raw del JSON + columnas de auditoría, `repartition(4)` |
| Silver | Scala `Dataset[T]` | `silver_customers`, `silver_orders_shipments` | Validación, normalización, deduplicado, imputación, integridad referencial (`joinWith`) |
| Gold | PySpark | `gold_dm_sales_performance`, `gold_dm_logistics_sla`, `gold_dm_customer_360_rfm` | Datamarts de ventas, SLA logístico y Customer 360 / RFM |
| Consumo | Spark SQL / Power BI | — | 4 preguntas de negocio, `OPTIMIZE ... ZORDER BY`, dashboard |

---

## 3. Estructura del repositorio

```
.
├── notebooks/
│   └── Iberian_Logistics_Medallion_Fabric.ipynb   # Notebook completo listo para importar en Fabric
├── powerbi/                                       # Aquí va el .pbix del dashboard
├── docs/
│   ├── guia_powerbi_y_capturas.md                 # Checklist de capturas y diseño del dashboard
│   └── evidencias/                                # Capturas de Fabric, Spark UI y Power BI
├── .gitignore
└── README.md
```

---

## 4. Cómo ejecutarlo

1. **Workspace:** en [app.fabric.microsoft.com](https://app.fabric.microsoft.com) activa la prueba de Fabric y crea un workspace con capacidad *Trial*.
2. **Lakehouse:** *New item → Lakehouse* → p. ej. `lh_iberian_logistics`.
3. **Importar el notebook:** en el workspace, *Import → Notebook → From this computer* → `notebooks/Iberian_Logistics_Medallion_Fabric.ipynb`.
4. **Adjuntar el Lakehouse:** abre el notebook → panel *Explorer* → *Add lakehouse* → selecciona `lh_iberian_logistics` (queda como **predeterminado**).
5. **Ejecutar:** *Run all*. La primera celda arranca la sesión Spark (≈ 1–3 min). Al acabar, la última celda imprime el resumen y lo guarda en `Files/evidencias/resumen_resultados.txt`.
6. **Power BI:** sigue [docs/guia_powerbi_y_capturas.md](docs/guia_powerbi_y_capturas.md).

> El notebook es **idempotente**: el Paso 0.1 borra la Landing Zone y las 7 tablas, así que se puede relanzar entero sin errores.

**Opcional, para forzar la topología "1 Driver + 2 Workers":** en *Workspace settings → Data Engineering/Science → Spark settings* crea un pool personalizado con nodos *Small/Medium*, autoescalado de 1 a 3 nodos y asignación dinámica de executors desactivada (2 executors), y selecciónalo como pool por defecto del workspace antes de ejecutar.

---

## 5. Reglas de calidad aplicadas (Silver)

| Entidad | Regla | Tratamiento |
|---|---|---|
| Clientes | `customer_id` nulo o vacío | Se descarta |
| Clientes | Edad fuera de `[18, 100]` (`-10`, `999`) | Se descarta |
| Clientes | Duplicados de `customer_id` | `dropDuplicates("customer_id")` |
| Clientes | `segment` sucio (`" vip "`, `Básico`, `basico`, nulo…) | Normalizado a `VIP` / `BASICO` / `ESTANDAR` (nulo → `ESTANDAR`) |
| Clientes | Email sin `@` | El cliente se conserva con `email = NULL` |
| Pedidos | `order_id` / `customer_id` nulos | Se descarta |
| Pedidos | `quantity <= 0` o `unit_price <= 0` | Se descarta |
| Pedidos | Duplicados de `order_id` | `dropDuplicates("order_id")` |
| Pedidos | `actual_delivery_days` nulo | Se imputa con `promised_delivery_days` |
| Pedidos | `delivery_status = "delivered "` | Normalizado a `DELIVERED` |
| Pedidos | Cliente inexistente o descartado | Eliminado con `joinWith` (inner) contra `silver_customers` |

Métricas derivadas: `gross_amount = quantity × unit_price`, `total_order_value = gross_amount + shipping_cost`, `delay_days = actual − promised` (negativo = entrega anticipada) e `is_on_time = actual ≤ promised`.

**Segmentación RFM** (`gold_dm_customer_360_rfm`): fecha de corte = último pedido del dataset; umbrales por percentiles de la cartera.
- **Champion:** recencia ≤ 60 días, frecuencia ≥ P50 y LTV ≥ P75
- **At Risk / Churn:** recencia > 90 días
- **Loyal High-Value:** frecuencia ≥ P50 y LTV ≥ P50
- **Regular:** resto

---

## 6. Resultados

> Valores tomados de la celda final del notebook (*RESUMEN DE RESULTADOS*), guardada en [`docs/evidencias/resumen_resultados.txt`](docs/evidencias/resumen_resultados.txt). Ejecución del 04/12/2026.

### 6.1 Entorno de ejecución

| Parámetro | Valor |
|---|---|
| Runtime de Fabric / versión de Spark | Runtime 2.0 · Spark 4.1 (`4.1.1.5.5.20261008.1`) · Delta 4.2 |
| `sc.defaultParallelism` | 8 cores totales en executors |
| `spark.sql.shuffle.partitions` | 200 |
| Nº de executors / hosts distintos en `df_executors` | Spark UI: driver + 2 executors de 8 cores en 2 VMs distintas (`vm-46c52753`, `vm-68f91104`; el executor 1 figura como *Dead* a las 22:04 y lo sustituye el executor 2). El test del Paso 0.2 repartió sus 8 particiones (1.250 registros cada una) en 1 host: `vm-46c52753` |

![Spark UI - Executors](docs/evidencias/01_spark_ui_executors.png)

![Paso 0.2 - paralelismo](docs/evidencias/02_paso02_paralelismo.png)

### 6.2 Calidad de datos: Bronze vs Silver

| Métrica | Bronze | Silver |
|---|---:|---:|
| Clientes (filas) | 167 | 134 |
| customer_id nulo | 5 | 0 |
| Edad fuera de [18, 100] | 18 | 0 |
| Email sin `@` | 12 | 7 (email a NULL) |
| Duplicados customer_id | 12 | 0 |
| Pedidos (filas) | 853 | 609 |
| customer_id nulo (pedidos) | 52 | 0 |
| quantity ≤ 0 | 53 | 0 |
| unit_price ≤ 0 | 42 | 0 |
| actual_delivery_days nulo | 26 | 0 |
| Duplicados order_id | 53 | 0 |
| Pedidos huérfanos | 52 | 0 |

Variantes de `segment`: 7 en Bronze → 3 en Silver (`VIP`, `ESTANDAR`, `BASICO`); valores de `delivery_status`: 5 → 4.

![Auditoría Bronze](docs/evidencias/05_auditoria_bronze.png)

![Embudo Bronze → Silver (Scala)](docs/evidencias/06_embudo_silver_scala.png)

![Datamarts Gold](docs/evidencias/06b_gold_datamarts.png)

### 6.3 Preguntas de negocio

**P1. Top 5 Ciudad + Categoría por facturación y ticket medio**

| # | Ciudad | Categoría | Facturación | Pedidos | Ticket medio |
|---|---|---|---:|---:|---:|
| 1 | Bilbao | Moda | 33.259,08 € | 22 | 1.511,78 € |
| 2 | Zaragoza | Electrónica | 33.002,19 € | 18 | 1.833,46 € |
| 3 | Barcelona | Electrónica | 32.312,99 € | 17 | 1.900,76 € |
| 4 | Bilbao | Alimentación | 31.508,37 € | 19 | 1.658,34 € |
| 5 | Bilbao | Deportes | 27.769,53 € | 20 | 1.388,48 € |

![P1](docs/evidencias/09a_preguntas_sql.png)

**P2. Carrier con peor % SLA On-Time (envíos DELIVERED)**

| Carrier | Envíos | % On-Time | Retraso medio (días) |
|---|---:|---:|---:|
| **TransNorte** | 82 | **57,32 %** | +0,93 |
| RápidoSur | 62 | 62,90 % | +0,39 |
| EcoLogix | 56 | 64,29 % | +0,84 |
| ExpressIberia | 59 | 66,10 % | +0,68 |

Conclusión: **TransNorte** es el peor operador (57,32 % on-time y el mayor retraso medio, +0,93 días), además del que más envíos entregados mueve (82). Ningún carrier llega al 70 % de cumplimiento.

![P2](docs/evidencias/09b_preguntas_sql.png)

**P3. Clientes y LTV por `rfm_tier`**

| rfm_tier | Clientes | LTV acumulado | % del LTV |
|---|---:|---:|---:|
| Champion | 24 | 226.608,17 € | 35,55 % |
| Loyal High-Value | 29 | 192.999,12 € | 30,28 % |
| Regular | 41 | 110.284,84 € | 17,30 % |
| At Risk / Churn | 35 | 107.494,77 € | 16,86 % |

![P3](docs/evidencias/09c_preguntas_sql.png)

**P4. % de registros descartados de Bronze a Silver**

| Entidad | Bronze | Silver | Descartados | % |
|---|---:|---:|---:|---:|
| Pedidos | 853 | 609 | 244 | 28,60 % |
| Clientes | 167 | 134 | 33 | 19,76 % |

![P4](docs/evidencias/09d_preguntas_sql.png)

**Optimización Delta:** las 3 tablas Gold (361, 110 y 129 filas) quedan en 1 fichero Parquet cada una tras `OPTIMIZE ... ZORDER BY`.

![OPTIMIZE + DESCRIBE HISTORY](docs/evidencias/09e_optimize_zorder.png)

![Resumen final](docs/evidencias/09f_resumen_final.png)

### 6.4 Dashboard Power BI

| Página | Captura |
|---|---|
| 1. Comercial / Ventas | ![](docs/evidencias/10_pbi_ventas.png) |
| 2. Operaciones / SLA | ![](docs/evidencias/11_pbi_sla.png) |
| 3. Fidelización / RFM | ![](docs/evidencias/12_pbi_rfm.png) |

Informe `Dashboard_Iberian_Logistics` creado en Power BI (servicio de Fabric) sobre el modelo semántico **Direct Lake** `sm_iberian_logistics_gold`, que solo incluye las 3 tablas Gold (`gold_dm_sales_performance`, `gold_dm_logistics_sla`, `gold_dm_customer_360_rfm`) y medidas DAX propias (Facturación, Pedidos, Ticket Medio, Envíos, % SLA On-Time ponderado, Retraso Medio, Coste Medio Envío, Clientes, LTV Total, Recencia Media…).

> Al estar el modelo en modo Direct Lake, Fabric no permite descargar el `.pbix` con datos: `powerbi/Dashboard_Iberian_Logistics.pbix` es la copia con **conexión dinámica** al modelo semántico (requiere acceso al área de trabajo). Para consulta offline se incluye la exportación `powerbi/Dashboard_Iberian_Logistics.pdf`.

---

## 7. Entregables

- [x] Notebook completo: `notebooks/Iberian_Logistics_Medallion_Fabric.ipynb`
- [x] Notebook **ejecutado** exportado desde Fabric (con salidas) en `notebooks/`
- [x] Capturas de evidencia en `docs/evidencias/`
- [x] Dashboard Power BI: `powerbi/Dashboard_Iberian_Logistics.pbix` (conexión dinámica) + `powerbi/Dashboard_Iberian_Logistics.pdf`
- [x] Informe Ejecutivo (PDF): [`docs/Informe_Ejecutivo_Iberian_Logistics.pdf`](docs/Informe_Ejecutivo_Iberian_Logistics.pdf)

## 8. Stack

Microsoft Fabric (Lakehouse, Runtime 2.0 · Spark 4.1 · Scala 2.13 · Delta Lake 4.2) · PySpark · Scala Datasets · Spark SQL · Power BI (modelo semántico Direct Lake)
