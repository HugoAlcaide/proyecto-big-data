# Iberian Cloud Logistics — Arquitectura Medallion Polyglot en Microsoft Fabric

Proyecto Final de Big Data · **Caso Práctico Medallion Polyglot (PySpark + Scala `Dataset[T]`)**
**Autor/a:** _[Tu nombre completo]_ · **Máster:** _[Nombre del máster]_ · **Fecha de entrega:** _[dd/mm/aaaa]_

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
    D -->|SQL Analytics Endpoint| F["Power BI Desktop<br/>Dashboard de 3 páginas"]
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

> ⏳ **PENDIENTE DE EJECUCIÓN:** rellena estas tablas con la salida de la celda final del notebook (*RESUMEN DE RESULTADOS*) o con `Files/evidencias/resumen_resultados.txt`.

### 6.1 Entorno de ejecución

| Parámetro | Valor |
|---|---|
| Runtime de Fabric / versión de Spark | ⏳ |
| `sc.defaultParallelism` | ⏳ |
| `spark.sql.shuffle.partitions` | ⏳ |
| Nº de executors / hosts distintos en `df_executors` | ⏳ |

<!-- PENDIENTE: descomentar cuando exista la captura
![Spark UI - Executors](docs/evidencias/01_spark_ui_executors.png)
-->
⏳ _Captura pendiente: `docs/evidencias/01_spark_ui_executors.png`_

### 6.2 Calidad de datos: Bronze vs Silver

| Métrica | Bronze | Silver |
|---|---:|---:|
| Clientes (filas) | ⏳ | ⏳ |
| customer_id nulo | ⏳ | ⏳ |
| Edad fuera de [18, 100] | ⏳ | ⏳ |
| Email sin `@` | ⏳ | ⏳ |
| Duplicados customer_id | ⏳ | ⏳ |
| Pedidos (filas) | ⏳ | ⏳ |
| customer_id nulo (pedidos) | ⏳ | ⏳ |
| quantity ≤ 0 | ⏳ | ⏳ |
| unit_price ≤ 0 | ⏳ | ⏳ |
| actual_delivery_days nulo | ⏳ | ⏳ |
| Duplicados order_id | ⏳ | ⏳ |
| Pedidos huérfanos | ⏳ | ⏳ |

### 6.3 Preguntas de negocio

**P1. Top 5 Ciudad + Categoría por facturación y ticket medio**

| # | Ciudad | Categoría | Facturación | Pedidos | Ticket medio |
|---|---|---|---:|---:|---:|
| 1 | ⏳ | ⏳ | ⏳ | ⏳ | ⏳ |
| 2 | ⏳ | ⏳ | ⏳ | ⏳ | ⏳ |
| 3 | ⏳ | ⏳ | ⏳ | ⏳ | ⏳ |
| 4 | ⏳ | ⏳ | ⏳ | ⏳ | ⏳ |
| 5 | ⏳ | ⏳ | ⏳ | ⏳ | ⏳ |

**P2. Carrier con peor % SLA On-Time (envíos DELIVERED)**

| Carrier | Envíos | % On-Time | Retraso medio (días) |
|---|---:|---:|---:|
| ⏳ | ⏳ | ⏳ | ⏳ |

Conclusión: ⏳

**P3. Clientes y LTV por `rfm_tier`**

| rfm_tier | Clientes | LTV acumulado | % del LTV |
|---|---:|---:|---:|
| Champion | ⏳ | ⏳ | ⏳ |
| Loyal High-Value | ⏳ | ⏳ | ⏳ |
| Regular | ⏳ | ⏳ | ⏳ |
| At Risk / Churn | ⏳ | ⏳ | ⏳ |

**P4. % de registros descartados de Bronze a Silver**

| Entidad | Bronze | Silver | Descartados | % |
|---|---:|---:|---:|---:|
| Pedidos | ⏳ | ⏳ | ⏳ | ⏳ |
| Clientes | ⏳ | ⏳ | ⏳ | ⏳ |

### 6.4 Dashboard Power BI

| Página | Captura |
|---|---|
| Comercial / Ventas | ⏳ `docs/evidencias/10_pbi_ventas.png` <!-- ![](docs/evidencias/10_pbi_ventas.png) --> |
| Operaciones / SLA | ⏳ `docs/evidencias/11_pbi_sla.png` <!-- ![](docs/evidencias/11_pbi_sla.png) --> |
| Fidelización / RFM | ⏳ `docs/evidencias/12_pbi_rfm.png` <!-- ![](docs/evidencias/12_pbi_rfm.png) --> |

---

## 7. Entregables

- [x] Notebook completo: `notebooks/Iberian_Logistics_Medallion_Fabric.ipynb`
- [ ] Notebook **ejecutado** exportado desde Fabric (con salidas) → sustituir el de `notebooks/`
- [ ] Capturas de evidencia en `docs/evidencias/`
- [ ] Dashboard Power BI: `powerbi/Iberian_Logistics_Dashboard.pbix`
- [ ] Informe Ejecutivo (PDF)

## 8. Stack

Microsoft Fabric (Lakehouse, Spark Runtime 1.3 · Spark 3.5 · Scala 2.12 · Delta Lake) · PySpark · Scala Datasets · Spark SQL · Power BI Desktop
