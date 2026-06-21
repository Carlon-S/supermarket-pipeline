# Sistema de Consolidación de Ventas Omnicanal — Super-Market

Pipeline de datos **batch** con arquitectura **Medallion** (Bronze → Silver → Gold)
que consolida las ventas de Super-Market (Santiago, Lima y Buenos Aires) desde
archivos CSV crudos hasta una capa analítica confiable en **USD**, lista para BI.

> Bases de Datos a gran escala — Semestre 1, 2026 - USM.

## Integrantes

- Diego Carlón — diego.carlon@usm.cl
- Joshua Serín — joshua.serin@usm.cl

## Arquitectura

```
sales_data.csv ─┐
                ├─► Apache Beam ─► Capa Silver (Parquet) ─► Loader ─► PostgreSQL (raw)
status_logs.csv─┘   (limpia, valida,        │                          │
                     une y anida)            └─► rejected_sales.csv     ▼
                                                  (auditoría)        dbt: stg ─► int ─► fct ─► KPIs
                                                                        (Capa Gold, USD)

            Apache Airflow orquesta todo el flujo (Beam >> Loader >> dbt).
```

| Capa | Tecnología | Salida |
|------|-----------|--------|
| Silver | Apache Beam + PyArrow | `ventas_silver.parquet` (anidado, tipado estricto) |
| Puente | Loader Python (psycopg2) | tabla `raw.silver_sales` (JSONB) |
| Gold | dbt + PostgreSQL | `fct_sales`, `fct_sales_daily` (KPIs en USD) |
| Orquestación | Apache Airflow | DAG `global_mart_consolidation_pipeline` |

## Requisitos previos

- **Docker** y **Docker Compose v2** (recomendado ≥ 2.24).
- ~4 GB de RAM libres para los contenedores.
- (En Windows) ejecutar los comandos desde **WSL2** o Docker Desktop.

No se necesita instalar Python, Beam ni dbt en el host: todo corre dentro de
los contenedores.

## Estructura del repositorio

```
.
├── docker-compose.yml          # Orquesta Postgres + Airflow
├── .env                        # Variables de entorno (credenciales locales)
├── db/init/
│   └── 01_crear_bd_gold.sql    # Crea la base 'supermarket' (Capa Gold)
├── data/
│   ├── generar_datos.py        # Genera los CSV de prueba (con anomalías)
│   ├── sales_data.csv          # Fuente: ventas
│   └── status_logs.csv         # Fuente: historial de estados
├── beam/
│   ├── esquema.py              # Esquema PyArrow (contrato Silver)
│   ├── transformaciones.py     # Validación + Side Outputs
│   ├── pipeline.py             # Pipeline Beam (join, anidado, Parquet)
│   ├── cargar_a_postgres.py    # Loader Parquet -> Postgres
│   └── requirements.txt
├── dbt_project/                # Proyecto dbt (Capa Gold)
│   ├── models/staging/         # stg_sales
│   ├── models/intermediate/    # int_sales_enriched
│   ├── models/marts/           # fct_sales, fct_sales_daily
│   ├── macros/                 # convertir_a_usd
│   ├── seeds/                  # ref_exchange_rates
│   └── tests/                  # test de umbral (amount_usd > 0)
└── airflow/
    ├── Dockerfile              # Imagen Airflow + Beam + dbt
    ├── requirements.txt
    └── dags/
        └── global_mart_consolidation_pipeline.py
```

## Variables de entorno (`.env`)

| Variable | Descripción | Valor por defecto |
|----------|-------------|-------------------|
| `POSTGRES_USER` | Usuario dueño de las bases | `supermarket` |
| `POSTGRES_PASSWORD` | Contraseña de Postgres | `supermarket` |
| `POSTGRES_DB` | Base de metadata de Airflow | `airflow` |
| `GOLD_DB` | Base de la Capa Gold | `supermarket` |
| `AIRFLOW_UID` | UID de los contenedores (permisos) | `50000` |
| `_AIRFLOW_WWW_USER_USERNAME` | Usuario de la UI de Airflow | `admin` |
| `_AIRFLOW_WWW_USER_PASSWORD` | Contraseña de la UI | `admin` |

## Despliegue

```bash
# 1. Clonar el repositorio
git clone <URL_DEL_REPO>
cd Proyecto

# 2. Construir la imagen de Airflow (instala Beam + dbt; tarda unos minutos)
docker compose build

# 3. Levantar el ecosistema (Postgres + Airflow)
docker compose up -d

# 4. Verificar que los servicios estén arriba
docker compose ps
```

La inicialización (`airflow-init`) crea automáticamente la base `supermarket`,
el usuario `admin` y la conexión `fs_default` que usa el FileSensor.

La UI de Airflow queda en **http://localhost:8080** (usuario `admin`, clave `admin`).

## Ejecución del pipeline de punta a punta

El DAG nace **pausado**. La forma más simple de correrlo una vez, en primer
plano y con logs en vivo:

```bash
docker compose exec -T airflow-scheduler \
  airflow dags test global_mart_consolidation_pipeline 2026-06-19
```

Esto ejecuta las 4 tareas en orden:
`extract_and_transform_silver` → `sensor_silver_data` → `load_silver_to_postgres` → `load_and_model_gold`.

Alternativa por la UI: activar el toggle del DAG y pulsar ▶ (Trigger).

> Para regenerar los datos de prueba (opcional):
> `docker compose exec -T airflow-scheduler python /opt/airflow/data/generar_datos.py`

## Verificación de resultados

```bash
# KPIs por tienda y día (Capa Gold)
docker compose exec -T postgres psql -U supermarket -d supermarket -c \
  "SELECT store_id, sale_date, round(total_sales_usd::numeric,2) AS total_usd,
          round(refund_rate::numeric,3) AS refund
   FROM fct_sales_daily ORDER BY store_id, sale_date;"

# Conteos esperados: fct_sales=17, fct_sales_daily=6
docker compose exec -T postgres psql -U supermarket -d supermarket -c \
  "SELECT count(*) FROM fct_sales;"

# Registros rechazados (auditoría)
docker compose exec -T airflow-scheduler cat /opt/airflow/beam/output/rejected_sales.csv
```

## Detener el entorno

```bash
docker compose stop     # detiene sin borrar datos (retomar con: docker compose start)
docker compose down     # elimina contenedores, conserva el volumen de datos
docker compose down -v  # elimina TODO, incluida la base de datos
```

## Notas de diseño

- **Idempotencia:** el `batch_id` es un hash del contenido de los CSV, el loader
  hace `TRUNCATE + INSERT` y dbt reconstruye los modelos. Re-ejecutar el pipeline
  produce el mismo resultado, sin duplicar.
- **Resiliencia:** las anomalías (montos inválidos, nulos críticos, estados no
  permitidos) se desvían a `rejected_sales.csv` vía Side Outputs, sin frenar el
  pipeline. El DAG reintenta 2 veces ante fallos.
- **Reproducibilidad:** todo el ecosistema se levanta desde cero con un único
  `docker compose up`.

## Nota sobre uso de IA

Parte del desarrollo se asistió con inteligencia artificial. Los prompts
utilizados se incluyen como anexo en el informe.
