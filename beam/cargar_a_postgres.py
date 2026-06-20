"""
Loader Parquet -> PostgreSQL (Capa Silver -> tabla raw para dbt).

Lee el archivo Parquet denormalizado de la Capa Silver y lo carga en la base
'supermarket' (esquema raw, tabla silver_sales). Las estructuras anidadas
(financials, status_history, metadata) se almacenan como JSONB para que dbt
las aplane en la capa de staging.

La carga es idempotente: recrea el contenido de la tabla en cada corrida
(TRUNCATE + INSERT), por lo que ejecutarla varias veces no duplica filas.

Es el PUENTE entre la Fase 1 (Beam, que escribe Parquet) y la Fase 2 (dbt,
que solo lee tablas de Postgres): mueve el dato sin transformarlo, dejando
todo el modelado de negocio para dbt.

Ejecutar:  python cargar_a_postgres.py   (desde la carpeta beam/)
"""

import json
import os
from datetime import date, datetime

import psycopg2
import pyarrow.parquet as pq
from psycopg2.extras import execute_values

# --------------------------------------------------------------------------- #
# Rutas y destino
# --------------------------------------------------------------------------- #
DIR_BASE = os.path.dirname(os.path.abspath(__file__))
RUTA_PARQUET = os.path.join(DIR_BASE, "output", "silver", "ventas_silver.parquet")

ESQUEMA_DESTINO = "raw"
TABLA_DESTINO = "silver_sales"

# Conexión (overridable por variables de entorno estándar PG*).
CONEXION = {
    "host": os.getenv("PGHOST", "postgres"),
    "port": os.getenv("PGPORT", "5432"),
    "dbname": os.getenv("PGDATABASE", "supermarket"),
    "user": os.getenv("PGUSER", "supermarket"),
    "password": os.getenv("PGPASSWORD", "supermarket"),
}

DDL = f"""
CREATE SCHEMA IF NOT EXISTS {ESQUEMA_DESTINO};
CREATE TABLE IF NOT EXISTS {ESQUEMA_DESTINO}.{TABLA_DESTINO} (
    id              TEXT PRIMARY KEY,
    store           TEXT,
    financials      JSONB,
    status_history  JSONB,
    metadata        JSONB
);
"""


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _serializar_json(valor):
    """Serializa un valor a JSON, convirtiendo datetimes anidados a ISO 8601."""
    def _default(obj):
        if isinstance(obj, (datetime, date)):
            return obj.isoformat()
        raise TypeError(f"No serializable: {type(obj)}")
    return json.dumps(valor, default=_default, ensure_ascii=False)


def _leer_registros():
    """Lee el Parquet de la Capa Silver como lista de dicts anidados."""
    return pq.read_table(RUTA_PARQUET).to_pylist()


def _preparar_filas(registros):
    """Mapea cada registro anidado a una tupla lista para INSERT."""
    return [
        (
            r["id"],
            r["store"],
            _serializar_json(r["financials"]),
            _serializar_json(r["status_history"]),
            _serializar_json(r["metadata"]),
        )
        for r in registros
    ]


# --------------------------------------------------------------------------- #
# Carga
# --------------------------------------------------------------------------- #
def cargar():
    """Lee el Parquet Silver y lo (re)carga en raw.silver_sales de forma idempotente."""
    registros = _leer_registros()
    filas = _preparar_filas(registros)

    conexion = psycopg2.connect(**CONEXION)
    try:
        # 'with conexion' abre una transacción: confirma (commit) al salir sin
        # error, o revierte (rollback) si algo falla -> carga atómica.
        with conexion, conexion.cursor() as cur:
            cur.execute(DDL)
            cur.execute(f"TRUNCATE TABLE {ESQUEMA_DESTINO}.{TABLA_DESTINO};")
            execute_values(
                cur,
                f"INSERT INTO {ESQUEMA_DESTINO}.{TABLA_DESTINO} "
                f"(id, store, financials, status_history, metadata) VALUES %s",
                filas,
            )
        print(f"Carga completa: {len(filas)} filas en "
              f"{ESQUEMA_DESTINO}.{TABLA_DESTINO}")
    finally:
        conexion.close()


if __name__ == "__main__":
    cargar()