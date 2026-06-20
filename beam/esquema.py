"""
Esquema estricto (schema-enforcement) de la Capa Silver para PyArrow.

Define el contrato de datos denormalizado y anidado que se persiste en
formato Parquet tras el procesamiento en Apache Beam. Corresponde 1:1 con
la sección 3.2 del enunciado. Los NOMBRES DE CAMPO se mantienen en inglés
por ser parte del contrato de datos que consumirá dbt.

Extensión propia: metadata.incomplete_history (bool) marca las transacciones
cuyo historial perdió algún log durante la validación. No rompe el contrato
3.2; lo enriquece con un atributo de gobernanza de datos.
"""

import pyarrow as pa

# Estructura financiera de la venta (monto en moneda de origen).
_FINANZAS = pa.struct([
    pa.field("raw_amount", pa.float64()),
    pa.field("currency", pa.string()),
])

# Cada evento del ciclo de vida de la transacción.
_EVENTO_ESTADO = pa.struct([
    pa.field("status", pa.string()),
    pa.field("date", pa.timestamp("us")),
])

# Metadatos de trazabilidad del procesamiento (linaje, idempotencia y calidad).
_METADATOS = pa.struct([
    pa.field("processed_at", pa.timestamp("us")),
    pa.field("batch_id", pa.string()),
    pa.field("incomplete_history", pa.bool_()),  # True si algún log fue rechazado
])

# Esquema raíz de la Capa Silver (estructura anidada).
ESQUEMA_SILVER = pa.schema([
    pa.field("id", pa.string(), nullable=False),          # transaction_id original
    pa.field("store", pa.string()),                       # store_id
    pa.field("financials", _FINANZAS),
    pa.field("status_history", pa.list_(_EVENTO_ESTADO)),  # Array de estados
    pa.field("metadata", _METADATOS),
])