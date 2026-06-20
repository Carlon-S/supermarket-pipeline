"""
PTransforms de limpieza y validación con Side Outputs para el pipeline Silver.

Cada transformación separa los registros íntegros (salida principal) de las
anomalías técnicas (salida etiquetada 'rechazado'), que luego se persisten en
el archivo de auditoría rejected_sales.csv.

Reglas implementadas (sección 4, Fase 1 del enunciado):
  * Anomalía financiera : amount no numérico o <= 0.
  * Integridad          : transaction_id / sku nulos.
  * Estado inválido     : status_name fuera del set permitido.

Supuesto de limpieza de montos: separador de miles ',' y decimal '.'
(formato US), además de símbolos de moneda y espacios sobrantes.
"""

import json
from datetime import datetime

import apache_beam as beam
from apache_beam.pvalue import TaggedOutput

# --------------------------------------------------------------------------- #
# Tags de salida y reglas de dominio
# --------------------------------------------------------------------------- #
TAG_VALIDO = "valido"
TAG_RECHAZADO = "rechazado"

ESTADOS_PERMITIDOS = {"CREATED", "PENDING", "COMPLETED", "REFUNDED"}
MONEDAS_VALIDAS = {"CLP", "PEN", "ARS"}

# Códigos posibles de la columna 'motivo_rechazo' en rejected_sales.csv:
#   Ventas  -> MISSING_TRANSACTION_ID, MISSING_SKU, INVALID_CURRENCY:<x>,
#              NON_NUMERIC_AMOUNT, NON_POSITIVE_AMOUNT
#   Estados -> MISSING_TRANSACTION_ID, MISSING_STATUS_NAME, INVALID_STATUS:<x>,
#              INVALID_DATE


# --------------------------------------------------------------------------- #
# Helpers de limpieza / parseo
# --------------------------------------------------------------------------- #
def limpiar_monto(valor):
    """Normaliza un monto crudo a float. Lanza ValueError si no es numérico."""
    if valor is None:
        raise ValueError("monto vacío")
    limpio = valor.strip().replace("$", "").replace(" ", "").replace(",", "")
    if limpio == "":
        raise ValueError("monto vacío")
    return float(limpio)  # 'abc' -> ValueError; '-500' -> -500.0


def parsear_fecha(valor):
    """Parsea una marca temporal ISO 8601 a datetime. Lanza ValueError si falla."""
    if not valor or not valor.strip():
        raise ValueError("fecha vacía")
    return datetime.fromisoformat(valor.strip().replace("Z", "+00:00"))


def _fila_rechazada(fuente, elemento, motivo):
    """Construye una fila uniforme para el archivo de auditoría rejected_sales.csv."""
    return {
        "fuente": fuente,
        "transaction_id": (elemento.get("transaction_id") or "").strip(),
        "motivo_rechazo": motivo,
        "registro_crudo": json.dumps(elemento, ensure_ascii=False),
    }


# --------------------------------------------------------------------------- #
# DoFns de validación
# --------------------------------------------------------------------------- #
class _ValidarVentaFn(beam.DoFn):
    """Valida una venta cruda y la parsea, o la desvía al side output 'rechazado'."""

    def process(self, elemento):
        """Emite un dict de venta válida, o un TaggedOutput('rechazado') con el motivo."""
        id_transaccion = (elemento.get("transaction_id") or "").strip()
        sku = (elemento.get("sku") or "").strip()
        tienda = (elemento.get("store_id") or "").strip()
        moneda = (elemento.get("currency") or "").strip().upper()
        monto_crudo = elemento.get("amount")

        # --- Integridad: campos críticos ---
        if not id_transaccion:
            yield TaggedOutput(TAG_RECHAZADO,
                               _fila_rechazada("ventas", elemento, "MISSING_TRANSACTION_ID"))
            return
        if not sku:
            yield TaggedOutput(TAG_RECHAZADO,
                               _fila_rechazada("ventas", elemento, "MISSING_SKU"))
            return
        if moneda not in MONEDAS_VALIDAS:
            yield TaggedOutput(TAG_RECHAZADO,
                               _fila_rechazada("ventas", elemento, f"INVALID_CURRENCY:{moneda}"))
            return

        # --- Anomalía financiera ---
        try:
            monto = limpiar_monto(monto_crudo)
        except ValueError:
            yield TaggedOutput(TAG_RECHAZADO,
                               _fila_rechazada("ventas", elemento, "NON_NUMERIC_AMOUNT"))
            return
        if monto <= 0:
            yield TaggedOutput(TAG_RECHAZADO,
                               _fila_rechazada("ventas", elemento, "NON_POSITIVE_AMOUNT"))
            return

        # --- Registro válido (la clave del Join es id_transaccion) ---
        yield {
            "id_transaccion": id_transaccion,
            "tienda": tienda,
            "sku": sku,
            "monto": monto,
            "moneda": moneda,
        }


class _ValidarEstadoFn(beam.DoFn):
    """Valida un log de estado, o lo desvía al side output 'rechazado'."""

    def process(self, elemento):
        """Emite un dict de estado válido, o un TaggedOutput('rechazado') con el motivo."""
        id_transaccion = (elemento.get("transaction_id") or "").strip()
        estado = (elemento.get("status_name") or "").strip().upper()
        fecha_cruda = elemento.get("status_date")

        if not id_transaccion:
            yield TaggedOutput(TAG_RECHAZADO,
                               _fila_rechazada("estados", elemento, "MISSING_TRANSACTION_ID"))
            return
        if not estado:
            yield TaggedOutput(TAG_RECHAZADO,
                               _fila_rechazada("estados", elemento, "MISSING_STATUS_NAME"))
            return
        if estado not in ESTADOS_PERMITIDOS:
            yield TaggedOutput(TAG_RECHAZADO,
                               _fila_rechazada("estados", elemento, f"INVALID_STATUS:{estado}"))
            return
        try:
            fecha_evento = parsear_fecha(fecha_cruda)
        except ValueError:
            yield TaggedOutput(TAG_RECHAZADO,
                               _fila_rechazada("estados", elemento, "INVALID_DATE"))
            return

        yield {
            "id_transaccion": id_transaccion,
            "estado": estado,
            "fecha": fecha_evento,
        }


# --------------------------------------------------------------------------- #
# PTransforms personalizadas (interfaz pública)
# --------------------------------------------------------------------------- #
class ValidarVentas(beam.PTransform):
    """Separa ventas válidas (.valido) de rechazadas (.rechazado)."""

    def expand(self, ventas):
        return ventas | "ParsearValidarVentas" >> beam.ParDo(
            _ValidarVentaFn()
        ).with_outputs(TAG_RECHAZADO, main=TAG_VALIDO)


class ValidarEstados(beam.PTransform):
    """Separa logs de estado válidos (.valido) de rechazados (.rechazado)."""

    def expand(self, estados):
        return estados | "ParsearValidarEstados" >> beam.ParDo(
            _ValidarEstadoFn()
        ).with_outputs(TAG_RECHAZADO, main=TAG_VALIDO)