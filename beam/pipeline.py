"""
Pipeline de Apache Beam — Capa Silver del ecosistema Super-Market.

Flujo (procesamiento Batch, ventana global por defecto):
  What  : Join 1:N por transaction_id, denormalización a estructura anidada
          y limpieza/validación de anomalías.
  Where : Ventana global (GlobalWindows) para archivos históricos.
  When  : Disparo único al completar la lectura total de las fuentes.
  How   : Acumulación de los estados en un Array (status_history) por venta.

Genera:
  - output/silver/ventas_silver.parquet  (registros íntegros, esquema estricto)
  - output/rejected_sales.csv            (auditoría de anomalías)

Ejecutar:  python pipeline.py   (desde la carpeta beam/)
"""

import csv
import hashlib
import io
import os
import shutil
from datetime import datetime

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions

from esquema import ESQUEMA_SILVER
from transformaciones import (
    TAG_RECHAZADO,
    TAG_VALIDO,
    ValidarEstados,
    ValidarVentas,
)

# --------------------------------------------------------------------------- #
# Rutas (relativas a la ubicación de este script)
# --------------------------------------------------------------------------- #
DIR_BASE = os.path.dirname(os.path.abspath(__file__))
DIR_DATOS = os.path.normpath(os.path.join(DIR_BASE, "..", "data"))
DIR_SALIDA = os.path.join(DIR_BASE, "output")

RUTA_VENTAS = os.path.join(DIR_DATOS, "sales_data.csv")
RUTA_ESTADOS = os.path.join(DIR_DATOS, "status_logs.csv")

PREFIJO_SILVER = os.path.join(DIR_SALIDA, "silver", "ventas_silver")
PREFIJO_RECHAZADOS = os.path.join(DIR_SALIDA, "rejected_sales")

# Columnas de las fuentes crudas (contrato de entrada, en inglés).
COLUMNAS_VENTAS = ["transaction_id", "store_id", "sku", "amount", "currency"]
COLUMNAS_ESTADOS = ["transaction_id", "status_name", "status_date"]

# Columnas del archivo de auditoría de rechazos.
COLUMNAS_RECHAZADOS = ["fuente", "transaction_id", "motivo_rechazo", "registro_crudo"]


# --------------------------------------------------------------------------- #
# Helpers de parseo / formateo CSV
# --------------------------------------------------------------------------- #
class _ParsearLineaCSV(beam.DoFn):
    """Convierte una línea CSV en un dict usando los nombres de columna dados."""

    def __init__(self, columnas):
        self.columnas = columnas

    def process(self, linea):
        """Emite un dict {columna: valor} por cada línea CSV no vacía."""
        if not linea.strip():
            return
        valores = next(csv.reader([linea]))  # respeta campos entrecomillados
        yield dict(zip(self.columnas, valores))


def _dict_a_linea_csv(fila, columnas):
    """Serializa un dict a una línea CSV con comillas correctas (sin salto final)."""
    buffer = io.StringIO()
    escritor = csv.writer(buffer)
    escritor.writerow([fila.get(col, "") for col in columnas])
    return buffer.getvalue().rstrip("\r\n")


# --------------------------------------------------------------------------- #
# Construcción del registro anidado de la Capa Silver
# --------------------------------------------------------------------------- #
class _ConstruirRegistroSilver(beam.DoFn):
    """Une venta + estados (CoGroupByKey) en un registro anidado del esquema Silver."""

    def __init__(self, procesado_en, id_lote):
        self.procesado_en = procesado_en
        self.id_lote = id_lote

    def process(self, elemento):
        """Mapea (id, {ventas, estados, estados_rechazados}) al registro anidado Silver."""
        id_transaccion, agrupado = elemento
        ventas = agrupado["ventas"]
        estados = agrupado["estados"]
        estados_rechazados = agrupado["estados_rechazados"]

        # Sin venta válida (estados huérfanos) -> no se materializa en Silver.
        if not ventas:
            return

        venta = ventas[0]
        historial = sorted(estados, key=lambda evento: evento["fecha"])

        yield {
            "id": id_transaccion,
            "store": venta["tienda"],
            "financials": {
                "raw_amount": venta["monto"],
                "currency": venta["moneda"],
            },
            "status_history": [
                {"status": evento["estado"], "date": evento["fecha"]}
                for evento in historial
            ],
            "metadata": {
                "processed_at": self.procesado_en,
                "batch_id": self.id_lote,
                # Marca de calidad: la transacción tuvo al menos un log rechazado.
                "incomplete_history": len(estados_rechazados) > 0,
            },
        }


# --------------------------------------------------------------------------- #
# Utilidades de ejecución
# --------------------------------------------------------------------------- #
def _calcular_id_lote(*rutas):
    """batch_id determinístico: hash del contenido de las fuentes (idempotencia)."""
    hasher = hashlib.sha1()
    for ruta in rutas:
        with open(ruta, "rb") as archivo:
            hasher.update(archivo.read())
    return hasher.hexdigest()[:12]


def _preparar_salida():
    """Limpia la carpeta de salida para garantizar una corrida idempotente.

    Usa ignore_errors=True para tolerar interferencias externas durante el
    borrado (ej. sincronización de OneDrive), que de otro modo provocan un
    FileNotFoundError por condición de carrera. Las salidas se sobrescriben
    igual, así que descartar un borrado parcial no afecta la idempotencia.
    """
    shutil.rmtree(DIR_SALIDA, ignore_errors=True)
    os.makedirs(os.path.join(DIR_SALIDA, "silver"), exist_ok=True)


# --------------------------------------------------------------------------- #
# Pipeline
# --------------------------------------------------------------------------- #
def ejecutar():
    """Construye y ejecuta el pipeline Beam de la Capa Silver (5 etapas)."""
    _preparar_salida()
    procesado_en = datetime.now()
    id_lote = _calcular_id_lote(RUTA_VENTAS, RUTA_ESTADOS)

    opciones = PipelineOptions(["--runner=DirectRunner"])

    with beam.Pipeline(options=opciones) as p:
        # 1) Lectura paralela + parseo de las fuentes crudas.
        ventas_crudas = (
            p
            | "LeerVentas" >> beam.io.ReadFromText(RUTA_VENTAS, skip_header_lines=1)
            | "ParsearVentas" >> beam.ParDo(_ParsearLineaCSV(COLUMNAS_VENTAS))
        )
        estados_crudos = (
            p
            | "LeerEstados" >> beam.io.ReadFromText(RUTA_ESTADOS, skip_header_lines=1)
            | "ParsearEstados" >> beam.ParDo(_ParsearLineaCSV(COLUMNAS_ESTADOS))
        )

        # 2) Validación con Side Outputs.
        ventas_salida = ventas_crudas | "ValidarVentas" >> ValidarVentas()
        estados_salida = estados_crudos | "ValidarEstados" >> ValidarEstados()

        # 3) Llave por id_transaccion y Join (CoGroupByKey).
        ventas_kv = ventas_salida[TAG_VALIDO] | "LlaveVentas" >> beam.Map(
            lambda v: (v["id_transaccion"], v)
        )
        estados_kv = estados_salida[TAG_VALIDO] | "LlaveEstados" >> beam.Map(
            lambda e: (e["id_transaccion"], e)
        )
        # Estados rechazados, llaveados por transacción, para marcar historial incompleto.
        estados_rechazados_kv = estados_salida[TAG_RECHAZADO] | "LlaveRechazosEstado" >> beam.Map(
            lambda r: (r["transaction_id"], r)
        )

        agrupado = (
            {
                "ventas": ventas_kv,
                "estados": estados_kv,
                "estados_rechazados": estados_rechazados_kv,
            }
            | "Join" >> beam.CoGroupByKey()
        )

        # 4) Construcción del objeto anidado y escritura a Parquet (Capa Silver).
        (
            agrupado
            | "ConstruirRegistro" >> beam.ParDo(
                _ConstruirRegistroSilver(procesado_en, id_lote)
            )
            | "EscribirSilver" >> beam.io.WriteToParquet(
                file_path_prefix=PREFIJO_SILVER,
                schema=ESQUEMA_SILVER,
                file_name_suffix=".parquet",
                num_shards=1,
                shard_name_template="",
            )
        )

        # 5) Unión de rechazos (ambas fuentes) -> rejected_sales.csv.
        (
            (ventas_salida[TAG_RECHAZADO], estados_salida[TAG_RECHAZADO])
            | "UnirRechazados" >> beam.Flatten()
            | "FormatearRechazados" >> beam.Map(
                _dict_a_linea_csv, COLUMNAS_RECHAZADOS
            )
            | "EscribirRechazados" >> beam.io.WriteToText(
                file_path_prefix=PREFIJO_RECHAZADOS,
                file_name_suffix=".csv",
                num_shards=1,
                shard_name_template="",
                header=",".join(COLUMNAS_RECHAZADOS),
            )
        )

    print(f"Pipeline finalizado. batch_id={id_lote}  processed_at={procesado_en}")


if __name__ == "__main__":
    ejecutar()