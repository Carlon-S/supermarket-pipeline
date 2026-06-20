"""
Generador de datos crudos de prueba para el pipeline Super-Market.

Produce dos CSV con relación 1:N por transaction_id:
  - sales_data.csv   (entidad Venta)
  - status_logs.csv  (entidad Historial de estados)

Incluye registros íntegros y anomalías DELIBERADAS para demostrar el manejo
de errores vía Side Outputs en Apache Beam:
  * Anomalías financieras: amount no numérico, <= 0, o vacío.
  * Integridad: transaction_id / sku nulos, status_name inválido.
  * Montos que requieren limpieza: símbolos de moneda, separadores de miles, espacios.

Ejecutar:  python generar_datos.py
"""

import csv
import os

# --------------------------------------------------------------------------- #
# Configuración
# --------------------------------------------------------------------------- #
ARCHIVO_VENTAS = "sales_data.csv"
ARCHIVO_ESTADOS = "status_logs.csv"

# Cabeceras = contrato de datos de entrada (se mantienen en inglés).
CABECERA_VENTAS = ["transaction_id", "store_id", "sku", "amount", "currency"]
CABECERA_ESTADOS = ["transaction_id", "status_name", "status_date"]

# Tiendas por país (CLP=Santiago, PEN=Lima, ARS=Buenos Aires).
TIENDA_CL = "ST-CHI-01"
TIENDA_PE = "ST-PER-01"
TIENDA_AR = "ST-ARG-02"


# --------------------------------------------------------------------------- #
# 1) VENTAS VÁLIDAS  (serán aceptadas y persistidas en la Capa Silver)
#    Formato: (transaction_id, store_id, sku, amount, currency)
# --------------------------------------------------------------------------- #
ventas_validas = [
    # --- Ventas "limpias" con ciclo completo CREATED -> PENDING -> COMPLETED ---
    ("TXN-001", TIENDA_CL, "SKU-1001", "15000",   "CLP"),
    ("TXN-002", TIENDA_PE, "SKU-1002", "120.50",  "PEN"),
    ("TXN-003", TIENDA_AR, "SKU-1003", "25000",   "ARS"),
    ("TXN-004", TIENDA_CL, "SKU-1004", "8990",    "CLP"),
    ("TXN-005", TIENDA_PE, "SKU-1005", "340.00",  "PEN"),

    # --- Ventas que alcanzan REFUNDED (para refund_rate) ---
    ("TXN-006", TIENDA_AR, "SKU-1006", "50000",   "ARS"),
    ("TXN-007", TIENDA_CL, "SKU-1007", "32000",   "CLP"),

    # --- Montos que REQUIEREN LIMPIEZA (válidos tras normalizar) ---
    ("TXN-008", TIENDA_PE, "SKU-1008", "  99.90 ",  "PEN"),   # espacios
    ("TXN-009", TIENDA_CL, "SKU-1009", "1,250.75",  "CLP"),   # separador de miles
    ("TXN-010", TIENDA_AR, "SKU-1010", "$10000",    "ARS"),   # símbolo de moneda

    # --- Más volumen, segundo día, distintas tiendas ---
    ("TXN-011", TIENDA_CL, "SKU-1011", "4500",    "CLP"),
    ("TXN-012", TIENDA_PE, "SKU-1012", "78.25",   "PEN"),
    ("TXN-013", TIENDA_AR, "SKU-1013", "18000",   "ARS"),
    ("TXN-014", TIENDA_CL, "SKU-1014", "60000",   "CLP"),
    ("TXN-015", TIENDA_PE, "SKU-1015", "210.00",  "PEN"),
]

# Historial de estados de las ventas válidas (relación 1:N).
# (transaction_id, status_name, status_date ISO 8601)
estados_validos = [
    ("TXN-001", "CREATED",   "2026-06-01T09:00:00"),
    ("TXN-001", "PENDING",   "2026-06-01T09:05:00"),
    ("TXN-001", "COMPLETED", "2026-06-01T09:30:00"),

    ("TXN-002", "CREATED",   "2026-06-01T10:00:00"),
    ("TXN-002", "PENDING",   "2026-06-01T10:02:00"),
    ("TXN-002", "COMPLETED", "2026-06-01T10:45:00"),

    ("TXN-003", "CREATED",   "2026-06-01T11:15:00"),
    ("TXN-003", "COMPLETED", "2026-06-01T12:00:00"),

    ("TXN-004", "CREATED",   "2026-06-01T13:00:00"),
    ("TXN-004", "PENDING",   "2026-06-01T13:10:00"),
    ("TXN-004", "COMPLETED", "2026-06-01T14:20:00"),

    ("TXN-005", "CREATED",   "2026-06-01T15:00:00"),
    ("TXN-005", "COMPLETED", "2026-06-01T15:40:00"),

    # TXN-006: completa y luego reembolsada
    ("TXN-006", "CREATED",   "2026-06-01T16:00:00"),
    ("TXN-006", "PENDING",   "2026-06-01T16:05:00"),
    ("TXN-006", "COMPLETED", "2026-06-01T16:50:00"),
    ("TXN-006", "REFUNDED",  "2026-06-02T09:00:00"),

    # TXN-007: completa y reembolsada
    ("TXN-007", "CREATED",   "2026-06-01T17:00:00"),
    ("TXN-007", "COMPLETED", "2026-06-01T17:35:00"),
    ("TXN-007", "REFUNDED",  "2026-06-02T10:30:00"),

    # TXN-008..010 (montos a limpiar) con ciclo completo
    ("TXN-008", "CREATED",   "2026-06-01T18:00:00"),
    ("TXN-008", "COMPLETED", "2026-06-01T18:25:00"),

    ("TXN-009", "CREATED",   "2026-06-01T18:30:00"),
    ("TXN-009", "PENDING",   "2026-06-01T18:35:00"),
    ("TXN-009", "COMPLETED", "2026-06-01T19:10:00"),

    ("TXN-010", "CREATED",   "2026-06-01T19:30:00"),
    ("TXN-010", "COMPLETED", "2026-06-01T20:05:00"),

    # Segundo día
    ("TXN-011", "CREATED",   "2026-06-02T09:00:00"),
    ("TXN-011", "PENDING",   "2026-06-02T09:08:00"),
    ("TXN-011", "COMPLETED", "2026-06-02T09:55:00"),

    ("TXN-012", "CREATED",   "2026-06-02T10:00:00"),
    ("TXN-012", "COMPLETED", "2026-06-02T10:40:00"),

    ("TXN-013", "CREATED",   "2026-06-02T11:00:00"),
    ("TXN-013", "PENDING",   "2026-06-02T11:05:00"),
    ("TXN-013", "COMPLETED", "2026-06-02T12:15:00"),

    ("TXN-014", "CREATED",   "2026-06-02T13:00:00"),
    ("TXN-014", "COMPLETED", "2026-06-02T13:50:00"),

    # TXN-015: aún en curso (CREATED -> PENDING, sin COMPLETED)
    ("TXN-015", "CREATED",   "2026-06-02T14:00:00"),
    ("TXN-015", "PENDING",   "2026-06-02T14:10:00"),
]


# --------------------------------------------------------------------------- #
# 2) REGISTROS ANÓMALOS  (deben desviarse a rejected_sales.csv en Beam)
# --------------------------------------------------------------------------- #
ventas_anomalas = [
    # --- Anomalías financieras ---
    ("TXN-A01", TIENDA_CL, "SKU-2001", "abc",    "CLP"),   # amount no numérico
    ("TXN-A02", TIENDA_PE, "SKU-2002", "-500",   "PEN"),   # amount negativo (<= 0)
    ("TXN-A03", TIENDA_AR, "SKU-2003", "0",      "ARS"),   # amount = 0 (<= 0)
    ("TXN-A04", TIENDA_CL, "SKU-2004", "",       "CLP"),   # amount vacío

    # --- Anomalías de integridad ---
    ("TXN-A05", TIENDA_PE, "",         "150.00", "PEN"),   # sku nulo (campo crítico)
    ("",        TIENDA_AR, "SKU-2006", "9000",   "ARS"),   # transaction_id nulo

    # --- Ventas válidas con un log de estado anómalo (ver estados_anomalos) ---
    ("TXN-A06", TIENDA_CL, "SKU-2007", "12000",  "CLP"),   # tiene un estado inválido
    ("TXN-A07", TIENDA_PE, "SKU-2008", "5000",   "PEN"),   # tiene un status_name nulo
]

estados_anomalos = [
    # status_name fuera del set permitido {CREATED, PENDING, COMPLETED, REFUNDED}
    ("TXN-A06", "CREATED",   "2026-06-02T15:00:00"),
    ("TXN-A06", "CANCELLED", "2026-06-02T15:30:00"),   # estado inválido -> anomalía

    # status_name nulo (campo crítico) -> anomalía
    ("TXN-A07", "CREATED",   "2026-06-02T16:00:00"),
    ("TXN-A07", "",          "2026-06-02T16:30:00"),   # status_name vacío -> anomalía
]


# --------------------------------------------------------------------------- #
# Escritura de los archivos
# --------------------------------------------------------------------------- #
def escribir_csv(ruta, cabecera, filas):
    """Escribe una lista de filas en un archivo CSV con su cabecera."""
    with open(ruta, "w", newline="", encoding="utf-8") as archivo:
        escritor = csv.writer(archivo)
        escritor.writerow(cabecera)
        escritor.writerows(filas)
    print(f"  -> {ruta} ({len(filas)} filas)")


def main():
    directorio_base = os.path.dirname(os.path.abspath(__file__))

    filas_ventas = ventas_validas + ventas_anomalas
    filas_estados = estados_validos + estados_anomalos

    print("Generando datos crudos de prueba...")
    escribir_csv(os.path.join(directorio_base, ARCHIVO_VENTAS),
                 CABECERA_VENTAS, filas_ventas)
    escribir_csv(os.path.join(directorio_base, ARCHIVO_ESTADOS),
                 CABECERA_ESTADOS, filas_estados)
    print("Listo. Ventas válidas:", len(ventas_validas),
          "| Ventas anómalas:", len(ventas_anomalas))


if __name__ == "__main__":
    main()