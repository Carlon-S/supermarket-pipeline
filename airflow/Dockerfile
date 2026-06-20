# =============================================================================
# Imagen de Airflow extendida con las dependencias del pipeline.
# =============================================================================
# Parte de la imagen oficial de Airflow 2.9.3 (Python 3.11) y le agrega las
# librerías que las tareas del DAG necesitan ejecutar dentro del mismo
# contenedor (Beam, el loader y dbt). El detalle de cada paquete está en
# airflow/requirements.txt.
# =============================================================================
FROM apache/airflow:2.9.3-python3.11

# Se instala como el usuario 'airflow' de la imagen base (no root).
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
