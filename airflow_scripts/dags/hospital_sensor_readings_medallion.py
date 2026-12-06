"""DAG del pipeline batch CDC: SQL Server -> bronze -> silver -> gold.

Cada capa es una tarea Spark independiente, igual que en el pipeline batch de
CSV. Las tareas se comunican releyendo las tablas Delta y un fichero de estado
con el LSN de CDC ya procesado.

La detección comprueba si hay cambios pendientes en la tabla CDC de
sensor_readings. Si no los hay, el ShortCircuitOperator corta la rama.
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG

APPS = "/opt/spark-apps"
COMUN = f"{APPS}/comun.py"

JARS_DRIVER = "/opt/spark/jars/*"

LOTE = "{{ (dag_run.logical_date or dag_run.run_after).strftime('%Y%m%dT%H%M%S') }}"

CORES_SENSOR = 1

DEFAULTS = {
    "owner": "arquitectura-big-data",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def hay_cambios_cdc(**contexto):
    """Lee el estado que dejó la tarea de detección."""
    import json
    from pathlib import Path

    ejecucion = contexto["dag_run"]
    lote = (ejecucion.logical_date or ejecucion.run_after).strftime("%Y%m%dT%H%M%S")
    ruta = Path(f"/opt/spark-data/estado/{lote}.json")
    if not ruta.exists():
        raise FileNotFoundError(f"No existe {ruta}")

    estado = json.loads(ruta.read_text(encoding="utf-8"))
    n = estado.get("n_nuevos", 0)
    print(f"Lote {lote}: {n} cambios CDC pendientes")
    return n > 0


def job(task_id, script):
    return SparkSubmitOperator(
        task_id=task_id,
        application=f"{APPS}/{script}",
        conn_id="spark_default",
        py_files=COMUN,
        driver_class_path=JARS_DRIVER,
        name=f"{{{{ dag.dag_id }}}}.{task_id}",
        application_args=["--lote", LOTE, "--cores", str(CORES_SENSOR)],
        verbose=False,
    )


with DAG(
    dag_id="hospital_sensor_readings_medallion",
    description="Ingesta CDC de sensor_readings en arquitectura medallion",
    default_args=DEFAULTS,
    start_date=datetime(2026, 1, 1),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["hospital", "cdc", "delta", "medallion"],
    doc_md=__doc__,
) as dag:

    detectar = job("detectar_cambios", "sensor_00_detectar.py")

    comprobar = ShortCircuitOperator(
        task_id="hay_cambios_cdc",
        python_callable=hay_cambios_cdc,
        doc_md="Corta la rama si la detección no encontró cambios CDC pendientes.",
    )

    bronze = job("bronze", "sensor_01_bronze.py")
    silver = job("silver", "sensor_02_silver.py")
    gold = job("gold", "sensor_03_gold.py")

    fin = EmptyOperator(
        task_id="fin",
        trigger_rule="none_failed_min_one_success",
    )

    detectar >> comprobar >> bronze >> silver >> gold >> fin
    detectar >> fin
