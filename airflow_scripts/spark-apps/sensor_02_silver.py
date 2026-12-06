"""Tarea 3: transformación de bronze a silver.

Se procesan solo los eventos CDC del lote actual. Para cada lectura se conserva
el último evento (mayor LSN y seqval) y se aplica a silver según su operación:

  op = 1  DELETE
  op = 2  INSERT
  op = 4  UPDATE (imagen posterior)

La imagen anterior de un UPDATE (op = 3) se ignora para el estado actual, pero
permanece en bronze como parte del histórico CDC.

Solo se descartan registros corruptos o que incumplen el esquema (campos
obligatorios nulos o valores negativos). Los pulsos inferiores a 40 o superiores
a 180 son datos válidos y se conservan para identificarlos en gold.
"""
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

import comun

COLS = ["reading_id", "paciente_id", "reading_timestamp",
        "ecg_signal", "pulse_rate", "lote"]


def condicion_valida():
    return F.coalesce(
        F.col("reading_id").isNotNull()
        & F.col("paciente_id").isNotNull()
        & F.col("reading_timestamp").isNotNull()
        & F.col("ecg_signal").isNotNull() & (F.col("ecg_signal") >= 0)
        & F.col("pulse_rate").isNotNull() & (F.col("pulse_rate") >= 0),
        F.lit(False),
    )


def main():
    args = comun.argumentos(__doc__).parse_args()
    spark = comun.crear_sesion(f"silver-sensor-{args.lote}", cores=args.cores)

    try:
        if not DeltaTable.isDeltaTable(spark, comun.SENSOR_BRONZE):
            print("No existe bronze de sensor_readings: nada que hacer.")
            return

        bronze = (spark.read.format("delta").load(comun.SENSOR_BRONZE)
            .filter(F.col("lote") == args.lote))

        total = bronze.count()
        if total == 0:
            print(f"Bronze no tiene eventos del lote {args.lote}: nada que hacer.")
            return

        ventana = Window.partitionBy("reading_id").orderBy(
            F.col("start_lsn").desc(), F.col("seqval").desc())

        ultimos = (bronze
            .filter(F.col("op").isin(1, 2, 4))
            .withColumn("rn", F.row_number().over(ventana))
            .filter(F.col("rn") == 1).drop("rn"))

        limpios = (ultimos
            .withColumn("valido", condicion_valida())
            .withColumn("lote", F.lit(args.lote)))

        n_upserts = limpios.filter(
            F.col("op").isin(2, 4) & F.col("valido")).count()
        n_deletes = limpios.filter(F.col("op") == 1).count()
        n_descartados = limpios.filter(
            F.col("op").isin(2, 4) & ~F.col("valido")).count()

        print(f"Lote {args.lote}: {total} eventos CDC, {n_upserts} altas o "
              f"actualizaciones válidas, {n_deletes} borrados, "
              f"{n_descartados} descartados")

        if DeltaTable.isDeltaTable(spark, comun.SENSOR_SILVER):
            tabla = DeltaTable.forPath(spark, comun.SENSOR_SILVER)
            (tabla.alias("t").merge(
                limpios.alias("s"),
                "t.reading_id = s.reading_id")
                .whenMatchedDelete(condition="s.op = 1")
                .whenMatchedUpdate(
                    condition="s.op IN (2, 4) AND s.valido",
                    set={c: f"s.{c}" for c in COLS})
                .whenNotMatchedInsert(
                    condition="s.op IN (2, 4) AND s.valido",
                    values={c: f"s.{c}" for c in COLS})
                .execute())
            print("Silver actualizada con MERGE")
        else:
            creacion = (limpios
                .filter(F.col("op").isin(2, 4) & F.col("valido"))
                .select(*COLS))
            if creacion.limit(1).count() > 0:
                creacion.write.format("delta").save(comun.SENSOR_SILVER)
                print("Silver creada")
            else:
                (spark.createDataFrame([], comun.SCHEMA_SENSOR_SILVER)
                    .write.format("delta").save(comun.SENSOR_SILVER))
                print("Silver creada vacía")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
