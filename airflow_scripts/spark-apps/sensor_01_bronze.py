"""Tarea 2: ingesta de eventos CDC en bronze.

Bronze conserva los eventos CDC tal y como llegan (INSERT, UPDATE y DELETE),
incluidas las imágenes anterior y posterior de los UPDATE. La lectura es
incremental por LSN: solo se traen las filas posteriores al último LSN guardado
en el checkpoint.

El checkpoint se actualiza únicamente después de que la escritura Delta en
bronze haya terminado correctamente.
"""
from pyspark.sql import functions as F

import comun


def consulta_cdc(last_lsn):
    if last_lsn is None:
        return f"(SELECT * FROM {comun.SENSOR_CDC_TABLE}) AS cdc_src"
    return (f"(SELECT * FROM {comun.SENSOR_CDC_TABLE} "
            f"WHERE __$start_lsn > 0x{last_lsn}) AS cdc_src")


def main():
    args = comun.argumentos(__doc__).parse_args()
    estado = comun.leer_estado(args.lote)

    if estado.get("n_nuevos", 0) == 0:
        print("No hay cambios CDC pendientes: nada que hacer.")
        return

    spark = comun.crear_sesion(f"bronze-sensor-{args.lote}", cores=args.cores)
    try:
        df = spark.read.jdbc(
            url=comun.SENSOR_JDBC_URL,
            table=consulta_cdc(estado.get("last_lsn")),
            properties=comun.SENSOR_JDBC_PROPS,
        )

        eventos = (df
            .withColumnRenamed("__$start_lsn", "start_lsn")
            .withColumnRenamed("__$seqval", "seqval")
            .withColumnRenamed("__$operation", "op")
            .select(
                F.col("start_lsn"),
                F.col("seqval"),
                F.col("op").cast("int").alias("op"),
                F.col("reading_id").cast("int").alias("reading_id"),
                F.col("paciente_id").cast("int").alias("paciente_id"),
                F.col("reading_timestamp").cast("timestamp").alias("reading_timestamp"),
                F.col("ecg_signal").cast("double").alias("ecg_signal"),
                F.col("pulse_rate").cast("int").alias("pulse_rate"),
            )
            .withColumn("lote", F.lit(args.lote))
            .withColumn("ingest_time", F.current_timestamp())
            .persist())

        try:
            filas = eventos.count()
            if filas == 0:
                print("CDC no devolvió filas: nada que hacer.")
                return

            nuevo_lsn = (eventos
                .select(F.max(F.hex(F.col("start_lsn"))).alias("lsn"))
                .first()["lsn"])

            (eventos.write.format("delta").mode("append")
                .option("mergeSchema", "true").save(comun.SENSOR_BRONZE))

            print(f"Ingestados {filas} eventos CDC en bronze (lote {args.lote})")

            if nuevo_lsn is not None:
                (spark.createDataFrame([(nuevo_lsn,)], comun.SCHEMA_SENSOR_CKPT)
                    .write.format("delta").mode("append")
                    .save(comun.SENSOR_BRONZE_CKPT))
                print(f"Checkpoint actualizado a LSN {nuevo_lsn}")
        finally:
            eventos.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
