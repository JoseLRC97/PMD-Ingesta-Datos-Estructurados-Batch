"""Tarea 1: detectar cambios CDC pendientes en sensor_readings.

Lee el último LSN procesado de la tabla Delta de checkpoint y cuenta en SQL
Server las filas de CDC posteriores. Deja el resultado en el fichero de estado
que leen las tareas siguientes. No escribe en ninguna capa.
"""
from delta.tables import DeltaTable

import comun


def ultimo_lsn(spark):
    if not DeltaTable.isDeltaTable(spark, comun.SENSOR_BRONZE_CKPT):
        (spark.createDataFrame([], comun.SCHEMA_SENSOR_CKPT)
            .write.format("delta").mode("overwrite").save(comun.SENSOR_BRONZE_CKPT))
        print("Tabla de checkpoint LSN creada (vacía)")
        return None

    fila = (spark.read.format("delta").load(comun.SENSOR_BRONZE_CKPT)
        .selectExpr("max(last_lsn) AS last_lsn").first())
    return fila["last_lsn"] if fila else None


def consulta_cdc(last_lsn):
    if last_lsn is None:
        return f"(SELECT COUNT_BIG(*) AS n FROM {comun.SENSOR_CDC_TABLE}) AS cdc_src"
    return (f"(SELECT COUNT_BIG(*) AS n FROM {comun.SENSOR_CDC_TABLE} "
            f"WHERE __$start_lsn > 0x{last_lsn}) AS cdc_src")


def main():
    args = comun.argumentos(__doc__).parse_args()
    spark = comun.crear_sesion(f"detectar-sensor-{args.lote}", cores=args.cores)

    try:
        last_lsn = ultimo_lsn(spark)
        df = spark.read.jdbc(
            url=comun.SENSOR_JDBC_URL,
            table=consulta_cdc(last_lsn),
            properties=comun.SENSOR_JDBC_PROPS,
        )
        n = int(df.first()["n"])

        print(f"Último LSN procesado: {last_lsn}")
        print(f"Cambios CDC pendientes: {n}")

        comun.escribir_estado(args.lote, {
            "lote": args.lote,
            "n_nuevos": n,
            "last_lsn": last_lsn,
        })
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
