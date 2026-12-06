"""Tarea 4: agregaciones gold con SQL sobre silver.

Genera dos tablas Delta:

  - medias diarias de ECG y pulso por paciente
  - pacientes con pulsos anómalos (inferiores a 40 o superiores a 180)

Los valores anómalos de pulso se conservaron en silver y es aquí donde se
identifican. Gold se recalcula completo a partir de silver.
"""
from delta.tables import DeltaTable

import comun


def main():
    args = comun.argumentos(__doc__).parse_args()
    spark = comun.crear_sesion(f"gold-sensor-{args.lote}", cores=args.cores)

    try:
        if not DeltaTable.isDeltaTable(spark, comun.SENSOR_SILVER):
            print("No existe silver de sensor_readings: nada que agregar.")
            return

        silver = spark.read.format("delta").load(comun.SENSOR_SILVER)
        if silver.count() == 0:
            print("Silver está vacía: no hay agregados que calcular.")
            return

        silver.createOrReplaceTempView("sensor_readings_silver")

        medias = spark.sql("""
            SELECT paciente_id,
                   CAST(reading_timestamp AS DATE) AS fecha,
                   AVG(ecg_signal) AS avg_ecg,
                   AVG(pulse_rate) AS avg_pulso
            FROM sensor_readings_silver
            GROUP BY paciente_id, CAST(reading_timestamp AS DATE)
        """)
        (medias.write.format("delta").mode("overwrite")
            .save(comun.SENSOR_GOLD_AVG))

        anomalos = spark.sql("""
            SELECT DISTINCT paciente_id
            FROM sensor_readings_silver
            WHERE pulse_rate < 40 OR pulse_rate > 180
        """)
        (anomalos.write.format("delta").mode("overwrite")
            .save(comun.SENSOR_GOLD_ANOMALOS))

        print(f"Gold actualizada: {medias.count()} medias diarias, "
              f"{anomalos.count()} pacientes con pulsos anómalos")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
