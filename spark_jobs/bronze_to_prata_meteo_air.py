import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    if len(sys.argv) < 3:
        raise ValueError("Uso: bronze_to_prata_meteo_clima.py <caminho_entrada_json> <pasta_saida_parquet>")

    caminho_entrada = sys.argv[1]
    caminho_saida = sys.argv[2]

    spark = (
        SparkSession.builder
        .appName("bronze_to_prata_meteo_clima")
        .getOrCreate()
    )

    try:
        df = spark.read.option("multiline", "true").json(caminho_entrada)

        df_explodido = (
            df.withColumn(
                "registro_horario",
                F.explode(
                    F.arrays_zip(
                        F.col("hourly.time").alias("time"),
                        F.col("hourly.pm10").alias("pm10"),
                        F.col("hourly.pm2_5").alias("pm2_5"),
                        F.col("hourly.european_aqi").alias("european_aqi"),
                        F.col("hourly.uv_index").alias("uv_index"),
                    )
                ),
            )
        )


        df_silver_clima = (
            df_explodido
            .withColumn("data_hora", F.to_timestamp(F.col("registro_horario.time"), "yyyy-MM-dd'T'HH:mm"))
            .select(
                F.col("uf").cast("string").alias("uf"),
                F.col("capital").cast("string").alias("capital"),
                F.col("lat_capital").cast("double").alias("lat_capital"),
                F.col("lon_capital").cast("double").alias("lon_capital"),
                F.col("latitude").cast("double").alias("latitude_grid"),
                F.col("longitude").cast("double").alias("longitude_grid"),
                F.col("elevation").cast("double").alias("elevacao_m"),
                F.col("timezone").cast("string").alias("timezone"),
                F.col("data_hora"),
                F.to_date(F.col("data_hora")).alias("data"),
                F.hour(F.col("data_hora")).alias("hora"),
                F.col("registro_horario.pm10").cast("double").alias("pm10"),
                F.col("registro_horario.pm2_5").cast("double").alias("pm2_5"),
                F.col("registro_horario.european_aqi").cast("long").alias("european_aqi"),
                F.col("registro_horario.uv_index").cast("double").alias("uv_index"),
                F.current_timestamp().alias("data_inclusao_sistema"),
            )
        )

        df_silver_clima.write.mode("overwrite").parquet(caminho_saida)
        print(f"Parquet salvo com sucesso em: {caminho_saida}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
