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
                        F.col("hourly.temperature_2m").alias("temperature_2m"),
                        F.col("hourly.apparent_temperature").alias("apparent_temperature"),
                        F.col("hourly.relative_humidity_2m").alias("relative_humidity_2m"),
                        F.col("hourly.windspeed_10m").alias("windspeed_10m"),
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
                F.col("registro_horario.temperature_2m").cast("double").alias("temperatura_c"),
                F.col("registro_horario.apparent_temperature").cast("double").alias("sensacao_termica_c"),
                F.col("registro_horario.relative_humidity_2m").cast("int").alias("umidade_relativa_pct"),
                F.col("registro_horario.windspeed_10m").cast("double").alias("vento_kmh"),
                F.current_timestamp().alias("data_inclusao_sistema"),
            )
        )

        df_silver_clima.write.mode("overwrite").parquet(caminho_saida)
        print(f"Parquet salvo com sucesso em: {caminho_saida}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
