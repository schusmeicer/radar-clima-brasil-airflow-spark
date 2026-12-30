
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    if len(sys.argv) < 3:
        raise ValueError("Uso: bronze_to_prata_ibge.py <caminho_entrada_json> <pasta_saida_parquet>")

    caminho_entrada = sys.argv[1]
    caminho_saida = sys.argv[2]


    spark = (
        SparkSession.builder
        .appName("bronze_to_prata_ibge")
        .getOrCreate()
    )

    try:

        df = spark.read.option("multiline", "true").json(caminho_entrada)

        df_estados = df.select(
            F.col("nome").cast("string").alias("estado"),
            F.col("sigla").cast("string").alias("uf"),
            F.col("regiao.nome").cast("string").alias("regiao"),
            F.col("regiao.sigla").cast("string").alias("sigla_regiao"),
            F.current_timestamp().alias("data_inclusao_sistema"),
        )

        df_estados.write.mode("overwrite").parquet(caminho_saida)
        print(f"Parquet salvo com sucesso em: {caminho_saida}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
