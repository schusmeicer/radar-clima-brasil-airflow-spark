"""
Exemplo de referência de Job PySpark (domínio de vendas).
Mostra a estrutura completa para ser chamado via `spark-submit` ou `SparkSubmitOperator`,
sem entregar a resposta da Missão Spark de clima.

Como testar manualmente no terminal:
  docker compose exec spark-master spark-submit \
      --master spark://spark-master:7077 \
      /opt/airflow/spark_jobs/exemplo_vendas.py \
      /opt/airflow/data/raw/exemplo_vendas.json \
      /opt/airflow/data/processed/exemplo_vendas
"""

import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    # 1. Ler argumentos enviados pelo spark-submit / SparkSubmitOperator
    if len(sys.argv) < 3:
        raise ValueError("Uso: exemplo_vendas.py <caminho_entrada_json> <pasta_saida_parquet>")

    caminho_entrada = sys.argv[1]
    caminho_saida = sys.argv[2]

    # 2. Criar a SparkSession
    # Obs.: não fixamos .master("...") aqui porque o spark-submit (e o Airflow via Connection)
    # injeta o master automaticamente (--master spark://spark-master:7077).
    spark = (
        SparkSession.builder
        .appName("exemplo-processar-vendas")
        .getOrCreate()
    )

    try:
        # 3. Ler JSON bruto
        # Dica: se o JSON salvo pelo Python for uma lista [{...}, {...}], use multiline=True.
        # Se for JSON Lines (1 objeto por linha), multiline=False (padrão) também funciona.
        df = spark.read.option("multiline", "true").json(caminho_entrada)

        # 4. Criar coluna de data (YYYY-MM-DD) a partir de um timestamp ISO (ex: "2026-12-27T14:00")
        df = df.withColumn("data", F.to_date(F.col("data_hora")))

        # 5. Agrupar e agregar
        df_resumo = (
            df.groupBy("loja", "data")
            .agg(
                F.round(F.avg("valor"), 2).alias("ticket_medio"),
                F.min("valor").alias("menor_venda"),
                F.max("valor").alias("maior_venda"),
                F.count("*").alias("qtd_vendas"),
            )
            .orderBy("loja", "data")
        )

        # Mostra uma prévia nos logs do Spark/Airflow (útil para debug)
        df_resumo.show(truncate=False)

        # 6. Salvar em Parquet na camada processed
        df_resumo.write.mode("overwrite").parquet(caminho_saida)
        print(f"Parquet salvo com sucesso em: {caminho_saida}")

    finally:
        # 7. Sempre encerrar a sessão para liberar os cores do Worker!
        spark.stop()


if __name__ == "__main__":
    main()
