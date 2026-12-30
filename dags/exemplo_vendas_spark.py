"""
DAG de exemplo (domínio de vendas) demonstrando a integração Airflow + Spark.
Use como referência para montar a sua DAG da Missão Spark (dags/missao_spark.py).

Fluxo:
  gerar_json_bruto (@task) -> processar_vendas_spark (SparkSubmitOperator) -> validar_parquet (@task)
"""

import json
from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


@dag(
    dag_id="exemplo_vendas_spark",
    description="Exemplo de referência: Airflow orquestrando um job PySpark externo",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["exemplo", "spark"],
)
def pipeline_vendas():
    @task
    def gerar_json_bruto(ds: str = None) -> str:
        """Simula a camada raw salvando um JSON na pasta compartilhada /opt/airflow/data/raw."""
        raw_dir = Path("/opt/airflow/data/raw")
        raw_dir.mkdir(parents=True, exist_ok=True)

        dados_mock = [
            {"loja": "SP-Centro", "data_hora": f"{ds}T09:15", "valor": 120.50},
            {"loja": "SP-Centro", "data_hora": f"{ds}T14:30", "valor": 250.00},
            {"loja": "RJ-Barra", "data_hora": f"{ds}T10:00", "valor": 89.90},
            {"loja": "RJ-Barra", "data_hora": f"{ds}T18:45", "valor": 310.00},
            {"loja": "CWB-Batel", "data_hora": f"{ds}T11:20", "valor": 175.00},
        ]

        caminho = raw_dir / f"vendas_{ds}.json"
        with open(caminho, "w", encoding="utf-8") as f:
            json.dump(dados_mock, f, ensure_ascii=False, indent=2)

        print(f"JSON bruto salvo em: {caminho} ({len(dados_mock)} registros)")
        return str(caminho)

    # Ponte Airflow -> Spark usando a Connection cadastrada em Admin -> Connections
    processar_spark = SparkSubmitOperator(
        task_id="processar_vendas_spark",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/exemplo_vendas.py",
        application_args=[
            "/opt/airflow/data/raw/vendas_{{ ds }}.json",   # sys.argv[1]
            "/opt/airflow/data/processed/vendas_{{ ds }}",  # sys.argv[2]
        ],
    )

    @task
    def validar_parquet(ds: str = None) -> None:
        """Confere se o Spark realmente gerou os arquivos .parquet na camada processed."""
        pasta_saida = Path(f"/opt/airflow/data/processed/vendas_{ds}")
        arquivos = list(pasta_saida.glob("*.parquet"))

        if not arquivos:
            raise FileNotFoundError(f"Nenhum arquivo .parquet encontrado em {pasta_saida}")

        tamanho_total = sum(a.stat().st_size for a in arquivos)
        print(f"Validação OK! {len(arquivos)} arquivo(s) Parquet em {pasta_saida} ({tamanho_total} bytes)")

    gerar_json_bruto() >> processar_spark >> validar_parquet()


pipeline_vendas()
