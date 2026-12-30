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
from airflow.utils.task_group import TaskGroup
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
import requests

@dag(
    dag_id="etl_clima_process",
    description="Processo de consumo dos dados das api para o dash",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["clima", "spark"],
)
def pipeline_dados_clima():
    @task
    def consumir_api_IBGE(ds_nodash: str = None) -> str:

        bronze_dir = Path(f"/opt/airflow/data/radar/bronze/ibge/dt={ds_nodash}")
        bronze_dir.mkdir(parents=True, exist_ok=True)

        caminho = bronze_dir / "ibge.json"
        dados = requests.get(
            "https://servicodados.ibge.gov.br/api/v1/localidades/estados",
            timeout=15,
        )
        dados.raise_for_status()

        with open(caminho, "w", encoding="utf-8") as f:
            json.dump(dados.json(), f, ensure_ascii=False, indent=2)
        return str(caminho)

    @task
    def consumir_api_Meteo_clima(ds_nodash: str = None) -> str:
        with open("/opt/airflow/config/capitais_brasil.json", "r", encoding="utf-8") as json_file:
            dados_estados = json.load(json_file)

        lats = ",".join(str(c["lat"]) for c in dados_estados)
        lons = ",".join(str(c["lon"]) for c in dados_estados)

        url = "https://api.open-meteo.com/v1/forecast"

        params_ = {
            "latitude": lats,
            "longitude": lons,
            "hourly": "temperature_2m,apparent_temperature,relative_humidity_2m,windspeed_10m",
            "forecast_days": 1,
            "timezone": "America/Sao_Paulo",
        }

        bronze_dir = Path(f"/opt/airflow/data/radar/bronze/meteo_clima/dt={ds_nodash}")
        bronze_dir.mkdir(parents=True, exist_ok=True)

        caminho = bronze_dir / "meteo_clima.json"
        dados = requests.get(url, params=params_, timeout=15)
        dados.raise_for_status()

        resposta = dados.json()
        if len(resposta) != len(dados_estados):
            raise ValueError(f"Esperado {len(dados_estados)} capitais, recebido {len(resposta)}")

        registros = [
            {
                "uf": cap["uf"],
                "capital": cap["capital"],
                "lat_capital": cap["lat"],
                "lon_capital": cap["lon"],
                **item,
            }
            for cap, item in zip(dados_estados, resposta)
        ]

        with open(caminho, "w", encoding="utf-8") as f:
            json.dump(registros, f, ensure_ascii=False, indent=2)
        return str(caminho)

    @task
    def consumir_api_Meteo_air(ds_nodash: str = None) -> str:
        with open("/opt/airflow/config/capitais_brasil.json", "r", encoding="utf-8") as json_file:
            dados_estados = json.load(json_file)

        lats = ",".join(str(c["lat"]) for c in dados_estados)
        lons = ",".join(str(c["lon"]) for c in dados_estados)

        url = "https://air-quality-api.open-meteo.com/v1/air-quality"

        params_ = {
            "latitude": lats,
            "longitude": lons,
            "hourly": "pm2_5,pm10,uv_index,european_aqi",
            "forecast_days": 1,
            "timezone": "America/Sao_Paulo",
        }

        bronze_dir = Path(f"/opt/airflow/data/radar/bronze/meteo_air/dt={ds_nodash}")
        bronze_dir.mkdir(parents=True, exist_ok=True)

        caminho = bronze_dir / "meteo_ar.json"
        dados = requests.get(url, params=params_, timeout=15)
        dados.raise_for_status()

        resposta = dados.json()
        if len(resposta) != len(dados_estados):
            raise ValueError(f"Esperado {len(dados_estados)} capitais, recebido {len(resposta)}")

        registros = [
            {
                "uf": cap["uf"],
                "capital": cap["capital"],
                "lat_capital": cap["lat"],
                "lon_capital": cap["lon"],
                **item,
            }
            for cap, item in zip(dados_estados, resposta)
        ]

        with open(caminho, "w", encoding="utf-8") as f:
            json.dump(registros, f, ensure_ascii=False, indent=2)
        return str(caminho)

    with TaskGroup("processamento_prata") as prata_group:

        bronze_to_prata_api_IBGE = SparkSubmitOperator(
            task_id="api_ibge_bronze_prata",
            conn_id="spark_default",
            application="/opt/airflow/spark_jobs/bronze_to_prata_ibge.py",
            application_args=[
                "/opt/airflow/data/radar/bronze/ibge/dt={{ ds_nodash }}/",   # sys.argv[1]
                "/opt/airflow/data/radar/prata/ibge/dt={{ ds_nodash }}/",  # sys.argv[2]
            ],
        )

        bronze_to_prata_api_meteo_clima = SparkSubmitOperator(
            task_id="api_meteo_clima_bronze_prata",
            conn_id="spark_default",
            application="/opt/airflow/spark_jobs/bronze_to_prata_meteo_clima.py",
            application_args=[
                "/opt/airflow/data/radar/bronze/meteo_clima/dt={{ ds_nodash }}/",   # sys.argv[1]
                "/opt/airflow/data/radar/prata/meteo_clima/dt={{ ds_nodash }}/",  # sys.argv[2]
            ],
        )

        bronze_to_prata_api_meteo_air = SparkSubmitOperator(
            task_id="api_meteo_air_bronze_prata",
            conn_id="spark_default",
            application="/opt/airflow/spark_jobs/bronze_to_prata_meteo_air.py",
            application_args=[
                "/opt/airflow/data/radar/bronze/meteo_air/dt={{ ds_nodash }}/",   # sys.argv[1]
                "/opt/airflow/data/radar/prata/meteo_air/dt={{ ds_nodash }}/",  # sys.argv[2]
            ],
        )
    with TaskGroup("ingestao_bronze") as ingestao:
        [consumir_api_IBGE(),consumir_api_Meteo_clima(),consumir_api_Meteo_air()]
        
    ingestao >> prata_group
pipeline_dados_clima()
