# Missão Avançada — Conectando o Airflow ao Apache Spark

Depois de completar o [MISSOES.md](file:///c:/Users/wesll/airflow/MISSOES.md), esta missão é propositalmente **mais chatinha** e próxima do mundo real: em vez de processar tudo dentro do Airflow, você vai fazer o Airflow **orquestrar uma ferramenta externa** (um cluster **Apache Spark** rodando em outro container).

## O que você vai aprender aqui

- Separar **orquestração** (Airflow) de **processamento** (Spark).
- Customizar a imagem do Airflow com um `Dockerfile` para instalar **Providers** externos.
- Cadastrar e usar **Connections** na UI (**Admin → Connections**) sem hardcodar endereços no código.
- Usar o **`SparkSubmitOperator`** passando parâmetros dinâmicos (`{{ ds }}`) para um job PySpark.
- Trabalhar com camadas de dados (**raw → processed** em **Parquet**), simulando um mini Data Lake local.
- Acompanhar o mesmo pipeline em **duas interfaces**: Airflow UI (`:8080`) e Spark Master UI (`:8081`).

---

## Arquitetura da Missão

```text
[Open-Meteo API]
       │
       ▼
 (1) Task Python no Airflow (@task)
     Baixa previsão horária (7 dias) de 3 cidades
     Salva JSON bruto em: /opt/airflow/data/raw/clima_{{ ds }}.json
       │
       ▼
 (2) SparkSubmitOperator no Airflow ───────► [Cluster Spark externo]
     Envia spark_jobs/processar_clima.py      Lê o JSON bruto
     via Connection "spark_default"           Calcula média, mín e máx por cidade/dia
                                              Salva em Parquet: /opt/airflow/data/processed/clima_{{ ds }}/
       │
       ▼
 (3) Task Python no Airflow (@task)
     Valida se o Parquet foi gerado e registra o resumo no log
```

### API sugerida (com mais volume de dados para o Spark)
A mesma **Open-Meteo**, mas pedindo dados **horários** (`hourly`) em vez de só o clima atual (retorna ~168 registros por cidade):

```text
https://api.open-meteo.com/v1/forecast?latitude=-23.55&longitude=-46.63&hourly=temperature_2m,windspeed_10m
```

---

## Etapa 1 — Preparar o ambiente externo (Docker + Provider)

Esta é a primeira parte "chatinha" da vida real: o Airflow puro não vem com Java nem com o provider do Spark instalados.

**Sua tarefa:**
1. Criar duas pastas novas no projeto:
   - `data/` (vai simular um Data Lake compartilhado entre o Airflow e o Spark — montado nos dois containers!).
   - `spark_jobs/` (onde ficam os scripts PySpark, separados da pasta `dags/`).
2. Criar um `Dockerfile` na raiz estendendo `apache/airflow:2.10.5` para instalar:
   - Java (`openjdk-17-jre-headless`) — necessário para o `spark-submit`.
   - Os pacotes Python `apache-airflow-providers-apache-spark` e `pyspark`.
3. Atualizar o `docker-compose.yaml` para:
   - Usar `build: .` (sua imagem customizada) nos serviços do Airflow e montar `./data` e `./spark_jobs`.
   - Adicionar dois serviços novos na mesma rede: **`spark-master`** (expondo a UI na porta `8081` e o master na `7077`) e **`spark-worker`** (conectado ao master), também montando `./data` e `./spark_jobs` nos mesmos caminhos.
4. Subir tudo com `docker compose up -d --build`.

**Critério de conclusão:**
- [ ] http://localhost:8080 abre o Airflow normalmente.
- [ ] http://localhost:8081 abre a **Spark Master UI** mostrando **1 Alive Worker**.

---

## Etapa 2 — Configurar a Connection no Airflow (sem hardcode)

Em produção, você nunca coloca `spark://spark-master:7077` hardcoded dentro da DAG.

**Sua tarefa:**
1. No portal do Airflow, vá em **Admin → Connections** e crie uma nova conexão:
   - **Connection Id:** `spark_default`
   - **Connection Type:** `Spark`
   - **Host:** `spark://spark-master`
   - **Port:** `7077`
2. Salve e confirme que ela aparece na lista.

**Critério de conclusão:**
- [ ] A conexão `spark_default` existe em **Admin → Connections**.

---

## Etapa 3 — Escrever o Job PySpark separado (`spark_jobs/processar_clima.py`)

O script Spark não sabe que o Airflow existe — ele é um programa PySpark independente que recebe argumentos pela linha de comando (`sys.argv`).

**Sua tarefa:**
Criar `spark_jobs/processar_clima.py` que:
1. Recebe dois argumentos: caminho do arquivo de entrada (`raw`) e pasta de saída (`processed`).
2. Cria uma `SparkSession`.
3. Lê o JSON bruto gerado pela primeira task.
4. Agrupa por **cidade** e **data** (pegando apenas `YYYY-MM-DD` do timestamp horário) e calcula:
   - `temp_media`
   - `temp_min`
   - `temp_max`
   - `vento_medio`
5. Escreve o resultado em formato **Parquet** (`mode("overwrite")`) na pasta de saída.
6. Encerra a `SparkSession` com `spark.stop()`.

> Dica: teste o script manualmente com `docker compose exec spark-master spark-submit ...` antes de plugar no Airflow — isso te ajuda a isolar se um eventual erro é do Spark ou do Airflow!

---

## Etapa 4 — Orquestrar tudo na DAG (`dags/missao_spark.py`)

**Sua tarefa:**
Criar uma DAG que conecta as 3 etapas:
1. **`extrair_dados_horarios` (`@task`):**
   - Busca a previsão horária de 3 cidades (SP, RJ, Curitiba) na Open-Meteo.
   - Monta uma lista de registros (`cidade`, `timestamp`, `temperatura`, `vento`) e salva em `/opt/airflow/data/raw/clima_{{ ds }}.json` (usando `ds` recebido pelo contexto da task).
2. **`processar_com_spark` (`SparkSubmitOperator`):**
   - Usa `conn_id="spark_default"`.
   - Aponta `application="/opt/airflow/spark_jobs/processar_clima.py"`.
   - Passa os caminhos dinâmicos em `application_args`:
     - `"/opt/airflow/data/raw/clima_{{ ds }}.json"`
     - `"/opt/airflow/data/processed/clima_{{ ds }}"`
3. **`validar_saida` (`@task`):**
   - Verifica se a pasta `/opt/airflow/data/processed/clima_{{ ds }}` existe e contém arquivos `.parquet` (se não existir, levanta um `FileNotFoundError` para falhar a DAG!).
   - Imprime no log quantos arquivos Parquet foram gerados e o tamanho total.

**Critério de conclusão:**
- [ ] A DAG roda inteira verde no Airflow (`extrair_dados_horarios` → `processar_com_spark` → `validar_saida`).
- [ ] Na **Spark Master UI** (`http://localhost:8081`), aparece sua aplicação em **Completed Applications**.
- [ ] Na pasta real do Windows (`c:\Users\wesll\airflow\data\processed\`), os arquivos `.parquet` foram criados.

---

## Desafio Extra (Nível Produção)

Se quiser fechar com chave de ouro:
- Adicione um **`FileSensor`** (ou `@task.sensor`) entre a extração e o `SparkSubmitOperator` verificando se o arquivo `/opt/airflow/data/raw/clima_{{ ds }}.json` realmente existe antes de disparar o Spark.
- Faça um **Backfill / re-execução** mudando a data lógica ou limpando (**Clear**) apenas a task `processar_com_spark` para ver o Spark reprocessar os dados já salvos na camada `raw` sem chamar a API novamente!

---

Quando chegar nessa missão e quiser ajuda para debugar o `Dockerfile`, a rede Docker ou o `SparkSubmitOperator`, só chamar!
