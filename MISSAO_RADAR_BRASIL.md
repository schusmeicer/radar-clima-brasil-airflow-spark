# Projeto de Portfólio — Radar de Risco Climático & Qualidade do Ar (27 Capitais do Brasil)

**Objetivo do projeto:** construir um produto de dados completo de ponta a ponta — da ingestão de **3 APIs públicas** até um **mapa interativo do Brasil** e **alertas automáticos** — usando **Apache Airflow** (orquestração), **Apache Spark / PySpark** (processamento distribuído), **Parquet em camadas** e **Streamlit** (dashboard).

> **Por que esse projeto funciona para RH e para Tech Leads?**
> - **Por fora (RH / LinkedIn):** um produto visual e fácil de entender em 5 segundos (mapa colorido de risco nas 27 capitais + ranking + alerta real chegando no Discord).
> - **Por dentro (Tech Lead):** arquitetura real de Engenharia de Dados (3 fontes heterogêneas, camadas `bronze → silver → gold`, PySpark com `join` + `arrays_zip` + regras de negócio, Data Quality, Airflow com `TaskGroup` + `SparkSubmitOperator` + `@task.branch` + `Connections`/`Variables` e idempotência com `{{ ds }}`).

---

## Arquitetura do Fluxo

```text
  [1. IBGE API]          [2. Open-Meteo Forecast]       [3. Open-Meteo Air Quality]
  (UFs e Regiões)        (Temp, Sensação, Umidade)      (PM2.5, PM10, UV, AQI)
        │                           │                              │
        └───────────────────────────┼──────────────────────────────┘
                                    ▼
                 (Airflow: 3 tasks de ingestão em paralelo)
                 Salva JSON bruto na camada BRONZE:
                 data/radar/bronze/dt={{ ds }}/{ibge,clima,ar}.json
                                    │
                                    ▼
                 (Airflow: SparkSubmitOperator -> Cluster Spark)
                 Job PySpark: spark_jobs/radar_transformacao.py
                   • Limpa, explode arrays e tipa -> camada SILVER (Parquet)
                   • Faz JOIN das 3 fontes por UF/capital
                   • Calcula Score de Risco (0-100) + Nível (BAIXO..CRITICO)
                   • Salva tabela analítica -> camada GOLD (Parquet)
                                    │
                                    ▼
                 (Airflow: Data Quality @task)
                 Valida: 27 capitais, zero nulos críticos, ranges válidos
                                    │
                                    ▼
                 (Airflow: @task.branch -> Alerta)
                   ├─ Se houver capital em risco ALTO/CRITICO -> Envia Webhook Discord
                   └─ Caso contrário -> Registra "Dia tranquilo" no log
                                    │
                                    ▼
                 (Dashboard Streamlit lendo da camada GOLD)
                 Mapa interativo do Brasil + KPIs + Ranking + Histórico por data
```

---

## As 3 APIs (100% grátis e sem API Key)

1. **IBGE — Estados e Regiões:**
   ```text
   https://servicodados.ibge.gov.br/api/v1/localidades/estados
   ```
2. **Open-Meteo Forecast (Clima horário):**
   ```text
   https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&hourly=temperature_2m,apparent_temperature,relative_humidity_2m,windspeed_10m&forecast_days=1&timezone=America/Sao_Paulo
   ```
3. **Open-Meteo Air Quality (Qualidade do Ar + UV):**
   ```text
   https://air-quality-api.open-meteo.com/v1/air-quality?latitude={lat}&longitude={lon}&hourly=pm2_5,pm10,uv_index,european_aqi&forecast_days=1&timezone=America/Sao_Paulo
   ```

---

## Missão 1 — Catálogo das 27 Capitais + Ingestão Paralela (Camada Bronze)

**Objetivo:** criar a base do projeto e a primeira metade da DAG no Airflow coletando as **3 fontes em paralelo** e salvando na camada **Bronze** particionada por data lógica (`dt={{ ds }}`).

**O que você vai construir:**
1. Criar um arquivo de referência com as 27 capitais do Brasil (`uf`, `capital`, `lat`, `lon`) — por exemplo em `config/capitais_brasil.json`.
2. Criar a nova DAG `dags/radar_clima_brasil.py` (com `dag_id="radar_clima_brasil"`).
3. Implementar **3 tasks em paralelo** (dica: agrupe-as dentro de um `TaskGroup(group_id="ingestao_bronze")`):
   - `extrair_ibge`: chama a API do IBGE e salva em `/opt/airflow/data/radar/bronze/dt={ds}/ibge.json`.
   - `extrair_clima`: consulta a Open-Meteo Forecast para as 27 capitais (juntando a `uf` e `capital` no registro) e salva em `.../dt={ds}/clima.json`.
   - `extrair_qualidade_ar`: consulta a Open-Meteo Air Quality para as 27 capitais e salva em `.../dt={ds}/ar.json`.

> **Dica de performance:** a Open-Meteo aceita listas de coordenadas separadas por vírgula (`latitude=-23.55,-22.90,...&longitude=-46.63,-43.17,...`) em **1 única requisição HTTP** (retorna uma lista de 27 objetos JSON!), ou você pode fazer um loop com `timeout=15` — testar a chamada em lote deixa a task 20× mais rápida!

**Critérios de conclusão:**
- [ ] No **Graph**, as 3 tasks de extração rodam em paralelo dentro do grupo `ingestao_bronze`.
- [ ] Após disparar a DAG, os 3 arquivos (`ibge.json`, `clima.json`, `ar.json`) existem em `data/radar/bronze/dt=YYYY-MM-DD/`.
- [ ] A DAG roda sem erros de importação e é idempotente (rodar de novo sobrescreve a mesma partição `dt={{ ds }}`).

**Conceitos de portfólio:** multi-source ingestion, `TaskGroup`, camada Bronze imutável, particionamento por `dt={{ ds }}`.

---

## Missão 2 — Transformação & Join no PySpark (Camadas Silver e Gold)

**Objetivo:** escrever o job PySpark desacoplado (`spark_jobs/radar_transformacao.py`) que lê os 3 JSONs da Bronze, trata e une tudo, calcula o **Score de Risco Ambiental** e grava **Silver** e **Gold** em Parquet.

**O que você vai construir:**
1. Receber argumentos via `sys.argv` (ou `argparse`): pasta `bronze_dir`, pasta `silver_dir` e pasta `gold_dir` (passados pela DAG com `{{ ds }}`).
2. **Camada Silver (dados horários limpos):**
   - Ler `clima.json` e `ar.json`, usar `F.arrays_zip` + `F.explode` para transformar em linhas horárias limpas e tipadas.
   - Salvar em Parquet na `silver_dir` (`clima_horario` e `ar_horario`).
3. **Camada Gold (tabela analítica pronta pro Dashboard):**
   - Agregar por `uf` / `capital` / `data`:
     - `temp_media`, `temp_max`, `sensacao_max`, `umidade_min`, `vento_max`
     - `pm25_medio`, `pm25_max`, `uv_max`, `aqi_max`
   - Fazer **`JOIN`** com os dados tratados do `ibge.json` para enriquecer com `estado` e `regiao` (Norte, Nordeste, Centro-Oeste, Sudeste, Sul).
   - Criar a **regra de negócio do Score de Risco (0 a 100)** combinando os 3 fatores (exemplo de pesos sugerido — você pode ajustar!):
     - **Calor (até 40 pts):** quanto maior a `sensacao_max` acima de 28 °C, maior a pontuação.
     - **Poluição PM2.5 (até 40 pts):** baseado nos limites da OMS (`pm25_medio` acima de 15 / 35 / 55 µg/m³).
     - **Radiação UV (até 20 pts):** baseado na escala de índice UV (`uv_max` acima de 6 / 8 / 11).
   - Classificar em `nivel_risco`: `BAIXO` (< 30), `MODERADO` (30–54), `ALTO` (55–74), `CRITICO` (>= 75), e criar uma coluna `motivo_principal` (ex: `"Calor extremo"`, `"Qualidade do ar"` ou `"Radiação UV"`).
   - Salvar o resultado final em Parquet na `gold_dir`.

**Critérios de conclusão:**
- [ ] O job roda via `SparkSubmitOperator` usando a Connection `spark_default` (aparece em *Completed Applications* no `http://localhost:8081`).
- [ ] A tabela Gold contém exatamente **27 linhas** (1 por capital), com `regiao`, métricas de clima/ar, `score_risco` e `nivel_risco`.
- [ ] Os arquivos `.parquet` aparecem nas pastas `data/radar/silver/` e `data/radar/gold/`.

**Conceitos de portfólio:** Medallion (`Bronze → Silver → Gold`), `arrays_zip` + `explode`, `JOIN` entre múltiplas fontes, regras de negócio / scoring no PySpark, escrita em Parquet.

---

## Missão 3 — Data Quality Gate (Qualidade de Dados no Pipeline)

**Objetivo:** impedir que dados quebrados cheguem ao alerta ou ao dashboard — padrão obrigatório em pipelines de produção.

**O que você vai construir:**
Adicionar uma `@task` chamada `validar_qualidade_gold` logo após o `SparkSubmitOperator` que lê o Parquet da Gold (com `pandas`/`pyarrow` ou `pyspark`) e valida:
1. **Completude:** existem exatamente **27 capitais**?
2. **Nulos:** alguma coluna crítica (`uf`, `regiao`, `temp_max`, `score_risco`) veio nula?
3. **Domínio / Sanidade:** `score_risco` está entre `0` e `100`? `temp_max` está numa faixa fisicamente possível (`-10` a `55 °C`)? `pm25_medio >= 0`?
4. Se qualquer regra falhar, levantar um `ValueError` detalhado para falhar a DAG e bloquear o envio de alertas falsos!

**Critérios de conclusão:**
- [ ] A task imprime um relatório limpo de qualidade nos Logs e fica verde quando tudo está válido.
- [ ] Você simulou 1 falha de qualidade (ex: exigir 28 capitais temporariamente) para confirmar que o gate realmente bloqueia o pipeline.

**Conceitos de portfólio:** Data Quality / Circuit Breaker, contratos de dados.

---

## Missão 4 — Decisão & Alerta Automático (Branch + Webhook Discord)

**Objetivo:** transformar dados processados em **ação automática** — o ponto que brilha nos prints do LinkedIn!

**O que você vai construir:**
1. Configurar a URL do Webhook do Discord como uma **Variable sensível** na UI do Airflow (ex: `discord_webhook_secret` — assim o Airflow mascara com `***` e nada vai pro Git!).
2. Criar uma `@task.branch` (`avaliar_alertas`) que lê o Parquet da Gold:
   - Se houver pelo menos 1 capital com `nivel_risco` em `["ALTO", "CRITICO"]` (ou acima de um limite vindo de uma `Variable`), retorna `"enviar_alerta_discord"`.
   - Caso contrário, retorna `"registrar_dia_tranquilo"`.
3. Na task `enviar_alerta_discord`: montar uma mensagem formatada com o **Top 5 capitais mais críticas do dia** (capital, UF, temperatura, PM2.5, UV e score) e disparar um `requests.post(webhook_url, json={"content": mensagem})`.
4. Finalizar com uma task de encerramento usando `trigger_rule="none_failed_min_one_success"`.

**Critérios de conclusão:**
- [ ] A mensagem formatada realmente chegou no seu canal do Discord (tire um print para o README/LinkedIn!).
- [ ] A URL do Webhook **não** está hardcoded no código Python.
- [ ] O fluxo completo (`ingestao_bronze` → `processar_spark` → `validar_qualidade_gold` → `avaliar_alertas` → branch → `finalizar`) roda 100% verde.

**Conceitos de portfólio:** Data-to-Action, `@task.branch`, `trigger_rule`, gestão segura de secrets no Airflow.

---

## Missão 5 — Dashboard Interativo com Mapa do Brasil (Streamlit)

**Objetivo:** criar a "vitrine" visual do projeto — o que faz recrutadores, RH e gestores entenderem o valor do seu trabalho em 5 segundos.

**O que você vai construir:**
1. Criar `dashboard/app.py` em **Streamlit** + **Plotly** lendo diretamente os Parquets da camada **Gold** (`data/radar/gold/`).
2. Componentes essenciais na tela:
   - **Seletor de data** (lendo todas as partições `dt=*` disponíveis) e **filtro por Região** (Norte, Nordeste, Centro-Oeste, Sudeste, Sul).
   - **4 Cards de KPI no topo:** Capital mais crítica, Maior temperatura/sensação, Pior qualidade do ar (PM2.5), Total de capitais em alerta.
   - **Mapa interativo do Brasil** (`plotly.express.scatter_geo` ou `scatter_mapbox` usando `lat`/`lon` das 27 capitais, tamanho da bolha = `score_risco`, cor = `nivel_risco`).
   - **Tabela/Ranking** ordenada do maior pro menor risco + gráfico de barras comparando as **5 Regiões do Brasil**.
3. (Opcional, mas muito legal) Subir o Streamlit como mais um serviço no `docker-compose.yaml` na porta `8501` — assim qualquer pessoa roda o projeto inteiro (Airflow + Spark + Dashboard) com um único `docker compose up`!

**Critérios de conclusão:**
- [ ] O dashboard abre em `http://localhost:8501` mostrando o mapa do Brasil colorido e o ranking das 27 capitais.
- [ ] Ao rodar a DAG no Airflow para uma nova data, o dashboard já enxerga os novos dados automaticamente.

**Conceitos de portfólio:** Data Product, visualização geoespacial, entrega ponta a ponta.

---

## Missão 6 — Acabamento de Portfólio (Testes + GitHub + README)

**Objetivo:** deixar o repositório com cara de projeto profissional pronto para enviar em processos seletivos e postar no LinkedIn.

**O que você vai construir:**
1. Criar 1 arquivo de testes unitários com `pytest` (`tests/test_scoring.py`) testando a lógica de cálculo de `score_risco` e classificação `BAIXO/MODERADO/ALTO/CRITICO`.
2. Organizar um repositório Git limpo (`.gitignore` ignorando `data/`, `logs/`, `.env`, `.venv/`).
3. Escrever um `README.md` matador contendo:
   - Problema resolvido em 2 parágrafos.
   - Diagrama da arquitetura.
   - Prints reais: **Airflow Graph**, **Spark Master UI**, **Dashboard com Mapa do Brasil** e **Alerta no Discord**.
   - Instruções claras de como rodar localmente (`docker compose up -d`).

**Critérios de conclusão:**
- [ ] `pytest` passando 100% verde.
- [ ] Repositório publicado no GitHub sem nenhuma credencial/webhook vazado.
- [ ] Prints prontos para o post no LinkedIn!

---

> **Como vamos trabalhar:** você faz cada missão no seu ritmo e me chama quando terminar (ou travar em qualquer parte) — eu reviso seu código, valido a execução no Airflow/Spark e dou dicas de melhoria sem fazer no seu lugar! 🚀
