# Missões Práticas de Apache Airflow

Objetivo: aprender os conceitos fundamentais do Airflow construindo um pipeline simples passo a passo, **sem código complicado** — o foco é dominar a ferramenta, a interface e o jeito "Airflow" de pensar.

## API escolhida (aberta, grátis e sem API key)

Vamos usar a **Open-Meteo API** (clima em tempo real):

```text
https://api.open-meteo.com/v1/forecast?latitude=-23.55&longitude=-46.63&current_weather=true
```

Exemplo de resposta JSON:
```json
{
  "current_weather": {
    "temperature": 24.5,
    "windspeed": 11.2,
    "time": "2026-12-13T22:00"
  }
}
```

> Dica: a biblioteca `requests` já vem instalada na imagem oficial do Airflow (você também pode usar `urllib.request` do Python padrão).

---

## Missão 1 — Seu primeiro "Hello World" com API

**Objetivo:** criar sua primeira DAG do zero em `dags/missao_clima.py` com **1 única task** que chama a API da Open-Meteo para São Paulo (`lat=-23.55, lon=-46.63`) e dá `print` na temperatura atual.

**Requisitos:**
- Usar `@dag` e `@task`.
- Configurar `schedule=None` (para rodar só quando você clicar) e `catchup=False`.
- Adicionar uma tag sua, ex: `tags=["missao"]`.

**Critério de conclusão (na UI em http://localhost:8080):**
- [ ] A DAG aparece na lista sem erro de importação.
- [ ] Você ativou (despausou) e disparou manualmente (**Trigger DAG**).
- [ ] Abriu a aba **Grid**, clicou no quadradinho verde e viu a temperatura impressa na aba **Logs**.

**Conceitos treinados:** `@dag`, `@task`, `schedule`, `catchup`, auto-detecção da pasta `dags/`, Grid View e Logs.

---

## Missão 2 — Quebrando em ETL + XCom

**Objetivo:** dividir a DAG em **3 tasks sequenciais**:
1. `extrair_clima`: chama a API e retorna o dicionário com `temperature` e `windspeed`.
2. `transformar_clima`: recebe esse dicionário da task anterior, calcula a temperatura em Fahrenheit (`c * 9/5 + 32`) e retorna um novo dicionário formatado.
3. `exibir_resumo`: recebe o resultado transformado e imprime uma frase bonita no log incluindo a data lógica da execução (`ds`).

**Critério de conclusão:**
- [ ] Na aba **Graph**, aparecem 3 caixinhas ligadas em sequência (`extrair` → `transformar` → `exibir`).
- [ ] Na aba **Grid**, você clicou em `extrair_clima` e conferiu o valor salvo na aba **XCom**.
- [ ] O log de `exibir_resumo` mostra a data da execução (`ds`).

**Conceitos treinados:** quebra em etapas (ETL), passagem de dados entre tasks via **XCom**, injeção de contexto (`ds` / `logical_date`).

---

## Missão 3 — Paralelismo (Fan-out / Fan-in)

**Objetivo:** em vez de consultar só São Paulo, consultar **3 cidades em paralelo** e depois consolidar tudo em uma única task.

Sugestão de coordenadas:
- São Paulo: `lat=-23.55, lon=-46.63`
- Rio de Janeiro: `lat=-22.90, lon=-43.17`
- Curitiba: `lat=-25.42, lon=-49.27`

**Requisitos:**
- Criar uma task de extração para cada cidade (ou reutilizar a mesma `@task` chamando com `.override(task_id="...")` — vale testar!).
- As 3 extrações devem rodar **ao mesmo tempo** (em paralelo).
- Criar uma task `consolidar_cidades` que recebe os 3 resultados e descobre qual cidade está mais quente e a média de temperatura.

**Critério de conclusão:**
- [ ] Na aba **Graph**, o desenho forma um "leque" (3 tasks paralelas convergindo para `consolidar_cidades`).
- [ ] `consolidar_cidades` só inicia depois que todas as 3 terminam.

**Conceitos treinados:** execução paralela, fan-out / fan-in, `.override(task_id=...)`.

---

## Missão 4 — Decisão no Fluxo (`@task.branch` + Trigger Rules)

**Objetivo:** adicionar um `if/else` no grafo (igual ao `Choice` do AWS Step Functions) com base na maior temperatura encontrada.

**Requisitos:**
- Criar uma task com **`@task.branch`** que recebe o resumo consolidado:
  - Se a maior temperatura for `>= 25`, retorna `"alerta_calor"`.
  - Caso contrário, retorna `"clima_ameno"`.
- Criar as duas tasks (`alerta_calor` e `clima_ameno`), cada uma imprimindo uma mensagem diferente.
- Criar uma task `finalizar` depois das duas (com `@task.bash` dando um `echo "Pipeline finalizado!"`).
- **Pegadinha proposital:** observe o que acontece com `finalizar` na primeira vez (ela vai ficar *Skipped*!). Pesquise/configure `trigger_rule="none_failed_min_one_success"` nela para que ela rode sempre, independente do caminho escolhido.

**Critério de conclusão:**
- [ ] Uma das branches fica **verde (Success)** e a outra fica **rosa (Skipped)**.
- [ ] A task `finalizar` roda com sucesso mesmo com uma das branches pulada.

**Conceitos treinados:** `@task.branch`, status *Skipped*, `trigger_rule`, `@task.bash`.

---

## Missão 5 — `Variables`, Retries e Recuperação de Falha (`Clear`)

**Objetivo:** tirar configurações do código e aprender a lidar com falhas na prática.

**Parte A — Variables:**
- Na interface web, vá em **Admin → Variables** e crie uma variável chamada `temperatura_alerta` com valor `25`.
- No código da sua task de branch, leia esse valor usando `Variable.get("temperatura_alerta", default_var=25)` em vez de deixar `25` fixo no código.
- Mude o valor na UI (ex: para `10` ou `40`) e rode a DAG de novo sem editar o Python para ver o caminho mudar!

**Parte B — Falha, Retry e Clear:**
- Configure `retries=2` e `retry_delay=timedelta(seconds=10)` na DAG.
- Coloque um erro proposital (`raise ValueError("Simulando falha!")`) dentro da task `consolidar_cidades`.
- Rode a DAG e acompanhe na UI ela ficar **amarela/laranja (Up for retry)** e depois **vermelha (Failed)**.
- Remova o `raise ValueError(...)`, salve o arquivo, volte na **Grid View**, clique na caixinha vermelha de `consolidar_cidades` e clique em **Clear** (com *Downstream* marcado).
- Observe o Airflow re-rodar **só a partir de onde falhou**, sem precisar chamar a API das 3 cidades novamente!

**Conceitos treinados:** `Variables`, `retries` / `retry_delay`, tratamento de falhas e reprocessamento parcial com **Clear**.

---

## Missão Bônus (Opcional) — Testando pelo Terminal (CLI)

Sem abrir o navegador, execute os comandos abaixo no PowerShell dentro de `c:\Users\wesll\airflow`:

```powershell
# 1. Conferir se há erros de sintaxe nas suas DAGs
docker compose exec airflow-scheduler airflow dags list-import-errors

# 2. Testar uma task isolada sem gravar no banco
docker compose exec airflow-scheduler airflow tasks test missao_clima extrair_clima 2026-12-13

# 3. Disparar a DAG pelo terminal
docker compose exec airflow-scheduler airflow dags trigger missao_clima
```

---

Quando terminar qualquer missão (ou travar em alguma pegadinha), é só me chamar que eu reviso sua DAG com você!
