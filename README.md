# Apache Airflow com Docker (Ambiente de Estudo)

Este ambiente sobe o **Apache Airflow 2.10.5** com **PostgreSQL 16** e `LocalExecutor` (mais leve e rápido para aprender localmente).

## 1. Pré-requisito (Docker Desktop)

Se ainda não tiver o Docker instalado no Windows:

```powershell
winget install -e --id Docker.DockerDesktop
```

Depois de instalar, abra o **Docker Desktop** e aguarde o ícone indicar que o engine está rodando.

## 2. Subir e gerenciar os containers

Execute na pasta `c:\Users\wesll\airflow`:

```powershell
# Subir o Airflow em segundo plano (na primeira vez faz o setup do banco e cria o usuário)
docker compose up -d

# Ver o status dos containers
docker compose ps

# Acompanhar os logs em tempo real
docker compose logs -f airflow-scheduler

# Parar tudo (mantém os dados do banco)
docker compose down

# Parar tudo e apagar o banco (reset completo)
docker compose down -v
```

## 3. Acessar a interface web

- URL: http://localhost:8080
- Usuário: `airflow`
- Senha: `airflow`

> Na UI, as DAGs começam **pausadas** por padrão. Clique no botão de toggle ao lado de `exemplo_aprendizado` para ativá-la e depois no ícone de **Play (Trigger DAG)** para rodar manualmente.

## 4. Comandos úteis do Airflow CLI (dentro do container)

Você pode rodar qualquer comando do Airflow via `docker compose exec airflow-scheduler airflow ...`:

```powershell
# Listar todas as DAGs reconhecidas
docker compose exec airflow-scheduler airflow dags list

# Verificar se há erros de sintaxe nas DAGs
docker compose exec airflow-scheduler airflow dags list-import-errors

# Ativar (despausar) uma DAG
docker compose exec airflow-scheduler airflow dags unpause exemplo_aprendizado

# Disparar (rodar) uma DAG manualmente agora
docker compose exec airflow-scheduler airflow dags trigger exemplo_aprendizado

# Listar as tarefas (tasks) de uma DAG
docker compose exec airflow-scheduler airflow tasks list exemplo_aprendizado

# Testar uma tarefa isolada (sem salvar estado no banco)
docker compose exec airflow-scheduler airflow tasks test exemplo_aprendizado extrair_dados 2026-01-01

# Abrir um terminal bash dentro do container do Airflow
docker compose exec airflow-scheduler bash
```

## 5. Estrutura das pastas

- `dags/` — coloque aqui seus arquivos `.py` com as DAGs (o Airflow detecta automaticamente em segundos).
- `logs/` — logs das execuções das tasks.
- `plugins/` — operadores, hooks e plugins customizados.
- `config/` — arquivos de configuração extras.
