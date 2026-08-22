# 📦 Pipeline de Estoque em Tempo Real

![Arquitetura do pipeline](docs/architecture/arquitetura.svg)

## 📌 Sobre o projeto

Simula milhares de eventos de movimentação de estoque (entrada, saída,
ajuste) de uma rede de centros de distribuição. (Empresa fictícia)

## 🏗️ Arquitetura

Ver detalhes completos em [`docs/architecture/arquitetura.md`](docs/architecture/arquitetura.md).

```
Sistema → Kafka → Spark Streaming → PostgreSQL → Dashboard
```

## 🛠️ Tecnologias

Apache Kafka · kafka-python · Apache Spark (Structured Streaming) ·
PySpark · PostgreSQL · Docker / docker-compose · Kafka UI · pytest

## 📊 Dataset

Dados mestres sintéticos (`src/gerar_dados_mestres.py`): 80 produtos, 5
centros de distribuição e saldo inicial de cada combinação
produto/centro. A partir daí, `src/producer.py` gera eventos de
movimentação continuamente (entrada 35%, saída 55%, ajuste 10%).

## 🔄 Pipeline

1. `src/gerar_dados_mestres.py` — gera produtos, centros e saldo inicial.
2. `src/carregar_dados_mestres.py` — carrega os dados mestres no
   PostgreSQL (`estoque.produtos`, `estoque.centros`,
   `estoque.saldo_atual`).
3. `src/producer.py` — publica eventos de movimentação no tópico Kafka
   `movimentacoes_estoque`, continuamente ou em lote fixo
   (`--eventos N`).
4. `spark/stream_processor.py` — consome o tópico em micro-batches de 10s,
   grava o histórico bruto, faz upsert do saldo e gera alertas.
   Alternativa sem Spark: `src/consumer_simples.py` (evento a evento).

## 🗄️ Modelagem dos dados

- `estoque.movimentacoes` — histórico bruto, append-only, de todo evento
  consumido.
- `estoque.saldo_atual` — posição corrente por produto/centro (upsert a
  cada batch); é a tabela que qualquer dashboard deve consultar.
- `estoque.alertas` — RUPTURA, EXCESSO ou MOVIMENTO_ANORMAL, com
  timestamp e detalhe legível.
- `estoque.produtos` / `estoque.centros` — dados mestres.

Views prontas para consumo em `sql/02_views.sql`
(`vw_estoque_saude`, `vw_alertas_recentes`, `vw_movimentacoes_por_hora`).

## 🧪 Testes

- **pytest** (`tests/test_pipeline.py`) — qualidade dos dados mestres e
  da lógica pura de geração de eventos (sem depender de Kafka/Spark).
  Rode com `pytest tests/ -v`.
- Testes de integração completos (produzir → consumir → checar o banco)
  rodam com `RUN_INTEGRATION_TESTS=1 pytest tests/ -v`, exigindo
  `docker compose up -d`.

## 🚀 Como executar

```bash
cp .env.example .env
docker compose up -d
# Kafka UI: http://localhost:8081

pip install -r requirements.txt

# 1. gerar e carregar os dados mestres
python src/gerar_dados_mestres.py
python src/carregar_dados_mestres.py

# 2. iniciar o producer (roda continuamente; Ctrl+C para parar)
python src/producer.py --intervalo 0.1
# ou gerar um lote fixo para teste:
python src/producer.py --eventos 500 --intervalo 0.02

# 3a. processar com Spark (roda em outro terminal)
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
  spark/stream_processor.py

# 3b. alternativa sem Spark, mais simples para testar rápido
python src/consumer_simples.py
```

O serviço `spark` do `docker-compose.yml` já roda o `stream_processor.py`
automaticamente ao subir os containers.

## 📈 Resultados

- `vw_estoque_saude` — status atual (`NORMAL`/`RUPTURA`/`EXCESSO`) de
  cada produto em cada centro.
- `vw_alertas_recentes` — alertas das últimas 24h, com produto, centro e
  detalhe.
- `vw_movimentacoes_por_hora` — volume de eventos por hora e tipo de
  movimento, para acompanhar a saúde do pipeline em si.

## 📷 Dashboard

Conecte o Power BI (com atualização automática via DirectQuery) ou uma
ferramenta com refresh mais frequente (Metabase, Grafana) às views acima
para um painel "sala de guerra" de estoque: saldo por centro, alertas
recentes e volume de movimentações por hora.
