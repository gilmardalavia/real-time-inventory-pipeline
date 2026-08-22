# Arquitetura

![Arquitetura do pipeline de estoque em tempo real](./arquitetura.svg)

```
Sistema de estoque (producer.py)
    ↓ publica eventos JSON
Kafka (tópico movimentacoes_estoque)
    ↓ consome em micro-batches (10s)
Spark Structured Streaming (spark/stream_processor.py)
    ↓ grava histórico + upsert de saldo + gera alertas
PostgreSQL (estoque.movimentacoes, estoque.saldo_atual, estoque.alertas)
    ↓
Dashboard em tempo (quase) real
```

## Formato do evento

```json
{
  "produto": "PROD0012",
  "centro_distribuicao": "CD01",
  "tipo_movimento": "SAIDA",
  "quantidade": 15,
  "timestamp": "2026-08-16T10:30:00+00:00"
}
```

## Por que Kafka + Spark Streaming

Um sistema de estoque real gera milhares de eventos de movimentação por
minuto, vindos de múltiplos centros de distribuição simultaneamente. Um
pipeline batch (como o do Projeto 1) só enxergaria essas mudanças horas
depois. Kafka desacopla quem gera o evento (o sistema de estoque) de quem
processa (o Spark), permitindo múltiplos consumidores no futuro (ex.: um
serviço de notificação, um serviço de auditoria) sem tocar no producer.
Spark Structured Streaming processa em micro-batches, o que dá throughput
alto mantendo a lógica de agregação (soma de deltas, comparação com
limites) simples e testável.

## O que o job Spark detecta

- **RUPTURA** — saldo abaixo do `estoque_minimo` cadastrado do produto.
- **EXCESSO** — saldo acima do `estoque_maximo`.
- **MOVIMENTO_ANORMAL** — quantidade de um evento muito acima
  (5x, configurável) da média histórica de movimentação daquele produto —
  um sinal de possível erro operacional ou fraude que vale investigar.

## Alternativa sem Spark

`src/consumer_simples.py` implementa a mesma lógica de negócio em Python
puro (evento a evento, sem micro-batch), útil para testar o pipeline
ponta a ponta em uma máquina sem recursos para rodar Spark, ou para
comparar as duas abordagens durante o aprendizado.
