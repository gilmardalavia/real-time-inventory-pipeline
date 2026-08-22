"""
consumer_simples.py
--------------------
Alternativa "pura Python" ao job Spark (spark/stream_processor.py), útil
para testar o pipeline ponta a ponta sem precisar subir um cluster Spark.
Consome o mesmo tópico Kafka, aplica a mesma lógica de negócio (saldo
corrente, alertas de ruptura/excesso/anomalia) e grava no PostgreSQL —
processando evento a evento em vez de em micro-batches.

Uso:
    python src/consumer_simples.py
"""

import json
import os

from sqlalchemy import text

from db import get_engine

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "movimentacoes_estoque")
MULTIPLICADOR_ANOMALIA = 5


def get_consumer():
    from kafka import KafkaConsumer  # import tardio: so exigido quando o consumer roda de fato
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="realtime-inventory-consumer-simples",
    )


def processar_evento(conn, evento):
    id_produto = evento["produto"]
    id_centro = evento["centro_distribuicao"]
    tipo = evento["tipo_movimento"]
    quantidade = evento["quantidade"]
    ts = evento["timestamp"]

    delta = quantidade if tipo in ("ENTRADA", "AJUSTE") else -quantidade

    # 1) historico bruto
    conn.execute(text("""
        INSERT INTO estoque.movimentacoes
            (id_produto, id_centro, tipo_movimento, quantidade, evento_timestamp)
        VALUES (:p, :c, :t, :q, :ts)
    """), {"p": id_produto, "c": id_centro, "t": tipo, "q": quantidade, "ts": ts})

    # 2) media historica (para deteccao de anomalia) — calculada antes do
    # upsert de saldo para nao contaminar a media com o proprio evento
    media = conn.execute(text("""
        SELECT AVG(quantidade) FROM estoque.movimentacoes WHERE id_produto = :p
    """), {"p": id_produto}).scalar() or 0

    # 3) upsert do saldo atual
    row = conn.execute(text("""
        INSERT INTO estoque.saldo_atual (id_produto, id_centro, saldo, ultima_atualizacao)
        VALUES (:p, :c, :delta, now())
        ON CONFLICT (id_produto, id_centro)
        DO UPDATE SET saldo = estoque.saldo_atual.saldo + :delta, ultima_atualizacao = now()
        RETURNING saldo
    """), {"p": id_produto, "c": id_centro, "delta": delta})
    novo_saldo = row.scalar()

    # 4) alerta de ruptura/excesso
    limites = conn.execute(text("""
        SELECT estoque_minimo, estoque_maximo FROM estoque.produtos WHERE id_produto = :p
    """), {"p": id_produto}).first()

    if limites:
        estoque_minimo, estoque_maximo = limites
        tipo_alerta = None
        if novo_saldo < estoque_minimo:
            tipo_alerta = "RUPTURA"
        elif novo_saldo > estoque_maximo:
            tipo_alerta = "EXCESSO"

        if tipo_alerta:
            conn.execute(text("""
                INSERT INTO estoque.alertas
                    (id_produto, id_centro, tipo_alerta, saldo_no_momento, detalhe)
                VALUES (:p, :c, :ta, :saldo, :detalhe)
            """), {
                "p": id_produto, "c": id_centro, "ta": tipo_alerta, "saldo": novo_saldo,
                "detalhe": f"Saldo atual: {novo_saldo} | minimo: {estoque_minimo} | maximo: {estoque_maximo}",
            })

    # 5) alerta de movimentacao anormal
    if media > 0 and abs(quantidade) > media * MULTIPLICADOR_ANOMALIA:
        conn.execute(text("""
            INSERT INTO estoque.alertas
                (id_produto, id_centro, tipo_alerta, saldo_no_momento, detalhe)
            VALUES (:p, :c, 'MOVIMENTO_ANORMAL', :q, :detalhe)
        """), {
            "p": id_produto, "c": id_centro, "q": quantidade,
            "detalhe": f"Quantidade {quantidade} muito acima da media historica ({media:.1f})",
        })


def main():
    engine = get_engine()
    consumer = get_consumer()
    print(f"Consumindo eventos do topico '{KAFKA_TOPIC}' em {KAFKA_BROKER}...")

    processados = 0
    for msg in consumer:
        with engine.begin() as conn:
            processar_evento(conn, msg.value)
        processados += 1
        if processados % 50 == 0:
            print(f"  -> {processados} eventos processados")


if __name__ == "__main__":
    main()
