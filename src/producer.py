"""
producer.py
-----------
Simula um sistema de estoque gerando eventos de movimentacao (entrada,
saida, ajuste) em tempo real e publicando no topico Kafka
"movimentacoes_estoque".

Cada evento tem o formato:
    {
        "produto": "PROD0001",
        "centro_distribuicao": "CD01",
        "tipo_movimento": "SAIDA",
        "quantidade": 15,
        "timestamp": "2026-08-16T10:30:00"
    }

Uso:
    python src/producer.py                    # roda indefinidamente
    python src/producer.py --eventos 500       # gera N eventos e para
    python src/producer.py --intervalo 0.05    # segundos entre eventos
"""

import argparse
import csv
import json
import os
import random
import time
from datetime import datetime, timezone

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "movimentacoes_estoque")

MASTER_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "master")

TIPOS_MOVIMENTO = ["ENTRADA", "SAIDA", "AJUSTE"]
PESOS_TIPO = [0.35, 0.55, 0.10]


def carregar_produtos_e_centros():
    with open(os.path.join(MASTER_DIR, "produtos.csv"), newline="", encoding="utf-8") as f:
        produtos = [row["id_produto"] for row in csv.DictReader(f)]
    with open(os.path.join(MASTER_DIR, "centros.csv"), newline="", encoding="utf-8") as f:
        centros = [row["id_centro"] for row in csv.DictReader(f)]
    return produtos, centros


def gerar_evento(produtos, centros):
    tipo = random.choices(TIPOS_MOVIMENTO, weights=PESOS_TIPO, k=1)[0]
    quantidade = random.randint(1, 200) if tipo != "AJUSTE" else random.randint(-50, 50)
    return {
        "produto": random.choice(produtos),
        "centro_distribuicao": random.choice(centros),
        "tipo_movimento": tipo,
        "quantidade": quantidade,
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def get_producer():
    from kafka import KafkaProducer  # import tardio: nao exige kafka-python so para testar gerar_evento()
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=5,
    )


def main():
    parser = argparse.ArgumentParser(description="Producer de eventos de movimentacao de estoque")
    parser.add_argument("--eventos", type=int, default=None,
                         help="Numero de eventos a gerar (default: infinito)")
    parser.add_argument("--intervalo", type=float, default=0.2,
                         help="Segundos entre eventos (default: 0.2)")
    args = parser.parse_args()

    produtos, centros = carregar_produtos_e_centros()
    producer = get_producer()

    print(f"Publicando eventos no topico '{TOPICO}' em {KAFKA_BROKER}...")
    enviados = 0
    try:
        while args.eventos is None or enviados < args.eventos:
            evento = gerar_evento(produtos, centros)
            # particiona por produto para manter ordem por chave no Kafka
            producer.send(TOPICO, key=evento["produto"], value=evento)
            enviados += 1
            if enviados % 100 == 0:
                print(f"  -> {enviados} eventos publicados")
            time.sleep(args.intervalo)
    except KeyboardInterrupt:
        print("\nInterrompido pelo usuario.")
    finally:
        producer.flush()
        producer.close()
        print(f"Total de eventos publicados: {enviados}")


if __name__ == "__main__":
    main()
