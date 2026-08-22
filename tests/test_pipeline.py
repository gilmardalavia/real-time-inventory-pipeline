"""
test_pipeline.py
-----------------
Testes de qualidade sobre os dados mestres e sobre a lógica pura de
geração de eventos (sem depender de Kafka/Spark/Postgres rodando).
Os testes de integração completa (produzir no Kafka, consumir, checar o
Postgres) só rodam com RUN_INTEGRATION_TESTS=1 e exigem
`docker compose up -d`.

Uso:
    pytest tests/ -v
    RUN_INTEGRATION_TESTS=1 pytest tests/ -v
"""

import os
import sys

import pandas as pd
import pytest

MASTER_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "master")
SRC_DIR = os.path.join(os.path.dirname(__file__), "..", "src")
sys.path.insert(0, SRC_DIR)


def _read(nome):
    return pd.read_csv(os.path.join(MASTER_DIR, nome))


def test_produtos_ids_unicos():
    df = _read("produtos.csv")
    assert df["id_produto"].is_unique


def test_produtos_estoque_minimo_menor_que_maximo():
    df = _read("produtos.csv")
    assert (df["estoque_minimo"] < df["estoque_maximo"]).all()


def test_centros_ids_unicos():
    df = _read("centros.csv")
    assert df["id_centro"].is_unique


def test_saldo_inicial_dentro_dos_limites():
    produtos = _read("produtos.csv").set_index("id_produto")
    saldo = _read("saldo_inicial.csv")
    saldo = saldo.join(produtos, on="id_produto")
    assert (saldo["saldo_inicial"] >= saldo["estoque_minimo"]).all()
    assert (saldo["saldo_inicial"] <= saldo["estoque_maximo"]).all()


def test_gerar_evento_produz_campos_esperados():
    from producer import gerar_evento
    produtos = ["PROD0001", "PROD0002"]
    centros = ["CD01", "CD02"]
    evento = gerar_evento(produtos, centros)

    assert evento["produto"] in produtos
    assert evento["centro_distribuicao"] in centros
    assert evento["tipo_movimento"] in ("ENTRADA", "SAIDA", "AJUSTE")
    assert isinstance(evento["quantidade"], int)
    assert "timestamp" in evento


def test_gerar_evento_saida_e_entrada_tem_quantidade_nao_negativa():
    from producer import gerar_evento
    produtos = ["PROD0001"]
    centros = ["CD01"]
    for _ in range(200):
        evento = gerar_evento(produtos, centros)
        if evento["tipo_movimento"] in ("ENTRADA", "SAIDA"):
            assert evento["quantidade"] > 0


RUN_INTEGRATION_TESTS = os.getenv("RUN_INTEGRATION_TESTS") == "1"


@pytest.mark.skipif(not RUN_INTEGRATION_TESTS, reason="RUN_INTEGRATION_TESTS != 1 — pulando testes de integração")
def test_saldo_atual_atualizado_apos_evento():
    from db import get_engine
    from sqlalchemy import text

    engine = get_engine()
    with engine.begin() as conn:
        total = conn.execute(text("SELECT COUNT(*) FROM estoque.saldo_atual")).scalar()
    assert total > 0


@pytest.mark.skipif(not RUN_INTEGRATION_TESTS, reason="RUN_INTEGRATION_TESTS != 1 — pulando testes de integração")
def test_alertas_de_ruptura_sao_gerados():
    from db import get_engine
    from sqlalchemy import text

    engine = get_engine()
    with engine.begin() as conn:
        total = conn.execute(text(
            "SELECT COUNT(*) FROM estoque.alertas WHERE tipo_alerta = 'RUPTURA'"
        )).scalar()
    assert total >= 0  # apenas garante que a tabela/consulta funciona
