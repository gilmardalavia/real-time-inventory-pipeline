"""
carregar_dados_mestres.py
--------------------------
Carrega produtos.csv, centros.csv e saldo_inicial.csv em
data/master/ para o PostgreSQL, inicializando estoque.produtos,
estoque.centros e estoque.saldo_atual antes do stream_processor.py
começar a consumir o Kafka.

Uso:
    python src/carregar_dados_mestres.py
"""

import os

import pandas as pd
from db import get_engine

MASTER_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "master")


def main():
    print("Carregando dados mestres no PostgreSQL...")
    engine = get_engine()

    produtos = pd.read_csv(os.path.join(MASTER_DIR, "produtos.csv"))
    centros = pd.read_csv(os.path.join(MASTER_DIR, "centros.csv"))
    saldo_inicial = pd.read_csv(os.path.join(MASTER_DIR, "saldo_inicial.csv"))
    saldo_inicial = saldo_inicial.rename(columns={"saldo_inicial": "saldo"})
    saldo_inicial["ultima_atualizacao"] = pd.Timestamp.utcnow()

    with engine.begin() as conn:
        conn.exec_driver_sql("TRUNCATE TABLE estoque.saldo_atual, estoque.produtos, estoque.centros CASCADE")

    produtos.to_sql("produtos", con=engine, schema="estoque", if_exists="append", index=False)
    print(f"  -> estoque.produtos: {len(produtos)} linhas")

    centros.to_sql("centros", con=engine, schema="estoque", if_exists="append", index=False)
    print(f"  -> estoque.centros: {len(centros)} linhas")

    saldo_inicial.to_sql("saldo_atual", con=engine, schema="estoque", if_exists="append", index=False)
    print(f"  -> estoque.saldo_atual: {len(saldo_inicial)} linhas")

    print("Dados mestres carregados com sucesso.")


if __name__ == "__main__":
    main()
