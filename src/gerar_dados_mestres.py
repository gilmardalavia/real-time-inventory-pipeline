"""
gerar_dados_mestres.py
-----------------------
Gera os dados mestres (produtos e centros de distribuicao) usados pelo
producer para simular eventos de movimentacao de estoque em tempo real.

Uso:
    python src/gerar_dados_mestres.py
"""

import csv
import os
import random

random.seed(11)

OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "master")
os.makedirs(OUTPUT_DIR, exist_ok=True)

N_PRODUTOS = 80
N_CENTROS = 5

CATEGORIAS = ["Graos", "Fertilizantes", "Defensivos Agricolas", "Sementes",
              "Racoes", "Embalagens"]

CIDADES = [("Cuiaba", "MT"), ("Sorriso", "MT"), ("Rondonopolis", "MT"),
           ("Goiania", "GO"), ("Campo Grande", "MS")]


def gerar_produtos():
    path = os.path.join(OUTPUT_DIR, "produtos.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["id_produto", "nome_produto", "categoria", "estoque_minimo", "estoque_maximo"])
        for i in range(1, N_PRODUTOS + 1):
            categoria = random.choice(CATEGORIAS)
            estoque_minimo = random.randint(50, 200)
            estoque_maximo = estoque_minimo + random.randint(500, 2000)
            writer.writerow([f"PROD{i:04d}", f"Produto {categoria} {i}", categoria,
                              estoque_minimo, estoque_maximo])
    print(f"  -> produtos.csv: {N_PRODUTOS} linhas")


def gerar_centros():
    path = os.path.join(OUTPUT_DIR, "centros.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["id_centro", "nome_centro", "cidade", "uf"])
        for i in range(1, N_CENTROS + 1):
            cidade, uf = CIDADES[(i - 1) % len(CIDADES)]
            writer.writerow([f"CD{i:02d}", f"Centro de Distribuicao {cidade}", cidade, uf])
    print(f"  -> centros.csv: {N_CENTROS} linhas")


def gerar_saldo_inicial():
    """Saldo inicial de cada produto em cada centro, ponto de partida
    para o producer simular movimentacoes a partir dele."""
    produtos_path = os.path.join(OUTPUT_DIR, "produtos.csv")
    centros_path = os.path.join(OUTPUT_DIR, "centros.csv")
    with open(produtos_path, newline="", encoding="utf-8") as f:
        produtos = list(csv.DictReader(f))
    with open(centros_path, newline="", encoding="utf-8") as f:
        centros = list(csv.DictReader(f))

    path = os.path.join(OUTPUT_DIR, "saldo_inicial.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["id_produto", "id_centro", "saldo_inicial"])
        for p in produtos:
            for c in centros:
                saldo = random.randint(int(p["estoque_minimo"]), int(p["estoque_maximo"]))
                writer.writerow([p["id_produto"], c["id_centro"], saldo])
    print(f"  -> saldo_inicial.csv: {len(produtos) * len(centros)} linhas")


def main():
    print("Gerando dados mestres (produtos, centros, saldo inicial)...")
    gerar_produtos()
    gerar_centros()
    gerar_saldo_inicial()
    print("Concluido. Arquivos salvos em:", os.path.abspath(OUTPUT_DIR))


if __name__ == "__main__":
    main()
