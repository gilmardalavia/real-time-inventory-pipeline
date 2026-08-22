"""
stream_processor.py
--------------------
Job Spark Structured Streaming que le o topico Kafka
"movimentacoes_estoque", calcula o saldo corrente por produto/centro,
grava o historico bruto e o saldo atualizado no PostgreSQL, e gera
alertas de ruptura, excesso e movimentacao anormal de estoque.

Roda em micro-batches (trigger de processamento cada N segundos). A cada
batch:
    1. Grava os eventos brutos em estoque.movimentacoes (append).
    2. Calcula o delta de saldo por produto/centro no batch
       (ENTRADA soma, SAIDA subtrai, AJUSTE soma o valor, que pode ser
       negativo).
    3. Faz upsert em estoque.saldo_atual.
    4. Compara o novo saldo com estoque_minimo/estoque_maximo (via
       tabela estoque.produtos) e grava alertas quando necessario.
    5. Detecta movimentacoes anormais (quantidade muito acima do padrao
       historico do produto) e gera alerta MOVIMENTO_ANORMAL.

Uso:
    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        spark/stream_processor.py
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType, IntegerType, StructField, StructType, TimestampType
)

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "movimentacoes_estoque")

DB_USER = os.getenv("POSTGRES_USER", "dw_user")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "dw_password")
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")
DB_PORT = os.getenv("POSTGRES_PORT", "5434")
DB_NAME = os.getenv("POSTGRES_DB", "realtime_inventory")

JDBC_URL = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"
JDBC_PROPS = {
    "user": DB_USER,
    "password": DB_PASSWORD,
    "driver": "org.postgresql.Driver",
}

# Limite acima da media historica do produto que caracteriza um "evento
# anormal" (ex.: 5x a movimentacao media -> possivel erro operacional ou
# fraude, vale investigar)
MULTIPLICADOR_ANOMALIA = 5

EVENTO_SCHEMA = StructType([
    StructField("produto", StringType()),
    StructField("centro_distribuicao", StringType()),
    StructField("tipo_movimento", StringType()),
    StructField("quantidade", IntegerType()),
    StructField("timestamp", StringType()),
])


def build_spark_session():
    return (
        SparkSession.builder
        .appName("RealTimeInventoryPipeline")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3")
        .getOrCreate()
    )


def ler_stream_kafka(spark):
    df_raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    df_json = df_raw.select(F.col("value").cast("string").alias("json_str"))
    df_eventos = (
        df_json
        .select(F.from_json("json_str", EVENTO_SCHEMA).alias("evento"))
        .select("evento.*")
        .withColumn("evento_timestamp", F.to_timestamp("timestamp"))
        .withColumnRenamed("produto", "id_produto")
        .withColumnRenamed("centro_distribuicao", "id_centro")
        .drop("timestamp")
    )
    return df_eventos


def carregar_saldo_atual(spark):
    """Le a tabela saldo_atual do Postgres para partir do estado corrente
    (necessario porque o Spark Streaming, ao reiniciar, nao lembra do
    saldo acumulado entre execucoes sem essa leitura)."""
    return (
        spark.read.jdbc(JDBC_URL, "estoque.saldo_atual", properties=JDBC_PROPS)
        .select("id_produto", "id_centro", "saldo")
    )


def carregar_produtos(spark):
    return spark.read.jdbc(JDBC_URL, "estoque.produtos", properties=JDBC_PROPS)


def processar_batch(df_batch, batch_id, spark):
    if df_batch.rdd.isEmpty():
        return

    df_batch.persist()

    # 1) grava o historico bruto (append-only)
    (
        df_batch.select("id_produto", "id_centro", "tipo_movimento", "quantidade", "evento_timestamp")
        .write.jdbc(JDBC_URL, "estoque.movimentacoes", mode="append", properties=JDBC_PROPS)
    )

    # 2) calcula o delta de saldo do batch, por produto/centro
    df_delta = df_batch.withColumn(
        "delta",
        F.when(F.col("tipo_movimento") == "ENTRADA", F.col("quantidade"))
         .when(F.col("tipo_movimento") == "SAIDA", -F.col("quantidade"))
         .otherwise(F.col("quantidade"))  # AJUSTE ja vem com sinal
    ).groupBy("id_produto", "id_centro").agg(F.sum("delta").alias("delta_total"))

    saldo_anterior = carregar_saldo_atual(spark)
    produtos = carregar_produtos(spark)

    df_novo_saldo = (
        df_delta.join(saldo_anterior, on=["id_produto", "id_centro"], how="left")
        .withColumn("saldo", F.coalesce(F.col("saldo"), F.lit(0)) + F.col("delta_total"))
        .withColumn("ultima_atualizacao", F.current_timestamp())
        .select("id_produto", "id_centro", "saldo", "ultima_atualizacao")
    )

    # 3) upsert em saldo_atual: sobrescreve via staging + merge manual,
    # pois o conector JDBC padrao do Spark nao faz upsert nativo.
    df_novo_saldo.write.jdbc(
        JDBC_URL, "estoque.saldo_atual_staging", mode="overwrite", properties=JDBC_PROPS
    )
    _executar_upsert_saldo(spark)

    # 4) alertas de ruptura / excesso
    df_alertas_estoque = (
        df_novo_saldo.join(produtos, on="id_produto")
        .withColumn(
            "tipo_alerta",
            F.when(F.col("saldo") < F.col("estoque_minimo"), F.lit("RUPTURA"))
             .when(F.col("saldo") > F.col("estoque_maximo"), F.lit("EXCESSO"))
             .otherwise(F.lit(None))
        )
        .filter(F.col("tipo_alerta").isNotNull())
        .withColumn("detalhe", F.concat(
            F.lit("Saldo atual: "), F.col("saldo").cast("string"),
            F.lit(" | minimo: "), F.col("estoque_minimo").cast("string"),
            F.lit(" | maximo: "), F.col("estoque_maximo").cast("string"),
        ))
        .select(
            "id_produto", "id_centro", "tipo_alerta",
            F.col("saldo").alias("saldo_no_momento"), "detalhe",
        )
    )

    # 5) alertas de movimentacao anormal (quantidade muito acima da media
    # historica de movimentacao do produto)
    media_historica = (
        spark.read.jdbc(JDBC_URL, "estoque.movimentacoes", properties=JDBC_PROPS)
        .groupBy("id_produto")
        .agg(F.avg("quantidade").alias("media_quantidade"))
    )

    df_alertas_anomalia = (
        df_batch.join(media_historica, on="id_produto", how="left")
        .withColumn("media_quantidade", F.coalesce(F.col("media_quantidade"), F.lit(0.0)))
        .filter(
            (F.col("media_quantidade") > 0)
            & (F.abs(F.col("quantidade")) > F.col("media_quantidade") * MULTIPLICADOR_ANOMALIA)
        )
        .withColumn("tipo_alerta", F.lit("MOVIMENTO_ANORMAL"))
        .withColumn("detalhe", F.concat(
            F.lit("Quantidade "), F.col("quantidade").cast("string"),
            F.lit(" muito acima da media historica ("),
            F.round("media_quantidade", 1).cast("string"), F.lit(")"),
        ))
        .select(
            "id_produto", "id_centro", "tipo_alerta",
            F.col("quantidade").alias("saldo_no_momento"), "detalhe",
        )
    )

    df_todos_alertas = df_alertas_estoque.unionByName(df_alertas_anomalia)
    if not df_todos_alertas.rdd.isEmpty():
        df_todos_alertas.write.jdbc(
            JDBC_URL, "estoque.alertas", mode="append", properties=JDBC_PROPS
        )

    df_batch.unpersist()
    print(f"[batch {batch_id}] processado: {df_batch.count()} eventos, "
          f"{df_todos_alertas.count()} alertas gerados")


def _executar_upsert_saldo(spark):
    """Aplica o upsert de estoque.saldo_atual a partir da tabela de
    staging usando uma conexao JDBC direta (psycopg2), porque o Spark por
    si so nao executa DML arbitrario."""
    import psycopg2

    conn = psycopg2.connect(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD,
    )
    try:
        with conn, conn.cursor() as cur:
            cur.execute("""
                INSERT INTO estoque.saldo_atual (id_produto, id_centro, saldo, ultima_atualizacao)
                SELECT id_produto, id_centro, saldo, ultima_atualizacao
                FROM estoque.saldo_atual_staging
                ON CONFLICT (id_produto, id_centro)
                DO UPDATE SET
                    saldo = EXCLUDED.saldo,
                    ultima_atualizacao = EXCLUDED.ultima_atualizacao;
            """)
    finally:
        conn.close()


def main():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    df_eventos = ler_stream_kafka(spark)

    query = (
        df_eventos.writeStream
        .foreachBatch(lambda df, batch_id: processar_batch(df, batch_id, spark))
        .option("checkpointLocation", "/tmp/checkpoints/realtime_inventory")
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
