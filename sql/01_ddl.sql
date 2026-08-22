-- 01_ddl.sql
-- Estrutura do banco que recebe os dados processados pelo Spark Streaming.

CREATE SCHEMA IF NOT EXISTS estoque;

-- Dados mestres (carregados uma vez a partir de data/master/)
CREATE TABLE IF NOT EXISTS estoque.produtos (
    id_produto        VARCHAR(10) PRIMARY KEY,
    nome_produto      VARCHAR(150),
    categoria         VARCHAR(100),
    estoque_minimo    INTEGER,
    estoque_maximo    INTEGER
);

CREATE TABLE IF NOT EXISTS estoque.centros (
    id_centro       VARCHAR(10) PRIMARY KEY,
    nome_centro     VARCHAR(150),
    cidade          VARCHAR(100),
    uf              VARCHAR(2)
);

-- Historico bruto de todos os eventos consumidos do Kafka (append-only)
CREATE TABLE IF NOT EXISTS estoque.movimentacoes (
    id_movimento        BIGSERIAL PRIMARY KEY,
    id_produto           VARCHAR(10) NOT NULL,
    id_centro             VARCHAR(10) NOT NULL,
    tipo_movimento         VARCHAR(20) NOT NULL,
    quantidade             INTEGER NOT NULL,
    evento_timestamp        TIMESTAMPTZ NOT NULL,
    processado_em            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_mov_produto_centro ON estoque.movimentacoes (id_produto, id_centro);
CREATE INDEX IF NOT EXISTS ix_mov_timestamp ON estoque.movimentacoes (evento_timestamp);

-- Saldo atual (upsert feito pelo job Spark a cada micro-batch) - e a
-- tabela que qualquer dashboard/BI deve consultar para saber a posicao
-- de estoque "agora".
CREATE TABLE IF NOT EXISTS estoque.saldo_atual (
    id_produto           VARCHAR(10) NOT NULL,
    id_centro             VARCHAR(10) NOT NULL,
    saldo                  INTEGER NOT NULL,
    ultima_atualizacao      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (id_produto, id_centro)
);

-- Alertas gerados quando o saldo cruza o minimo (ruptura) ou o maximo
-- (excesso de estoque)
CREATE TABLE IF NOT EXISTS estoque.alertas (
    id_alerta         BIGSERIAL PRIMARY KEY,
    id_produto         VARCHAR(10) NOT NULL,
    id_centro           VARCHAR(10) NOT NULL,
    tipo_alerta          VARCHAR(30) NOT NULL, -- RUPTURA | EXCESSO | MOVIMENTO_ANORMAL
    saldo_no_momento      INTEGER,
    detalhe                TEXT,
    gerado_em               TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_alertas_produto_centro ON estoque.alertas (id_produto, id_centro);
CREATE INDEX IF NOT EXISTS ix_alertas_gerado_em ON estoque.alertas (gerado_em);
