-- 02_views.sql
-- Views de consumo para dashboards de estoque em tempo real.

SET search_path TO estoque;

CREATE OR REPLACE VIEW vw_estoque_saude AS
SELECT
    s.id_produto,
    p.nome_produto,
    s.id_centro,
    c.nome_centro,
    s.saldo,
    p.estoque_minimo,
    p.estoque_maximo,
    CASE
        WHEN s.saldo < p.estoque_minimo THEN 'RUPTURA'
        WHEN s.saldo > p.estoque_maximo THEN 'EXCESSO'
        ELSE 'NORMAL'
    END AS status_estoque,
    s.ultima_atualizacao
FROM saldo_atual s
JOIN produtos p ON p.id_produto = s.id_produto
JOIN centros c ON c.id_centro = s.id_centro;

CREATE OR REPLACE VIEW vw_alertas_recentes AS
SELECT
    a.gerado_em,
    a.tipo_alerta,
    p.nome_produto,
    c.nome_centro,
    a.saldo_no_momento,
    a.detalhe
FROM alertas a
JOIN produtos p ON p.id_produto = a.id_produto
JOIN centros c ON c.id_centro = a.id_centro
WHERE a.gerado_em > now() - interval '24 hours'
ORDER BY a.gerado_em DESC;

CREATE OR REPLACE VIEW vw_movimentacoes_por_hora AS
SELECT
    date_trunc('hour', evento_timestamp) AS hora,
    tipo_movimento,
    COUNT(*)          AS qtd_eventos,
    SUM(quantidade)     AS quantidade_total
FROM movimentacoes
GROUP BY date_trunc('hour', evento_timestamp), tipo_movimento
ORDER BY hora DESC;
