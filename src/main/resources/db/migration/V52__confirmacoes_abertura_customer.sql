CREATE TABLE os_confirmacoes_abertura_customer (
    requisicao_id UUID PRIMARY KEY REFERENCES os_aberturas(requisicao_id),
    criada_em TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    confirmada_em TIMESTAMPTZ
);

CREATE INDEX os_confirmacoes_abertura_pendentes_idx
    ON os_confirmacoes_abertura_customer (criada_em, requisicao_id)
    WHERE confirmada_em IS NULL;
