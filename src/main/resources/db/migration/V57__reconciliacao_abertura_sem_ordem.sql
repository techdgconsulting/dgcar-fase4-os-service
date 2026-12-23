CREATE TABLE os_reconciliacoes_abertura (
    requisicao_id UUID PRIMARY KEY REFERENCES os_barreiras_abertura(requisicao_id),
    operacao_id UUID NOT NULL UNIQUE,
    cliente_id BIGINT NOT NULL CHECK (cliente_id > 0),
    veiculo_id BIGINT NOT NULL CHECK (veiculo_id > 0),
    operador_id UUID NOT NULL,
    motivo VARCHAR(500) NOT NULL,
    criada_em TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    concluida_em TIMESTAMPTZ
);

CREATE INDEX os_reconciliacoes_abertura_pendentes_idx
    ON os_reconciliacoes_abertura (criada_em, requisicao_id)
    WHERE concluida_em IS NULL;
