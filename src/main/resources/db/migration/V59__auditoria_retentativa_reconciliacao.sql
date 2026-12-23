CREATE TABLE os_retentativas_reconciliacao_abertura (
    id UUID PRIMARY KEY,
    requisicao_id UUID NOT NULL REFERENCES os_reconciliacoes_abertura(requisicao_id),
    operador_id UUID NOT NULL,
    motivo VARCHAR(500) NOT NULL,
    criada_em TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX os_retentativas_reconciliacao_cursor_idx
    ON os_retentativas_reconciliacao_abertura (requisicao_id, id);
