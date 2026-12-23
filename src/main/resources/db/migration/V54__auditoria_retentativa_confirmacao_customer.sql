CREATE TABLE os_retentativas_confirmacao_customer (
    id UUID PRIMARY KEY,
    requisicao_id UUID NOT NULL REFERENCES os_confirmacoes_abertura_customer(requisicao_id),
    operador_id UUID NOT NULL,
    motivo VARCHAR(500) NOT NULL,
    criada_em TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX os_retentativas_confirmacao_customer_requisicao_idx
    ON os_retentativas_confirmacao_customer(requisicao_id, criada_em, id);
