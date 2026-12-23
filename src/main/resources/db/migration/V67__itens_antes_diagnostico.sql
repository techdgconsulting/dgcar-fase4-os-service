CREATE TABLE os_itens_antes_diagnostico (
    requisicao_id UUID PRIMARY KEY,
    ordem_id UUID NOT NULL,
    saga_id UUID NOT NULL,
    itens JSONB NOT NULL,
    precos JSONB NOT NULL,
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX os_itens_antes_diagnostico_ordem ON os_itens_antes_diagnostico (ordem_id, registrado_em, requisicao_id);
