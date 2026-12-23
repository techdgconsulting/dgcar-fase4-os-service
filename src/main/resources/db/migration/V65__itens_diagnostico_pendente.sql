CREATE TABLE os_itens_diagnostico_pendente (
    requisicao_id UUID PRIMARY KEY,
    ordem_id UUID NOT NULL,
    saga_id UUID NOT NULL,
    diagnostico_mensagem_id UUID NOT NULL,
    itens JSONB NOT NULL,
    consulta_id UUID NOT NULL UNIQUE,
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
