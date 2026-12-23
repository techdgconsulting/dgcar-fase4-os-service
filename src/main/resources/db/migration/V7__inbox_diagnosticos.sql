CREATE TABLE os_inbox_diagnosticos (
    mensagem_id UUID PRIMARY KEY,
    saga_id UUID NOT NULL,
    os_id UUID NOT NULL,
    conteudo JSONB NOT NULL,
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
ALTER TABLE os_sagas ADD COLUMN solicitacao_orcamento_id UUID;
