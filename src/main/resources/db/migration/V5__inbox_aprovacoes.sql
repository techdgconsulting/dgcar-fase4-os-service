CREATE TABLE os_inbox_aprovacoes (
    mensagem_id UUID PRIMARY KEY,
    saga_id UUID NOT NULL,
    os_id UUID NOT NULL,
    conteudo JSONB NOT NULL,
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
