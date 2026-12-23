CREATE TABLE os_inbox_catalog (
    mensagem_id UUID PRIMARY KEY,
    saga_id UUID NOT NULL,
    os_id UUID NOT NULL,
    tipo VARCHAR(80) NOT NULL,
    conteudo JSONB NOT NULL,
    resultado VARCHAR(40) NOT NULL,
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
