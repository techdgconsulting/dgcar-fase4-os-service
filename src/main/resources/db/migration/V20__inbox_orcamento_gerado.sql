CREATE TABLE os_inbox_orcamento_gerado (
    mensagem_id UUID PRIMARY KEY,
    saga_id UUID NOT NULL,
    os_id UUID NOT NULL,
    orcamento_id BIGINT NOT NULL CHECK (orcamento_id > 0),
    orcamento_versao INTEGER NOT NULL CHECK (orcamento_versao > 0),
    conteudo JSONB NOT NULL,
    notificacao_outbox_id UUID REFERENCES os_outbox(id),
    resultado VARCHAR(20) NOT NULL CHECK (resultado IN ('ENFILEIRADA', 'SEM_CLIENTE')),
    recebido_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (saga_id, orcamento_id, orcamento_versao)
);
