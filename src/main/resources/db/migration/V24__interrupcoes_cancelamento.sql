ALTER TABLE os_cancelamentos ADD COLUMN estado VARCHAR(40) NOT NULL DEFAULT 'CONCLUIDA';
ALTER TABLE os_cancelamentos ADD COLUMN solicitado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP;
ALTER TABLE os_cancelamentos ALTER COLUMN cancelado_em DROP NOT NULL;
CREATE TABLE os_cancelamento_interrupcoes (
    cancelamento_id UUID NOT NULL REFERENCES os_cancelamentos(operacao_id),
    execucao_id UUID NOT NULL,
    comando_id UUID NOT NULL UNIQUE REFERENCES os_outbox(id),
    evento_id UUID UNIQUE,
    estado VARCHAR(20) NOT NULL CHECK (estado IN ('PENDENTE','CONFIRMADA')),
    PRIMARY KEY(cancelamento_id,execucao_id)
);
CREATE TABLE os_inbox_interrupcao_cancelamento (
    mensagem_id UUID PRIMARY KEY,
    conteudo JSONB NOT NULL,
    resultado VARCHAR(20) NOT NULL
);
