CREATE TABLE os_complemento_pausas (
 complemento_id UUID NOT NULL REFERENCES os_diagnosticos_complementares(operacao_id),
 execucao_id UUID NOT NULL,
 comando_id UUID NOT NULL UNIQUE REFERENCES os_outbox(id),
 estado VARCHAR(16) NOT NULL CHECK (estado IN ('PENDENTE','PAUSADA','RECUSADA')),
 evento_id UUID UNIQUE,
 PRIMARY KEY (complemento_id, execucao_id)
);
CREATE TABLE os_inbox_pausas (
 mensagem_id UUID PRIMARY KEY,
 conteudo JSONB NOT NULL,
 resultado VARCHAR(16) NOT NULL CHECK (resultado IN ('APLICADA','RECONCILIAR')),
 registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
