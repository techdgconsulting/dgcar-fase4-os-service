CREATE TABLE os_inbox_aceite_execucao (
 mensagem_id UUID PRIMARY KEY,
 conteudo JSONB NOT NULL,
 resultado VARCHAR(20) NOT NULL CHECK (resultado IN ('APLICADA','RECONCILIAR')),
 registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
