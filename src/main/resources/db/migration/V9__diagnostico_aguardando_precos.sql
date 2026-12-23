ALTER TABLE os_sagas ADD COLUMN solicitacao_diagnostico_id UUID;
CREATE TABLE os_diagnosticos_recebidos (
    mensagem_id UUID PRIMARY KEY,
    saga_id UUID NOT NULL,
    os_id UUID NOT NULL,
    conteudo JSONB NOT NULL,
    resultado VARCHAR(30) NOT NULL CHECK (resultado IN ('AGUARDANDO_PRECOS','RECONCILIAR')),
    recebido_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
