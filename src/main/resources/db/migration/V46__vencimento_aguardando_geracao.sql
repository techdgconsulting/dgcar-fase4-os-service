CREATE TABLE os_vencimento_aguardando_geracao (
    mensagem_id UUID PRIMARY KEY,
    geracao_id UUID NOT NULL,
    conteudo JSONB NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDENTE' CHECK (status IN ('PENDENTE','DIVERGENTE')),
    recebido_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX os_vencimento_aguardando_geracao_idx ON os_vencimento_aguardando_geracao (geracao_id, status);
