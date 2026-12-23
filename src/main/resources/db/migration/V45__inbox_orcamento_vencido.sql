CREATE TABLE os_inbox_orcamento_vencido (
    mensagem_id UUID PRIMARY KEY,
    saga_id UUID NOT NULL,
    os_id UUID NOT NULL,
    orcamento_id BIGINT NOT NULL CHECK (orcamento_id > 0),
    orcamento_versao INTEGER NOT NULL CHECK (orcamento_versao > 0),
    geracao_id UUID NOT NULL,
    conteudo JSONB NOT NULL,
    resultado VARCHAR(20) NOT NULL CHECK (resultado IN ('SINALIZADO', 'OBSOLETO')),
    recebido_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (saga_id, orcamento_id, orcamento_versao)
);
