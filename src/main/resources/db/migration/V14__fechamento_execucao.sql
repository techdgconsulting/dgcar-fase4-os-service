CREATE TABLE os_fechamentos (
 saga_id UUID PRIMARY KEY REFERENCES os_sagas(id),
 os_id UUID NOT NULL,
 conclusao_id UUID NOT NULL UNIQUE,
 reserva_id UUID,
 orcamento_id BIGINT NOT NULL CHECK (orcamento_id>0),
 orcamento_versao INTEGER NOT NULL CHECK (orcamento_versao>0),
 correlation_id VARCHAR(128) NOT NULL,
 etapa VARCHAR(32) NOT NULL,
 comando_ativo UUID
);
CREATE TABLE os_inbox_fechamento (
 mensagem_id UUID PRIMARY KEY,
 conteudo JSONB NOT NULL,
 resultado VARCHAR(32) NOT NULL,
 registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
