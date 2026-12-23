CREATE TABLE os_eventos_reposicao (
 mensagem_id UUID PRIMARY KEY,
 operacao_id UUID NOT NULL UNIQUE,
 peca_id BIGINT NOT NULL CHECK (peca_id > 0),
 conteudo JSONB NOT NULL,
 recebido_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX os_eventos_reposicao_peca ON os_eventos_reposicao(peca_id,recebido_em);
CREATE TABLE os_retentativas_reposicao (
 mensagem_id UUID NOT NULL REFERENCES os_eventos_reposicao(mensagem_id),
 saga_id UUID NOT NULL REFERENCES os_sagas(id),
 tentativa_anterior UUID NOT NULL,
 tentativa_nova UUID NOT NULL UNIQUE,
 registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
 PRIMARY KEY(mensagem_id,saga_id)
);
