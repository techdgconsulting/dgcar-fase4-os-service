CREATE TABLE os_fechamentos_multiplos (
 saga_id UUID PRIMARY KEY REFERENCES os_sagas(id),
 os_id UUID NOT NULL REFERENCES os_ordens(id),
 conclusao_id UUID NOT NULL UNIQUE REFERENCES os_inbox_fechamento(mensagem_id),
 correlation_id VARCHAR(128) NOT NULL,
 etapa VARCHAR(40) NOT NULL,
 comando_ativo UUID REFERENCES os_outbox(id)
);
CREATE TABLE os_fechamento_reservas (
 saga_id UUID NOT NULL REFERENCES os_fechamentos_multiplos(saga_id),
 orcamento_id BIGINT NOT NULL,
 orcamento_versao INTEGER NOT NULL,
 reserva_id UUID NOT NULL,
 pecas_utilizadas JSONB NOT NULL CHECK (jsonb_typeof(pecas_utilizadas)='array'),
 etapa VARCHAR(24) NOT NULL CHECK (etapa IN ('PENDENTE','BAIXA_ESTOQUE','LIBERACAO_ESTOQUE','LIBERADA')),
 PRIMARY KEY(saga_id,reserva_id),
 FOREIGN KEY(saga_id,orcamento_id,orcamento_versao) REFERENCES os_reservas_confirmadas(saga_id,orcamento_id,orcamento_versao)
);
