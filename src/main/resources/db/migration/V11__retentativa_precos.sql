CREATE TABLE os_retentativas_precos (
    solicitacao_id UUID PRIMARY KEY,
    saga_id UUID NOT NULL REFERENCES os_sagas(id),
    os_id UUID NOT NULL REFERENCES os_ordens(id),
    consulta_anterior_id UUID NOT NULL UNIQUE REFERENCES os_outbox(id),
    resposta_anterior_id UUID NOT NULL REFERENCES os_precos_recebidos(mensagem_id),
    nova_consulta_id UUID NOT NULL UNIQUE REFERENCES os_outbox(id),
    responsavel VARCHAR(128) NOT NULL CHECK (length(trim(responsavel)) > 0),
    motivo VARCHAR(500) NOT NULL CHECK (length(trim(motivo)) > 0),
    solicitado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
