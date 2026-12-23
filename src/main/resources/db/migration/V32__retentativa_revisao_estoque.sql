CREATE TABLE os_retentativas_revisao_estoque (
 operacao_id UUID PRIMARY KEY,
 cancelamento_id UUID NOT NULL REFERENCES os_cancelamentos(operacao_id),
 reserva_id UUID NOT NULL,
 responsavel_id UUID NOT NULL,
 motivo VARCHAR(500) NOT NULL,
 comando_id UUID NOT NULL REFERENCES os_outbox(id),
 registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
