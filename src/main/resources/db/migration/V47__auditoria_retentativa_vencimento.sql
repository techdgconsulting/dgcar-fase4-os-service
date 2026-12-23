CREATE TABLE os_auditoria_retentativa_vencimento (
    id UUID PRIMARY KEY,
    mensagem_id UUID NOT NULL,
    operador_id UUID NOT NULL,
    iniciada_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    concluida_em TIMESTAMPTZ,
    resultado VARCHAR(24) NOT NULL DEFAULT 'INICIADA'
        CHECK (resultado IN ('INICIADA','PROCESSADO','AGUARDANDO_GERACAO','DIVERGENTE','NAO_ENCONTRADO')),
    CHECK ((resultado = 'INICIADA') = (concluida_em IS NULL))
);
CREATE INDEX os_auditoria_retentativa_mensagem_idx ON os_auditoria_retentativa_vencimento (mensagem_id, iniciada_em);
