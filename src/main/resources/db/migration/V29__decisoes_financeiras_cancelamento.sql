CREATE TABLE os_cancelamento_decisoes_financeiras (
    operacao_id UUID PRIMARY KEY,
    cancelamento_id UUID NOT NULL REFERENCES os_cancelamentos(operacao_id),
    responsavel_id UUID NOT NULL,
    decisao VARCHAR(16) NOT NULL CHECK (decisao IN ('COBRAR','DISPENSAR','OUTRO')),
    motivo VARCHAR(500) NOT NULL,
    valor NUMERIC(14,2),
    comando_id UUID UNIQUE REFERENCES os_outbox(id),
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK ((decisao='COBRAR' AND valor IS NOT NULL AND valor>0) OR (decisao<>'COBRAR' AND valor IS NULL))
);
CREATE INDEX os_decisoes_financeiras_cancelamento ON os_cancelamento_decisoes_financeiras(cancelamento_id,registrado_em);
