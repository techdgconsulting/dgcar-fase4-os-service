CREATE TABLE os_cancelamento_evidencias (
    operacao_id UUID PRIMARY KEY,
    cancelamento_id UUID NOT NULL UNIQUE REFERENCES os_cancelamentos(operacao_id),
    responsavel_id UUID NOT NULL,
    motivo VARCHAR(500) NOT NULL,
    usos JSONB NOT NULL CHECK (jsonb_typeof(usos)='array'),
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
