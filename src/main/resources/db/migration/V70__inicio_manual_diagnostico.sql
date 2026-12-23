CREATE TABLE os_inicios_diagnostico (
    requisicao_id UUID PRIMARY KEY,
    ordem_id UUID NOT NULL REFERENCES os_ordens(id),
    operador_id UUID NOT NULL,
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
