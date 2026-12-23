CREATE TABLE os_ordens (
    id UUID PRIMARY KEY,
    status VARCHAR(40) NOT NULL
);
CREATE TABLE os_sagas (
    id UUID PRIMARY KEY,
    ordem_id UUID NOT NULL UNIQUE REFERENCES os_ordens(id),
    etapa VARCHAR(40) NOT NULL,
    prazo_estoque VARCHAR(80) NOT NULL,
    tentativa_reserva UUID,
    solicitacao_execucao UUID,
    vencimento_estoque TIMESTAMPTZ,
    complemento BOOLEAN NOT NULL,
    versao BIGINT NOT NULL DEFAULT 0
);
CREATE TABLE os_historico (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    saga_id UUID NOT NULL REFERENCES os_sagas(id),
    versao BIGINT NOT NULL,
    acao VARCHAR(100) NOT NULL,
    status VARCHAR(40) NOT NULL,
    etapa VARCHAR(40) NOT NULL,
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (saga_id, versao)
);
CREATE TABLE os_outbox (
    id UUID PRIMARY KEY,
    saga_id UUID NOT NULL REFERENCES os_sagas(id),
    tipo VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    publicado_em TIMESTAMPTZ
);
