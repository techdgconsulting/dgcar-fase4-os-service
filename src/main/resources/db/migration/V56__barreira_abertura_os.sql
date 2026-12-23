CREATE TABLE os_barreiras_abertura (
    requisicao_id UUID PRIMARY KEY,
    encerrada BOOLEAN NOT NULL DEFAULT FALSE,
    encerrada_em TIMESTAMPTZ,
    CHECK (encerrada = (encerrada_em IS NOT NULL))
);
