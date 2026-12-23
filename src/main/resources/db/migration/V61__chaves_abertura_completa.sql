CREATE TABLE os_chaves_abertura_completa (
    requisicao_id UUID PRIMARY KEY REFERENCES os_barreiras_abertura(requisicao_id),
    conteudo_digest BYTEA NOT NULL CHECK (octet_length(conteudo_digest) = 32),
    criada_em TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
