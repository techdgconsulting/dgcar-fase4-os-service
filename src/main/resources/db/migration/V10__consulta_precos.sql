ALTER TABLE os_sagas ADD COLUMN solicitacao_precos_id UUID;
ALTER TABLE os_diagnosticos_recebidos DROP CONSTRAINT os_diagnosticos_recebidos_resultado_check;
ALTER TABLE os_diagnosticos_recebidos ADD CONSTRAINT os_diagnosticos_recebidos_resultado_check
    CHECK (resultado IN ('AGUARDANDO_PRECOS','PRECO_INDISPONIVEL','ORCAMENTO_SOLICITADO','RECONCILIAR'));
CREATE TABLE os_precos_recebidos (
    mensagem_id UUID PRIMARY KEY,
    conteudo JSONB NOT NULL,
    resultado VARCHAR(30) NOT NULL CHECK (resultado IN ('ORCAMENTO_SOLICITADO','PRECO_INDISPONIVEL','RECONCILIAR')),
    recebido_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX os_precos_consulta_resolvida_unica ON os_precos_recebidos ((conteudo->>'causationId'))
    WHERE resultado IN ('ORCAMENTO_SOLICITADO','PRECO_INDISPONIVEL');
