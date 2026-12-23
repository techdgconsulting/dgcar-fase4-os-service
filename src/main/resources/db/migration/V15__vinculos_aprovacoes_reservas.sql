CREATE TABLE os_orcamentos_aprovados (
 saga_id UUID NOT NULL REFERENCES os_sagas(id),
 os_id UUID NOT NULL REFERENCES os_ordens(id),
 orcamento_id BIGINT NOT NULL CHECK (orcamento_id > 0),
 orcamento_versao INTEGER NOT NULL CHECK (orcamento_versao > 0),
 mensagem_id UUID NOT NULL UNIQUE REFERENCES os_inbox_aprovacoes(mensagem_id),
 itens JSONB NOT NULL CHECK (jsonb_typeof(itens) = 'array'),
 PRIMARY KEY(saga_id, orcamento_id, orcamento_versao)
);
CREATE TABLE os_reservas_confirmadas (
 saga_id UUID NOT NULL REFERENCES os_sagas(id),
 os_id UUID NOT NULL REFERENCES os_ordens(id),
 orcamento_id BIGINT NOT NULL CHECK (orcamento_id > 0),
 orcamento_versao INTEGER NOT NULL CHECK (orcamento_versao > 0),
 reserva_id UUID NOT NULL UNIQUE,
 operacao_id UUID NOT NULL UNIQUE,
 mensagem_id UUID NOT NULL UNIQUE REFERENCES os_inbox_catalog(mensagem_id),
 PRIMARY KEY(saga_id, orcamento_id, orcamento_versao)
);

-- Recupera apenas registros efetivamente aceitos pelas inboxes anteriores.
INSERT INTO os_orcamentos_aprovados(saga_id,os_id,orcamento_id,orcamento_versao,mensagem_id,itens)
SELECT saga_id,os_id,(conteudo->>'orcamentoId')::bigint,(conteudo->>'orcamentoVersao')::integer,mensagem_id,conteudo->'itens'
FROM os_inbox_aprovacoes WHERE COALESCE(conteudo->>'tipo','') <> 'OrcamentoRecusado';

INSERT INTO os_reservas_confirmadas(saga_id,os_id,orcamento_id,orcamento_versao,reserva_id,operacao_id,mensagem_id)
SELECT saga_id,os_id,(conteudo->'payload'->>'orcamentoId')::bigint,(conteudo->'payload'->>'orcamentoVersao')::integer,
       (conteudo->'payload'->>'reservaId')::uuid,(conteudo->'payload'->>'operationId')::uuid,mensagem_id
FROM os_inbox_catalog WHERE tipo='PecasReservadas' AND resultado='APLICADA';
