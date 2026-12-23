-- Recupera apenas vínculos demonstrados por uma única cadeia histórica completa.
-- As fontes são locais ao OS; esta migração não consulta nem altera o Billing.
WITH fechamentos AS (
 SELECT saga_id,os_id,correlation_id,etapa,comando_ativo,2 AS versao_comando FROM os_fechamentos
 UNION ALL
 SELECT saga_id,os_id,correlation_id,etapa,comando_ativo,3 AS versao_comando FROM os_fechamentos_multiplos
), fechamento_unico AS (
 SELECT f.*,count(*) OVER (PARTITION BY saga_id) AS quantidade FROM fechamentos f
), eventos_aplicados AS (
 SELECT i.*,count(*) OVER (PARTITION BY conteudo->>'sagaId') AS quantidade
 FROM os_inbox_resultado_cobranca i WHERE resultado='APLICADA'
), candidatos AS MATERIALIZED (
 SELECT s.id AS saga_id,o.id AS os_id,i.mensagem_id AS evento_id,
        i.conteudo->'payload'->>'cobrancaId' AS cobranca_texto,
        i.conteudo->'payload'->>'valor' AS valor_texto,f.correlation_id
 FROM os_sagas s
 JOIN os_ordens o ON o.id=s.ordem_id
 JOIN fechamento_unico f ON f.saga_id=s.id AND f.os_id=o.id AND f.quantidade=1
 JOIN eventos_aplicados i ON i.conteudo->>'sagaId'=s.id::text AND i.quantidade=1
 JOIN os_outbox b ON b.id::text=i.conteudo->>'causationId' AND b.saga_id=s.id
 WHERE s.etapa='PAGAMENTO' AND o.status='AGUARDANDO_PAGAMENTO'
   AND f.etapa='PAGAMENTO' AND f.comando_ativo IS NULL
   AND b.tipo='SolicitarCobranca' AND b.versao=f.versao_comando
   AND b.exchange='dgcar.comandos.v1'
   AND b.routing_key=CASE f.versao_comando WHEN 2 THEN 'billing.cobranca.solicitar.v2' ELSE 'billing.cobranca.solicitar.v3' END
   AND b.correlation_id=f.correlation_id AND length(f.correlation_id) BETWEEN 1 AND 128
   AND i.conteudo->>'type'='CobrancaApurada' AND i.conteudo->'version'='1'::jsonb
   AND i.conteudo->>'messageId'=i.mensagem_id::text AND i.conteudo->>'osId'=o.id::text
   AND i.conteudo->>'correlationId'=f.correlation_id
   AND i.conteudo->'payload'->>'operationId'=b.payload->>'operationId'
   AND i.conteudo->'payload'->>'operationId' ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
   AND i.conteudo->'payload'->>'cobrancaId' ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
   AND jsonb_typeof(i.conteudo->'payload'->'valor')='number'
   AND i.conteudo->'payload'->>'valor' ~ '^[0-9]{1,12}(\.[0-9]{1,2})?$'
   AND EXISTS (SELECT 1 FROM os_historico h WHERE h.saga_id=s.id AND h.acao='CobrancaApurada' AND h.etapa='PAGAMENTO' AND h.status='AGUARDANDO_PAGAMENTO')
   AND NOT EXISTS (SELECT 1 FROM os_controle_pagamento p WHERE p.saga_id=s.id)
   AND NOT EXISTS (SELECT 1 FROM os_inbox_resultado_cobranca pendente WHERE pendente.resultado='RECONCILIAR' AND pendente.conteudo->>'sagaId'=s.id::text AND pendente.conteudo->>'type' IN ('CobrancaApurada','CobrancaDivergente'))
   AND NOT EXISTS (SELECT 1 FROM os_inbox_resultado_cobranca outro WHERE outro.resultado='APLICADA' AND outro.mensagem_id<>i.mensagem_id AND outro.conteudo->'payload'->>'cobrancaId'=i.conteudo->'payload'->>'cobrancaId')
)
INSERT INTO os_controle_pagamento(saga_id,os_id,cobranca_id,evento_cobranca_id,correlation_id,valor)
SELECT saga_id,os_id,cobranca_texto::uuid,evento_id,correlation_id,valor_texto::numeric
FROM candidatos
ON CONFLICT DO NOTHING;

-- Consulta operacional: registros que não tiveram evidência suficiente permanecem visíveis.
CREATE VIEW os_recuperacao_pagamento_pendente AS
SELECT s.id AS saga_id,o.id AS os_id,
 CASE
  WHEN (SELECT count(*) FROM os_inbox_resultado_cobranca i WHERE i.resultado='APLICADA' AND i.conteudo->>'sagaId'=s.id::text)=0 THEN 'SEM_EVENTO_APLICADO'
  WHEN (SELECT count(*) FROM os_inbox_resultado_cobranca i WHERE i.resultado='APLICADA' AND i.conteudo->>'sagaId'=s.id::text)>1 THEN 'EVENTOS_APLICADOS_MULTIPLOS'
  ELSE 'EVIDENCIA_INSUFICIENTE_OU_CONFLITANTE'
 END AS motivo
FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id
WHERE s.etapa='PAGAMENTO' AND o.status='AGUARDANDO_PAGAMENTO'
  AND NOT EXISTS (SELECT 1 FROM os_controle_pagamento p WHERE p.saga_id=s.id);
