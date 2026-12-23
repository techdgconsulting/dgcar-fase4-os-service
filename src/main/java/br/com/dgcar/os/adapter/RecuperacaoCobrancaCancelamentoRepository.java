package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Aplica somente o resultado original confirmado pelo Billing para a cobrança de cancelamento. */
public final class RecuperacaoCobrancaCancelamentoRepository {
 private final DataSource db;
 public RecuperacaoCobrancaCancelamentoRepository(DataSource db){this.db=Objects.requireNonNull(db);}
 public boolean recuperar(UUID os,UUID operacao,UUID responsavel,String motivo,JsonNode billing)throws SQLException{
  Objects.requireNonNull(os);Objects.requireNonNull(operacao);Objects.requireNonNull(responsavel);
  if(motivo==null||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim()))throw new IllegalArgumentException("Motivo inválido");
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   UUID cancelamento,saga,decisao,comando;long versao;java.math.BigDecimal valor;String estado,etapa,status;
   try(var q=c.prepareStatement("SELECT x.operacao_id,x.saga_id,s.versao,x.estado,s.etapa,o.status,d.operacao_id,d.comando_id,d.valor FROM os_cancelamentos x JOIN os_sagas s ON s.id=x.saga_id JOIN os_ordens o ON o.id=x.os_id JOIN os_cancelamento_decisoes_financeiras d ON d.cancelamento_id=x.operacao_id AND d.decisao='COBRAR' JOIN os_outbox b ON b.id=d.comando_id AND b.saga_id=x.saga_id AND b.tipo='SolicitarCobranca' AND b.versao=4 AND b.correlation_id=x.operacao_id::text AND b.payload->>'operationId'=d.operacao_id::text WHERE x.os_id=? FOR UPDATE OF x,s,o,d")){q.setObject(1,os);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("Cobrança não encontrada");cancelamento=r.getObject(1,UUID.class);saga=r.getObject(2,UUID.class);versao=r.getLong(3);estado=r.getString(4);etapa=r.getString(5);status=r.getString(6);decisao=r.getObject(7,UUID.class);comando=r.getObject(8,UUID.class);valor=r.getBigDecimal(9);if(r.next())throw new IllegalStateException("Decisões ambíguas");}}
   try(var q=c.prepareStatement("SELECT cancelamento_id,responsavel_id,motivo FROM os_recuperacoes_cobranca_cancelamento WHERE operacao_id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){if(!cancelamento.equals(r.getObject(1,UUID.class))||!responsavel.equals(r.getObject(2,UUID.class))||!motivo.equals(r.getString(3)))throw new IllegalStateException("Operação conflitante");c.commit();return false;}}}
   boolean pendente="AGUARDANDO_COBRANCA_CANCELAMENTO".equals(estado)&&"COBRANCA_CANCELAMENTO_PENDENTE".equals(etapa)&&"AGUARDANDO_PECAS".equals(status);
   boolean divergente="DIVERGENCIA_COBRANCA_CANCELAMENTO".equals(estado)&&"DIVERGENCIA_COBRANCA".equals(etapa)&&"AGUARDANDO_CONCILIACAO".equals(status);
   if(!pendente&&!divergente)throw new IllegalStateException("Estado não permite recuperação");
   var lista=billing.path("cobrancas");if(!billing.isObject()||!os.toString().equals(billing.path("osId").asText())||!lista.isArray()||lista.size()!=1)throw new IllegalStateException("Cobranças incompatíveis no Billing");var b=lista.get(0);var e=b.path("evento");var p=e.path("payload");
   if(!"CONSOLIDADA".equals(b.path("tipo").asText())||!"DECISAO_CANCELAMENTO".equals(b.path("origem").asText())||!"APURADA".equals(b.path("status").asText())||!b.path("valor").isNumber()||valor.compareTo(b.path("valor").decimalValue())!=0||!decisao.toString().equals(b.path("operacaoId").asText())||!saga.toString().equals(b.path("sagaId").asText())||!cancelamento.toString().equals(b.path("correlationId").asText())||!comando.toString().equals(b.path("causationId").asText())||!b.path("pagamentos").isArray()||!b.path("pagamentos").isEmpty())throw new IllegalStateException("Dados financeiros incompatíveis no Billing");
   if(!e.isObject()||!"CobrancaApurada".equals(e.path("type").asText())||e.path("version").asInt()!=1||!e.path("messageId").asText().equals(b.path("eventoId").asText())||!e.path("causationId").asText().equals(comando.toString())||!e.path("correlationId").asText().equals(cancelamento.toString())||!e.path("sagaId").asText().equals(saga.toString())||!e.path("osId").asText().equals(os.toString())||!p.path("operationId").asText().equals(decisao.toString())||!p.path("cobrancaId").asText().equals(b.path("cobrancaId").asText())||!p.path("valor").isNumber()||valor.compareTo(p.path("valor").decimalValue())!=0)throw new IllegalStateException("Evento incompatível no Billing");
   UUID evento=UUID.fromString(e.path("messageId").asText()),cobranca=UUID.fromString(p.path("cobrancaId").asText());
   try(var q=c.prepareStatement("INSERT INTO os_inbox_resultado_cobranca(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR') ON CONFLICT DO NOTHING")){q.setObject(1,evento);q.setString(2,e.toString());q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_inbox_resultado_cobranca SET resultado='APLICADA' WHERE mensagem_id=? AND conteudo=CAST(? AS jsonb) AND resultado='RECONCILIAR'")){q.setObject(1,evento);q.setString(2,e.toString());if(q.executeUpdate()!=1)throw new IllegalStateException("Evento conflitante ou já aplicado");}
   try(var q=c.prepareStatement("INSERT INTO os_controle_pagamento(saga_id,os_id,cobranca_id,evento_cobranca_id,correlation_id,valor) VALUES (?,?,?,?,?,?)")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,cobranca);q.setObject(4,evento);q.setString(5,cancelamento.toString());q.setBigDecimal(6,valor);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_recuperacoes_cobranca_cancelamento(operacao_id,cancelamento_id,responsavel_id,motivo,evento_id) VALUES (?,?,?,?,?)")){q.setObject(1,operacao);q.setObject(2,cancelamento);q.setObject(3,responsavel);q.setString(4,motivo);q.setObject(5,evento);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_cancelamentos SET estado='AGUARDANDO_PAGAMENTO_CANCELAMENTO' WHERE operacao_id=?")){q.setObject(1,cancelamento);q.executeUpdate();}
   FechamentoRepository.transicao(c,saga,os,versao,"PAGAMENTO","AGUARDANDO_PAGAMENTO","COBRANCA_CANCELAMENTO_RECUPERADA");c.commit();return true;
  }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
 }
}
