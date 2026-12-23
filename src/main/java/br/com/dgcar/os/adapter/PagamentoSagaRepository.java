package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.SQLException;
import java.util.UUID;
import javax.sql.DataSource;

/** Operações locais da Saga: a tentativa e seu comando são gravados juntos. */
public final class PagamentoSagaRepository {
 private static final ObjectMapper JSON=new ObjectMapper();private final DataSource db;
 public PagamentoSagaRepository(DataSource db){this.db=java.util.Objects.requireNonNull(db);}
 public boolean solicitar(UUID os,UUID operacao,String resultado)throws SQLException{
  return solicitar(os,operacao,resultado,null);
 }
 public boolean solicitar(UUID os,UUID operacao,String resultado,String metodo)throws SQLException{
  if(!"approved".equals(resultado)&&!"rejected".equals(resultado))throw new IllegalArgumentException();
  if(metodo!=null&&!java.util.Set.of("DINHEIRO","CARTAO_CREDITO","CARTAO_DEBITO","PIX","BOLETO").contains(metodo))throw new IllegalArgumentException();
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   try(var q=c.prepareStatement("SELECT p.os_id,t.resultado_simulado,t.metodo_pagamento FROM os_tentativas_pagamento t JOIN os_controle_pagamento p ON p.saga_id=t.saga_id WHERE t.operacao_id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){if(!os.equals(r.getObject(1,UUID.class))||!resultado.equals(r.getString(2))||!java.util.Objects.equals(metodo,r.getString(3)))throw new IllegalStateException("Operação conflitante");c.commit();return false;}}}
   UUID saga,cobranca,causa,ativa;String corr;java.math.BigDecimal valor;
   try(var q=c.prepareStatement("SELECT p.saga_id,p.cobranca_id,p.evento_cobranca_id,p.correlation_id,p.operacao_ativa,p.valor FROM os_controle_pagamento p JOIN os_sagas s ON s.id=p.saga_id JOIN os_ordens o ON o.id=p.os_id WHERE p.os_id=? AND s.etapa='PAGAMENTO' AND o.status='AGUARDANDO_PAGAMENTO' FOR UPDATE OF p,s,o")){
    q.setObject(1,os);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("OS não está aguardando pagamento");saga=r.getObject(1,UUID.class);cobranca=r.getObject(2,UUID.class);causa=r.getObject(3,UUID.class);corr=r.getString(4);ativa=r.getObject(5,UUID.class);valor=r.getBigDecimal(6);}
   }
   try(var q=c.prepareStatement("SELECT saga_id,resultado_simulado,metodo_pagamento FROM os_tentativas_pagamento WHERE operacao_id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){if(!saga.equals(r.getObject(1,UUID.class))||!resultado.equals(r.getString(2))||!java.util.Objects.equals(metodo,r.getString(3)))throw new IllegalStateException("Operação conflitante");c.commit();return false;}}}
   if(ativa!=null||valor==null||valor.signum()<=0||valor.compareTo(new java.math.BigDecimal("999999999999.99"))>0)throw new IllegalStateException("Tentativa ativa ou valor não processável");
   UUID comando=UUID.randomUUID();var payload=JSON.createObjectNode().put("operationId",operacao.toString()).put("cobrancaId",cobranca.toString()).put("resultadoSimulado",resultado).put("valor",valor);
   if(metodo!=null)payload.put("metodoPagamento",metodo);
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,'SolicitarPagamento',CAST(? AS jsonb),'dgcar.comandos.v1','billing.pagamento.solicitar.v1',?,?,1)")){q.setObject(1,comando);q.setObject(2,saga);q.setString(3,payload.toString());q.setString(4,corr);q.setObject(5,causa);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_tentativas_pagamento(operacao_id,saga_id,comando_id,resultado_simulado,status,metodo_pagamento) VALUES (?,?,?,?,'PENDENTE',?)")){q.setObject(1,operacao);q.setObject(2,saga);q.setObject(3,comando);q.setString(4,resultado);q.setString(5,metodo);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_controle_pagamento SET operacao_ativa=?,comando_ativo=? WHERE saga_id=?")){q.setObject(1,operacao);q.setObject(2,comando);q.setObject(3,saga);q.executeUpdate();}c.commit();return true;
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
 public void receber(JsonNode n)throws SQLException{
  UUID msg=id(n,"messageId"),saga=id(n,"sagaId"),os=id(n,"osId"),causa=id(n,"causationId"),op=id(n.path("payload"),"operationId"),charge=id(n.path("payload"),"cobrancaId");
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   try(var q=c.prepareStatement("INSERT INTO os_inbox_resultado_pagamento(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR') ON CONFLICT DO NOTHING")){q.setObject(1,msg);q.setString(2,n.toString());if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM os_inbox_resultado_pagamento WHERE mensagem_id=?")){v.setString(1,n.toString());v.setObject(2,msg);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Mensagem conflitante");}}c.commit();return;}}
   Long version=null;String tipo=n.path("type").asText();
   try(var q=c.prepareStatement("""
    SELECT s.versao FROM os_controle_pagamento p JOIN os_sagas s ON s.id=p.saga_id JOIN os_ordens o ON o.id=p.os_id
    JOIN os_tentativas_pagamento t ON t.operacao_id=p.operacao_ativa AND t.comando_id=p.comando_ativo
    JOIN os_outbox b ON b.id=p.comando_ativo
    WHERE p.saga_id=? AND p.os_id=? AND p.cobranca_id=? AND p.operacao_ativa=? AND p.comando_ativo=?
      AND p.correlation_id=? AND p.valor=? AND s.etapa='PAGAMENTO' AND o.status='AGUARDANDO_PAGAMENTO'
      AND t.status='PENDENTE' AND b.tipo='SolicitarPagamento' AND b.saga_id=p.saga_id
      AND b.payload->>'operationId'=? AND b.payload->>'cobrancaId'=? AND b.correlation_id=p.correlation_id
      AND ((?='PagamentoAprovado' AND t.resultado_simulado='approved') OR (?='PagamentoRecusado' AND t.resultado_simulado='rejected'))
    FOR UPDATE OF p,s,o,t
    """)){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,charge);q.setObject(4,op);q.setObject(5,causa);q.setString(6,n.path("correlationId").asText());q.setBigDecimal(7,n.path("payload").path("valor").decimalValue());q.setString(8,op.toString());q.setString(9,charge.toString());q.setString(10,tipo);q.setString(11,tipo);try(var r=q.executeQuery()){if(r.next())version=r.getLong(1);}}
   if(version==null){c.commit();return;}
   boolean aprovado="PagamentoAprovado".equals(tipo);
   try(var q=c.prepareStatement("UPDATE os_tentativas_pagamento SET status=? WHERE operacao_id=?")){q.setString(1,aprovado?"APROVADO":"RECUSADO");q.setObject(2,op);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_controle_pagamento SET operacao_ativa=NULL,comando_ativo=NULL WHERE saga_id=?")){q.setObject(1,saga);q.executeUpdate();}
   if(aprovado){UUID cancelamento=null;try(var q=c.prepareStatement("UPDATE os_cancelamentos SET estado='CONCLUIDA',cancelado_em=CURRENT_TIMESTAMP WHERE saga_id=? AND os_id=? AND estado='AGUARDANDO_PAGAMENTO_CANCELAMENTO' RETURNING operacao_id")){q.setObject(1,saga);q.setObject(2,os);try(var r=q.executeQuery()){if(r.next())cancelamento=r.getObject(1,UUID.class);}}
    if(cancelamento!=null){FechamentoRepository.transicao(c,saga,os,version,"CANCELADA","CANCELADA","PAGAMENTO_CANCELAMENTO_APROVADO");
     try(var q=c.prepareStatement("""
      INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
      SELECT ?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',o.cliente_id,'tipo','STATUS_OS','assunto','Atualização da OS: CANCELADA','corpo',replace(?::text,o.id::text,o.numero)),'dgcar.comandos.v1','notification.enviar.v1',?,?,2 FROM os_ordens o WHERE o.id=? AND o.cliente_id IS NOT NULL
      """)){q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,UUID.randomUUID().toString());q.setString(4,"A ordem de serviço "+os+" foi cancelada após a confirmação do pagamento.");q.setString(5,cancelamento.toString());q.setObject(6,msg);q.setObject(7,os);if(q.executeUpdate()!=1)throw new SQLException("OS sem cliente obrigatório");}
     try(var q=c.prepareStatement("UPDATE os_inbox_resultado_pagamento SET resultado='APLICADA' WHERE mensagem_id=?")){q.setObject(1,msg);q.executeUpdate();}c.commit();return;}
   }
   if(aprovado){try(var q=c.prepareStatement("UPDATE os_fechamentos SET etapa='AGUARDANDO_RETIRADA' WHERE saga_id=?")){q.setObject(1,saga);q.executeUpdate();}try(var q=c.prepareStatement("UPDATE os_fechamentos_multiplos SET etapa='AGUARDANDO_RETIRADA' WHERE saga_id=?")){q.setObject(1,saga);q.executeUpdate();}}
   FechamentoRepository.transicao(c,saga,os,version,aprovado?"AGUARDANDO_RETIRADA":"PAGAMENTO",aprovado?"AGUARDANDO_RETIRADA":"AGUARDANDO_PAGAMENTO",tipo);
   if(aprovado){
    try(var q=c.prepareStatement("""
     INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
     SELECT ?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',o.cliente_id,'tipo','STATUS_OS','assunto','Atualização da OS: AGUARDANDO_RETIRADA','corpo',replace(?::text,o.id::text,o.numero)),'dgcar.comandos.v1','notification.enviar.v1',?,?,2
     FROM os_ordens o WHERE o.id=? AND o.cliente_id IS NOT NULL
     """)){
     String corr=n.path("correlationId").asText();q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,UUID.randomUUID().toString());
     q.setString(4,"O pagamento da ordem de serviço " + os + " foi confirmado. O veículo está aguardando retirada.");
     q.setString(5,corr.length()<=128?corr:msg.toString());q.setObject(6,msg);q.setObject(7,os);
     if(q.executeUpdate()!=1)throw new SQLException("OS sem cliente obrigatório; correção dos dados necessária");
    }
   }
   try(var q=c.prepareStatement("UPDATE os_inbox_resultado_pagamento SET resultado='APLICADA' WHERE mensagem_id=?")){q.setObject(1,msg);q.executeUpdate();}c.commit();
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
 private static UUID id(JsonNode n,String field){return UUID.fromString(n.path(field).asText());}
}
