package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import java.sql.SQLException;
import java.util.UUID;
import javax.sql.DataSource;

/** Aplica o resultado somente ao comando de cobrança ainda ativo da Saga. */
public final class ResultadoCobrancaRepository {
 private final DataSource db;
 public ResultadoCobrancaRepository(DataSource db){this.db=java.util.Objects.requireNonNull(db);}
 public void receber(JsonNode n)throws SQLException{
  UUID mensagem=id(n,"messageId"),saga=id(n,"sagaId"),os=id(n,"osId"),causa=id(n,"causationId"),operacao=id(n.path("payload"),"operationId");
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   try(var q=c.prepareStatement("INSERT INTO os_inbox_resultado_cobranca(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR') ON CONFLICT DO NOTHING")){
    q.setObject(1,mensagem);q.setString(2,n.toString());if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM os_inbox_resultado_cobranca WHERE mensagem_id=?")){v.setString(1,n.toString());v.setObject(2,mensagem);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Mensagem conflitante");}}c.commit();return;}
   }
   Long versao=null;boolean individual=false, cancelamento=false;
   try(var q=c.prepareStatement("""
    SELECT s.versao FROM os_cancelamento_decisoes_financeiras d JOIN os_cancelamentos x ON x.operacao_id=d.cancelamento_id
    JOIN os_sagas s ON s.id=x.saga_id JOIN os_ordens o ON o.id=x.os_id JOIN os_outbox b ON b.id=d.comando_id
    WHERE x.saga_id=? AND x.os_id=? AND x.estado='AGUARDANDO_COBRANCA_CANCELAMENTO' AND s.etapa='COBRANCA_CANCELAMENTO_PENDENTE' AND o.status='AGUARDANDO_PECAS'
      AND d.decisao='COBRAR' AND d.operacao_id=? AND b.id=? AND b.tipo='SolicitarCobranca' AND b.versao=4 AND b.saga_id=s.id
      AND b.payload->>'operationId'=? AND b.correlation_id=? AND b.correlation_id=x.operacao_id::text
      AND (?='CobrancaDivergente' OR (?='CobrancaApurada' AND d.valor=?)) FOR UPDATE OF d,x,s,o
    """)){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,operacao);q.setObject(4,causa);q.setString(5,operacao.toString());q.setString(6,n.path("correlationId").asText());q.setString(7,n.path("type").asText());q.setString(8,n.path("type").asText());if(n.path("payload").path("valor").isNumber())q.setBigDecimal(9,n.path("payload").path("valor").decimalValue());else q.setNull(9,java.sql.Types.NUMERIC);try(var r=q.executeQuery()){if(r.next()){versao=r.getLong(1);cancelamento=true;}}}
   if(versao==null)try(var q=c.prepareStatement("""
    SELECT s.versao FROM os_fechamentos_multiplos f JOIN os_sagas s ON s.id=f.saga_id
    JOIN os_ordens o ON o.id=f.os_id JOIN os_outbox b ON b.id=f.comando_ativo
    WHERE f.saga_id=? AND f.os_id=? AND f.etapa='COBRANCA' AND s.etapa='COBRANCA' AND o.status='AGUARDANDO_COBRANCA'
      AND b.id=? AND b.saga_id=f.saga_id AND b.tipo='SolicitarCobranca' AND b.versao=3
      AND b.payload->>'operationId'=? AND b.correlation_id=? AND f.correlation_id=b.correlation_id
    FOR UPDATE OF f,s,o
    """)){
    q.setObject(1,saga);q.setObject(2,os);q.setObject(3,causa);q.setString(4,operacao.toString());q.setString(5,n.path("correlationId").asText());
    try(var r=q.executeQuery()){if(r.next())versao=r.getLong(1);}
   }
   if(versao==null)try(var q=c.prepareStatement("""
    SELECT s.versao FROM os_fechamentos f JOIN os_sagas s ON s.id=f.saga_id
    JOIN os_ordens o ON o.id=f.os_id JOIN os_outbox b ON b.id=f.comando_ativo
    WHERE f.saga_id=? AND f.os_id=? AND f.etapa='COBRANCA' AND s.etapa='COBRANCA' AND o.status='AGUARDANDO_COBRANCA'
      AND b.id=? AND b.saga_id=f.saga_id AND b.tipo='SolicitarCobranca' AND b.versao=2
      AND b.payload->>'operationId'=? AND b.correlation_id=? AND f.correlation_id=b.correlation_id
    FOR UPDATE OF f,s,o
    """)){
    q.setObject(1,saga);q.setObject(2,os);q.setObject(3,causa);q.setString(4,operacao.toString());q.setString(5,n.path("correlationId").asText());try(var r=q.executeQuery()){if(r.next()){versao=r.getLong(1);individual=true;}}
   }
   if(versao==null){c.commit();return;}
   boolean apurada="CobrancaApurada".equals(n.path("type").asText());String etapa=apurada?"PAGAMENTO":"DIVERGENCIA_COBRANCA",status=apurada?"AGUARDANDO_PAGAMENTO":"AGUARDANDO_CONCILIACAO";
   if(apurada)try(var q=c.prepareStatement("INSERT INTO os_controle_pagamento(saga_id,os_id,cobranca_id,evento_cobranca_id,correlation_id,valor) VALUES (?,?,?,?,?,?)")){
    q.setObject(1,saga);q.setObject(2,os);q.setObject(3,id(n.path("payload"),"cobrancaId"));q.setObject(4,mensagem);q.setString(5,n.path("correlationId").asText());
    if(n.path("payload").path("valor").isNumber())q.setBigDecimal(6,n.path("payload").path("valor").decimalValue());else q.setNull(6,java.sql.Types.NUMERIC);q.executeUpdate();
   }
   if(cancelamento){try(var q=c.prepareStatement("UPDATE os_cancelamentos SET estado=? WHERE saga_id=?")){q.setString(1,apurada?"AGUARDANDO_PAGAMENTO_CANCELAMENTO":"DIVERGENCIA_COBRANCA_CANCELAMENTO");q.setObject(2,saga);q.executeUpdate();}}
   else try(var q=c.prepareStatement("UPDATE "+(individual?"os_fechamentos":"os_fechamentos_multiplos")+" SET etapa=?,comando_ativo=NULL WHERE saga_id=?")){q.setString(1,etapa);q.setObject(2,saga);q.executeUpdate();}
   FechamentoRepository.transicao(c,saga,os,versao,etapa,status,n.path("type").asText());
   try(var q=c.prepareStatement("UPDATE os_inbox_resultado_cobranca SET resultado='APLICADA' WHERE mensagem_id=?")){q.setObject(1,mensagem);q.executeUpdate();}c.commit();
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
 private static UUID id(JsonNode n,String campo){return UUID.fromString(n.path(campo).asText());}
}
