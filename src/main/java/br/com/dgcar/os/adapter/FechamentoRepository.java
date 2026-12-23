package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.*;
import java.util.UUID;
import javax.sql.DataSource;

/** Coordena conclusão, baixa, liberação e solicitação de cobrança por transações locais. */
public final class FechamentoRepository {
 private static final ObjectMapper JSON=new ObjectMapper();private final DataSource db;
 public FechamentoRepository(DataSource db){this.db=java.util.Objects.requireNonNull(db);}
 public void conclusao(JsonNode n)throws SQLException{
  UUID mensagem=id(n,"messageId"),saga=id(n,"sagaId"),os=id(n,"osId"),causa=id(n,"causationId"),op=id(n.path("payload"),"operationId");var p=n.path("payload");
  UUID reserva=p.hasNonNull("reservaId")?id(p,"reservaId"):null;String corr=n.path("correlationId").asText();
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   if(!inbox(c,n,mensagem)){c.commit();return;}
   long versao;
   try(var q=c.prepareStatement("""
    SELECT s.versao FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id JOIN os_outbox b ON b.saga_id=s.id
    WHERE s.id=? AND o.id=? AND s.etapa='EXECUCAO' AND s.complemento=false AND o.status='EM_EXECUCAO' AND s.solicitacao_execucao=?
      AND b.id=? AND b.tipo='SolicitarExecucao' AND b.payload->>'operationId'=? AND b.correlation_id=?
      AND b.payload->>'orcamentoId'=? AND b.payload->>'orcamentoVersao'=? AND b.payload->>'reservaId' IS NOT DISTINCT FROM ?
      AND EXISTS(SELECT 1 FROM os_inbox_aceite_execucao i WHERE i.resultado='APLICADA' AND i.conteudo->>'causationId'=b.id::text)
    FOR UPDATE OF s,o
    """)){
    q.setObject(1,saga);q.setObject(2,os);q.setObject(3,op);q.setObject(4,causa);q.setString(5,op.toString());q.setString(6,corr);q.setString(7,p.path("orcamentoId").asText());q.setString(8,p.path("orcamentoVersao").asText());q.setString(9,reserva==null?null:reserva.toString());
    try(var r=q.executeQuery()){if(!r.next()){
     try(var pendente=c.prepareStatement("SELECT 1 FROM os_sagas s JOIN os_outbox b ON b.saga_id=s.id WHERE s.id=? AND s.ordem_id=? AND s.etapa IN ('ACEITE_EXECUCAO','RETOMANDO_COMPLEMENTO') AND s.complemento=false AND s.solicitacao_execucao=? AND b.id=? AND b.tipo='SolicitarExecucao' AND b.correlation_id=? AND b.payload->>'operationId'=?")){
      pendente.setObject(1,saga);pendente.setObject(2,os);pendente.setObject(3,op);pendente.setObject(4,causa);pendente.setString(5,corr);pendente.setString(6,op.toString());
      try(var aguardando=pendente.executeQuery()){if(aguardando.next())throw new SQLException("Aceite da execução ainda não aplicado; reenfileirar conclusão");}
     }
     c.commit();return;}versao=r.getLong(1);}
   }
   if(reserva==null&&!p.path("pecasUtilizadas").isEmpty()){c.commit();return;}
   String etapa=reserva==null?"COBRANCA":p.path("pecasUtilizadas").isEmpty()?"LIBERACAO_ESTOQUE":"BAIXA_ESTOQUE";
   try(var q=c.prepareStatement("INSERT INTO os_fechamentos(saga_id,os_id,conclusao_id,reserva_id,orcamento_id,orcamento_versao,correlation_id,etapa) VALUES (?,?,?,?,?,?,?,?)")){
    q.setObject(1,saga);q.setObject(2,os);q.setObject(3,mensagem);q.setObject(4,reserva);q.setLong(5,p.path("orcamentoId").longValue());q.setInt(6,p.path("orcamentoVersao").intValue());q.setString(7,corr);q.setString(8,etapa);q.executeUpdate();
   }
   if(reserva==null)cobranca(c,saga,os,mensagem,versao,p.path("orcamentoId").longValue(),p.path("orcamentoVersao").intValue(),corr);
   else{
    var payload=JSON.createObjectNode().put("operationId",UUID.randomUUID().toString()).put("reservaId",reserva.toString());
    if("BAIXA_ESTOQUE".equals(etapa))payload.set("itens",p.path("pecasUtilizadas").deepCopy());
    UUID comando=enviar(c,saga,"BAIXA_ESTOQUE".equals(etapa)?"RegistrarUsoPecas":"LiberarReserva","BAIXA_ESTOQUE".equals(etapa)?"catalog.reserva.usar.v2":"catalog.reserva.liberar.v2",corr,mensagem,payload);
    try(var q=c.prepareStatement("UPDATE os_fechamentos SET comando_ativo=? WHERE saga_id=?")){q.setObject(1,comando);q.setObject(2,saga);q.executeUpdate();}
    transicao(c,saga,os,versao,etapa,"AGUARDANDO_CONCILIACAO","ExecucaoConcluida");
   }
   notificarFinalizacao(c,saga,os,mensagem,corr);aplicado(c,mensagem);c.commit();
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
 public void movimento(JsonNode n)throws SQLException{
  UUID mensagem=id(n,"messageId"),saga=id(n,"sagaId"),os=id(n,"osId"),causa=id(n,"causationId");var p=n.path("payload");String tipo=n.path("type").asText();
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   if(!inbox(c,n,mensagem)){c.commit();return;}
   long versao,orcamento;int orcamentoVersao;String corr,etapa;UUID reserva;
   try(var q=c.prepareStatement("""
    SELECT s.versao,f.orcamento_id,f.orcamento_versao,f.correlation_id,f.etapa,f.reserva_id
    FROM os_fechamentos f JOIN os_sagas s ON s.id=f.saga_id JOIN os_ordens o ON o.id=f.os_id JOIN os_outbox b ON b.id=f.comando_ativo
    WHERE f.saga_id=? AND f.os_id=? AND b.id=? AND b.saga_id=f.saga_id
      AND b.payload->>'operationId'=? AND b.payload->>'reservaId'=? AND b.correlation_id=?
      AND ((f.etapa='BAIXA_ESTOQUE' AND s.etapa='BAIXA_ESTOQUE' AND ?='PecasBaixadas' AND b.tipo='RegistrarUsoPecas' AND b.payload->'itens'=CAST(? AS jsonb))
        OR (f.etapa='LIBERACAO_ESTOQUE' AND s.etapa='LIBERACAO_ESTOQUE' AND ?='ReservaLiberada' AND b.tipo='LiberarReserva'))
    FOR UPDATE OF f,s,o
    """)){
    q.setObject(1,saga);q.setObject(2,os);q.setObject(3,causa);q.setString(4,p.path("operationId").asText());q.setString(5,p.path("reservaId").asText());q.setString(6,n.path("correlationId").asText());q.setString(7,tipo);q.setString(8,p.path("itens").toString());q.setString(9,tipo);
    try(var r=q.executeQuery()){if(!r.next()){c.commit();return;}versao=r.getLong(1);orcamento=r.getLong(2);orcamentoVersao=r.getInt(3);corr=r.getString(4);etapa=r.getString(5);reserva=r.getObject(6,UUID.class);}
   }
   if("BAIXA_ESTOQUE".equals(etapa)){
    var payload=JSON.createObjectNode().put("operationId",UUID.randomUUID().toString()).put("reservaId",reserva.toString());
    UUID comando=enviar(c,saga,"LiberarReserva","catalog.reserva.liberar.v2",corr,mensagem,payload);
    try(var q=c.prepareStatement("UPDATE os_fechamentos SET etapa='LIBERACAO_ESTOQUE',comando_ativo=? WHERE saga_id=?")){q.setObject(1,comando);q.setObject(2,saga);q.executeUpdate();}
    transicao(c,saga,os,versao,"LIBERACAO_ESTOQUE","AGUARDANDO_CONCILIACAO","PecasBaixadas");
   }else cobranca(c,saga,os,mensagem,versao,orcamento,orcamentoVersao,corr);
   aplicado(c,mensagem);c.commit();
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
 private static void cobranca(Connection c,UUID saga,UUID os,UUID causa,long versao,long orcamento,int orcamentoVersao,String corr)throws SQLException{
  var p=JSON.createObjectNode().put("operationId",UUID.randomUUID().toString()).put("orcamentoId",orcamento).put("orcamentoVersao",orcamentoVersao);
  try(var q=c.prepareStatement("SELECT i.conteudo->'payload'->'pecasUtilizadas' FROM os_fechamentos f JOIN os_inbox_fechamento i ON i.mensagem_id=f.conclusao_id WHERE f.saga_id=?")){
   q.setObject(1,saga);try(var r=q.executeQuery()){if(!r.next())throw new SQLException("Conclusão não encontrada");try{p.set("pecasUtilizadas",JSON.readTree(r.getString(1)));}catch(java.io.IOException e){throw new SQLException(e);}}
  }
  UUID comando=enviar(c,saga,"SolicitarCobranca","billing.cobranca.solicitar.v2",corr,causa,p);
  try(var q=c.prepareStatement("UPDATE os_fechamentos SET etapa='COBRANCA',comando_ativo=? WHERE saga_id=?")){q.setObject(1,comando);q.setObject(2,saga);q.executeUpdate();}
  transicao(c,saga,os,versao,"COBRANCA","AGUARDANDO_COBRANCA","SolicitarCobranca");
 }
 static UUID enviar(Connection c,UUID saga,String tipo,String rota,String corr,UUID causa,JsonNode payload)throws SQLException{
  UUID id=UUID.randomUUID();try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,?,CAST(? AS jsonb),'dgcar.comandos.v1',?,?,?,?)")){
   q.setObject(1,id);q.setObject(2,saga);q.setString(3,tipo);q.setString(4,payload.toString());q.setString(5,rota);q.setString(6,corr);q.setObject(7,causa);q.setInt(8,"billing.cobranca.solicitar.v3".equals(rota)?3:2);q.executeUpdate();}return id;
 }
 static void notificarFinalizacao(Connection c,UUID saga,UUID os,UUID causa,String corr)throws SQLException{
  try(var q=c.prepareStatement("""
   INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
   SELECT ?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',o.cliente_id,'tipo','STATUS_OS','assunto','Atualização da OS: FINALIZADA','corpo',replace(?::text,o.id::text,o.numero)),'dgcar.comandos.v1','notification.enviar.v1',?,?,2
   FROM os_ordens o WHERE o.id=? AND o.cliente_id IS NOT NULL
   """)){
   q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,UUID.randomUUID().toString());
   q.setString(4,"O serviço da ordem " + os + " foi finalizado. A ordem segue para os procedimentos de fechamento e cobrança.");
   q.setString(5,corr.length()<=128?corr:causa.toString());q.setObject(6,causa);q.setObject(7,os);
   if(q.executeUpdate()!=1)throw new SQLException("OS sem cliente obrigatório; correção dos dados necessária");
  }
 }
 static void transicao(Connection c,UUID saga,UUID os,long versao,String etapa,String status,String acao)throws SQLException{
  try(var q=c.prepareStatement("UPDATE os_sagas SET etapa=?,versao=versao+1 WHERE id=?")){q.setString(1,etapa);q.setObject(2,saga);q.executeUpdate();}
  try(var q=c.prepareStatement("UPDATE os_ordens SET status=? WHERE id=?")){q.setString(1,status);q.setObject(2,os);q.executeUpdate();}
  try(var q=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,?,?,?,?)")){q.setObject(1,saga);q.setLong(2,versao+1);q.setString(3,acao);q.setString(4,status);q.setString(5,etapa);q.executeUpdate();}
 }
 static boolean inbox(Connection c,JsonNode n,UUID id)throws SQLException{
  try(var q=c.prepareStatement("INSERT INTO os_inbox_fechamento(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR') ON CONFLICT DO NOTHING")){q.setObject(1,id);q.setString(2,n.toString());if(q.executeUpdate()==1)return true;}
  try(var q=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM os_inbox_fechamento WHERE mensagem_id=?")){q.setString(1,n.toString());q.setObject(2,id);try(var r=q.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Mensagem conflitante");}}return false;
 }
 static void aplicado(Connection c,UUID id)throws SQLException{try(var q=c.prepareStatement("UPDATE os_inbox_fechamento SET resultado='APLICADA' WHERE mensagem_id=?")){q.setObject(1,id);q.executeUpdate();}}
 DataSource dataSource(){return db;}
 private static UUID id(JsonNode n,String campo){return UUID.fromString(n.path(campo).asText());}
}
