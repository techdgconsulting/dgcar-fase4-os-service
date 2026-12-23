package br.com.dgcar.os.adapter;

import br.com.dgcar.os.domain.DistribuicaoPecas;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.UUID;
import javax.sql.DataSource;

/** Concilia as reservas sequencialmente e solicita a cobrança consolidada. */
public final class FechamentoMultiplasRepository {
 private static final ObjectMapper JSON=new ObjectMapper();
 private final DataSource db;
 public FechamentoMultiplasRepository(DataSource db){this.db=java.util.Objects.requireNonNull(db);}
 public boolean pertence(UUID saga)throws SQLException{try(var c=db.getConnection();var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_fechamentos_multiplos WHERE saga_id=?)")){q.setObject(1,saga);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}

 public void conclusao(JsonNode n)throws SQLException{
  UUID mensagem=id(n,"messageId"),saga=id(n,"sagaId"),os=id(n,"osId"),causa=id(n,"causationId"),op=id(n.path("payload"),"operationId");var p=n.path("payload");String corr=n.path("correlationId").asText();
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   if(!FechamentoRepository.inbox(c,n,mensagem)){c.commit();return;}
   long versao;
   try(var q=c.prepareStatement("""
    SELECT s.versao FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id JOIN os_outbox b ON b.saga_id=s.id
    WHERE s.id=? AND o.id=? AND s.etapa='EXECUCAO' AND o.status='EM_EXECUCAO' AND s.solicitacao_execucao=?
      AND b.id=? AND b.tipo='SolicitarExecucao' AND b.payload->>'operationId'=? AND b.correlation_id=?
      AND b.payload->>'orcamentoId'=? AND b.payload->>'orcamentoVersao'=? AND b.payload->>'reservaId' IS NOT DISTINCT FROM ?
      AND EXISTS(SELECT 1 FROM os_inbox_aceite_execucao i WHERE i.resultado='APLICADA' AND i.conteudo->>'causationId'=b.id::text)
    FOR UPDATE OF s,o
    """)){
    q.setObject(1,saga);q.setObject(2,os);q.setObject(3,op);q.setObject(4,causa);q.setString(5,op.toString());q.setString(6,corr);q.setString(7,p.path("orcamentoId").asText());q.setString(8,p.path("orcamentoVersao").asText());q.setString(9,p.hasNonNull("reservaId")?p.path("reservaId").asText():null);
    try(var r=q.executeQuery()){if(!r.next()){
     try(var pendente=c.prepareStatement("SELECT 1 FROM os_sagas s JOIN os_outbox b ON b.saga_id=s.id WHERE s.id=? AND s.ordem_id=? AND s.etapa IN ('ACEITE_EXECUCAO','RETOMANDO_COMPLEMENTO') AND s.solicitacao_execucao=? AND b.id=? AND b.tipo='SolicitarExecucao' AND b.correlation_id=? AND b.payload->>'operationId'=?")){
      pendente.setObject(1,saga);pendente.setObject(2,os);pendente.setObject(3,op);pendente.setObject(4,causa);pendente.setString(5,corr);pendente.setString(6,op.toString());try(var a=pendente.executeQuery()){if(a.next())throw new SQLException("Aceite da execução pendente");}
     }c.commit();return;
    }versao=r.getLong(1);}
   }
   java.util.List<DistribuicaoPecas.Conciliacao> plano;
   try{plano=calcularPlano(c,n);}catch(IllegalArgumentException|IllegalStateException ex){c.commit();return;}
   iniciarConclusaoValidada(c,n,versao,plano);
   c.commit();
  }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
 }

 /** Executa a conciliação na transação do chamador após a correlação do evento. */
 static java.util.List<DistribuicaoPecas.Conciliacao> calcularPlano(Connection c,JsonNode n)throws SQLException{
  if(c.getAutoCommit())throw new IllegalArgumentException("O fechamento exige uma transação local");
  if(!n.path("payload").path("reservas").isArray())throw new IllegalArgumentException("Reservas da conclusão inválidas");
  var usos=new ArrayList<DistribuicaoPecas.Uso>();for(var reserva:n.path("payload").path("reservas")){var itens=new ArrayList<DistribuicaoPecas.Item>();for(var i:reserva.path("pecas"))itens.add(new DistribuicaoPecas.Item(i.path("pecaId").longValue(),i.path("quantidade").intValue()));usos.add(new DistribuicaoPecas.Uso(id(reserva,"reservaId"),itens));}
  return new PlanoConciliacaoRepository().calcular(c,id(n,"sagaId"),usos);
 }
 static void iniciarConclusaoValidada(Connection c,JsonNode n,long versao,java.util.List<DistribuicaoPecas.Conciliacao> plano)throws SQLException{
  if(c.getAutoCommit())throw new IllegalArgumentException("O fechamento exige uma transação local");
  UUID mensagem=id(n,"messageId"),saga=id(n,"sagaId"),os=id(n,"osId");String corr=n.path("correlationId").asText();
  try(var q=c.prepareStatement("INSERT INTO os_fechamentos_multiplos(saga_id,os_id,conclusao_id,correlation_id,etapa) VALUES (?,?,?,?,'PENDENTE')")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,mensagem);q.setString(4,corr);q.executeUpdate();}
  for(var item:plano){var lista=JSON.createArrayNode();for(var peca:item.pecasUtilizadas())lista.addObject().put("pecaId",peca.pecaId()).put("quantidade",peca.quantidade());
   try(var q=c.prepareStatement("INSERT INTO os_fechamento_reservas(saga_id,orcamento_id,orcamento_versao,reserva_id,pecas_utilizadas,etapa) VALUES (?,?,?,?,CAST(? AS jsonb),'PENDENTE')")){q.setObject(1,saga);q.setLong(2,item.orcamentoId());q.setInt(3,item.orcamentoVersao());q.setObject(4,item.reservaId());q.setString(5,lista.toString());q.executeUpdate();}}
  proxima(c,saga,os,versao,corr,mensagem,"ExecucaoConcluida");FechamentoRepository.notificarFinalizacao(c,saga,os,mensagem,corr);FechamentoRepository.aplicado(c,mensagem);
 }

 public void movimento(JsonNode n)throws SQLException{
  UUID mensagem=id(n,"messageId"),saga=id(n,"sagaId"),os=id(n,"osId"),causa=id(n,"causationId");var p=n.path("payload");String tipo=n.path("type").asText();
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   if(!FechamentoRepository.inbox(c,n,mensagem)){c.commit();return;}
   long versao;String corr,etapa;UUID reserva;
   try(var q=c.prepareStatement("""
    SELECT s.versao,f.correlation_id,r.etapa,r.reserva_id FROM os_fechamentos_multiplos f
    JOIN os_sagas s ON s.id=f.saga_id JOIN os_ordens o ON o.id=f.os_id JOIN os_outbox b ON b.id=f.comando_ativo
    JOIN os_fechamento_reservas r ON r.saga_id=f.saga_id AND r.reserva_id::text=b.payload->>'reservaId'
    WHERE f.saga_id=? AND f.os_id=? AND b.id=? AND b.saga_id=f.saga_id AND s.etapa=f.etapa AND r.etapa=f.etapa
      AND b.payload->>'operationId'=? AND b.payload->>'reservaId'=? AND b.correlation_id=?
      AND ((f.etapa='BAIXA_ESTOQUE' AND ?='PecasBaixadas' AND b.tipo='RegistrarUsoPecas' AND b.payload->'itens'=CAST(? AS jsonb))
        OR (f.etapa='LIBERACAO_ESTOQUE' AND ?='ReservaLiberada' AND b.tipo='LiberarReserva')) FOR UPDATE OF f,s,o,r
    """)){
    q.setObject(1,saga);q.setObject(2,os);q.setObject(3,causa);q.setString(4,p.path("operationId").asText());q.setString(5,p.path("reservaId").asText());q.setString(6,n.path("correlationId").asText());q.setString(7,tipo);q.setString(8,p.path("itens").toString());q.setString(9,tipo);
    try(var r=q.executeQuery()){if(!r.next()){c.commit();return;}versao=r.getLong(1);corr=r.getString(2);etapa=r.getString(3);reserva=r.getObject(4,UUID.class);}
   }
   if("BAIXA_ESTOQUE".equals(etapa))enviarLiberacao(c,saga,os,versao,corr,mensagem,reserva);
   else{try(var q=c.prepareStatement("UPDATE os_fechamento_reservas SET etapa='LIBERADA' WHERE saga_id=? AND reserva_id=?")){q.setObject(1,saga);q.setObject(2,reserva);q.executeUpdate();}proxima(c,saga,os,versao,corr,mensagem,"ReservaLiberada");}
   FechamentoRepository.aplicado(c,mensagem);c.commit();
  }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
 }

 private static void proxima(Connection c,UUID saga,UUID os,long versao,String corr,UUID causa,String acao)throws SQLException{
  UUID reserva=null;JsonNode itens=null;
  try(var q=c.prepareStatement("SELECT reserva_id,pecas_utilizadas FROM os_fechamento_reservas WHERE saga_id=? AND etapa='PENDENTE' ORDER BY orcamento_id,orcamento_versao LIMIT 1 FOR UPDATE")){q.setObject(1,saga);try(var r=q.executeQuery()){if(r.next()){reserva=r.getObject(1,UUID.class);try{itens=JSON.readTree(r.getString(2));}catch(java.io.IOException e){throw new SQLException(e);}}}}
  if(reserva==null){
   var payload=JSON.createObjectNode().put("operationId",UUID.randomUUID().toString());var orcamentos=payload.putArray("orcamentos");
   try(var q=c.prepareStatement("SELECT a.orcamento_id,a.orcamento_versao,a.itens,r.pecas_utilizadas,r.etapa FROM os_orcamentos_aprovados a LEFT JOIN os_fechamento_reservas r ON r.saga_id=a.saga_id AND r.orcamento_id=a.orcamento_id AND r.orcamento_versao=a.orcamento_versao WHERE a.saga_id=? ORDER BY a.orcamento_id,a.orcamento_versao")){
    q.setObject(1,saga);try(var r=q.executeQuery()){while(r.next()){
     JsonNode aprovados,usados;try{aprovados=JSON.readTree(r.getString(3));usados=r.getString(4)==null?JSON.createArrayNode():JSON.readTree(r.getString(4));}catch(java.io.IOException ex){throw new SQLException(ex);}
     if(!aprovados.isEmpty()&&(!"LIBERADA".equals(r.getString(5))||r.getString(4)==null))throw new SQLException("Reserva não conciliada");
     var orc=orcamentos.addObject().put("orcamentoId",r.getLong(1)).put("orcamentoVersao",r.getInt(2));orc.set("pecasUtilizadas",usados);
    }}
   }
   if(orcamentos.isEmpty())throw new SQLException("Nenhum orçamento aprovado");
   UUID comando=FechamentoRepository.enviar(c,saga,"SolicitarCobranca","billing.cobranca.solicitar.v3",corr,causa,payload);
   try(var q=c.prepareStatement("UPDATE os_fechamentos_multiplos SET etapa='COBRANCA',comando_ativo=? WHERE saga_id=?")){q.setObject(1,comando);q.setObject(2,saga);q.executeUpdate();}
   FechamentoRepository.transicao(c,saga,os,versao,"COBRANCA","AGUARDANDO_COBRANCA",acao);return;
  }
  if(itens.isEmpty()){enviarLiberacao(c,saga,os,versao,corr,causa,reserva);return;}
  var payload=JSON.createObjectNode().put("operationId",UUID.randomUUID().toString()).put("reservaId",reserva.toString());payload.set("itens",itens);
  UUID comando=FechamentoRepository.enviar(c,saga,"RegistrarUsoPecas","catalog.reserva.usar.v2",corr,causa,payload);
  atualizar(c,saga,reserva,comando,"BAIXA_ESTOQUE");FechamentoRepository.transicao(c,saga,os,versao,"BAIXA_ESTOQUE","AGUARDANDO_CONCILIACAO",acao);
 }
 private static void enviarLiberacao(Connection c,UUID saga,UUID os,long versao,String corr,UUID causa,UUID reserva)throws SQLException{
  var payload=JSON.createObjectNode().put("operationId",UUID.randomUUID().toString()).put("reservaId",reserva.toString());UUID comando=FechamentoRepository.enviar(c,saga,"LiberarReserva","catalog.reserva.liberar.v2",corr,causa,payload);
  atualizar(c,saga,reserva,comando,"LIBERACAO_ESTOQUE");FechamentoRepository.transicao(c,saga,os,versao,"LIBERACAO_ESTOQUE","AGUARDANDO_CONCILIACAO","LiberarReserva");
 }
 private static void atualizar(Connection c,UUID saga,UUID reserva,UUID comando,String etapa)throws SQLException{
  try(var q=c.prepareStatement("UPDATE os_fechamentos_multiplos SET etapa=?,comando_ativo=? WHERE saga_id=?")){q.setString(1,etapa);q.setObject(2,comando);q.setObject(3,saga);q.executeUpdate();}
  try(var q=c.prepareStatement("UPDATE os_fechamento_reservas SET etapa=? WHERE saga_id=? AND reserva_id=?")){q.setString(1,etapa);q.setObject(2,saga);q.setObject(3,reserva);q.executeUpdate();}
 }
 private static UUID id(JsonNode n,String campo){return UUID.fromString(n.path(campo).asText());}
}
