package br.com.dgcar.os.adapter;
import com.fasterxml.jackson.databind.JsonNode;
import java.sql.SQLException;
import java.util.UUID;
import javax.sql.DataSource;

/** Correlaciona aceite à solicitação ativa e confirma inbox, status e histórico. */
public final class AceiteExecucaoRepository {
 private final DataSource db;
 public AceiteExecucaoRepository(DataSource db){this.db=java.util.Objects.requireNonNull(db);}
 public void receber(JsonNode n)throws SQLException{
  UUID mensagem=UUID.fromString(n.path("messageId").asText()),saga=UUID.fromString(n.path("sagaId").asText()),os=UUID.fromString(n.path("osId").asText()),causa=UUID.fromString(n.path("causationId").asText()),operacao=UUID.fromString(n.path("payload").path("operationId").asText());
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aceite_execucao(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR') ON CONFLICT DO NOTHING")){
    q.setObject(1,mensagem);q.setString(2,n.toString());if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM os_inbox_aceite_execucao WHERE mensagem_id=?")){v.setString(1,n.toString());v.setObject(2,mensagem);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Mensagem conflitante");}}c.commit();return;}
   }
   long versao;String statusAtual;
   try(var q=c.prepareStatement("""
     SELECT s.versao,o.status FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id JOIN os_outbox b ON b.saga_id=s.id
     WHERE s.id=? AND o.id=? AND s.etapa='ACEITE_EXECUCAO' AND s.solicitacao_execucao=?
       AND b.id=? AND b.tipo='SolicitarExecucao' AND b.payload->>'operationId'=? AND b.correlation_id=?
       AND b.payload->>'orcamentoId'=? AND b.payload->>'orcamentoVersao'=?
       AND b.payload->>'reservaId' IS NOT DISTINCT FROM ?
     FOR UPDATE OF s,o
     """)){
    q.setObject(1,saga);q.setObject(2,os);q.setObject(3,operacao);q.setObject(4,causa);q.setString(5,operacao.toString());q.setString(6,n.path("correlationId").asText());q.setString(7,n.path("payload").path("orcamentoId").asText());q.setString(8,n.path("payload").path("orcamentoVersao").asText());q.setString(9,n.path("payload").hasNonNull("reservaId")?n.path("payload").path("reservaId").asText():null);
    try(var r=q.executeQuery()){if(!r.next()){c.commit();return;}versao=r.getLong(1);statusAtual=r.getString(2);}
   }
   UUID complemento=null;
   try(var q=c.prepareStatement("SELECT d.operacao_id FROM os_sagas s JOIN os_diagnosticos_complementares d ON d.saga_id=s.id AND d.comando_id=s.solicitacao_diagnostico_id WHERE s.id=? AND s.complemento=true AND EXISTS (SELECT 1 FROM os_complemento_pausas p WHERE p.complemento_id=d.operacao_id AND p.estado='PAUSADA')")){q.setObject(1,saga);try(var r=q.executeQuery()){if(r.next())complemento=r.getObject(1,UUID.class);}}
   if(complemento!=null){
    new PausaComplementoRepository(db).iniciarRetomadas(c,saga,complemento);
    FechamentoRepository.transicao(c,saga,os,versao,"RETOMANDO_COMPLEMENTO",statusAtual,"RETOMADAS_COMPLEMENTO_SOLICITADAS");
    try(var q=c.prepareStatement("UPDATE os_inbox_aceite_execucao SET resultado='APLICADA' WHERE mensagem_id=?")){q.setObject(1,mensagem);q.executeUpdate();}c.commit();return;
   }
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='EM_EXECUCAO' WHERE id=? AND status IN ('AGUARDANDO_APROVACAO','AGUARDANDO_PECAS')")){q.setObject(1,os);if(q.executeUpdate()!=1)throw new SQLException("Status incompatível");}
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='EXECUCAO',vencimento_estoque=NULL,versao=versao+1 WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,?,'ExecucaoAceita','EM_EXECUCAO','EXECUCAO')")){q.setObject(1,saga);q.setLong(2,versao+1);q.executeUpdate();}
   try(var q=c.prepareStatement("""
     INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
     SELECT ?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',o.cliente_id,'tipo','STATUS_OS','assunto','Atualização da OS: EM_EXECUCAO','corpo',replace(?::text,o.id::text,o.numero)),'dgcar.comandos.v1','notification.enviar.v1',?,?,2
     FROM os_ordens o WHERE o.id=? AND o.cliente_id IS NOT NULL
     """)){
    String correlacao=n.path("correlationId").asText();
    q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,UUID.randomUUID().toString());q.setString(4,"A ordem de serviço " + os + " está com status EM_EXECUCAO.");
    q.setString(5,correlacao.length()<=128?correlacao:mensagem.toString());q.setObject(6,mensagem);q.setObject(7,os);
    if(q.executeUpdate()!=1)throw new SQLException("OS sem cliente obrigatório; correção dos dados necessária");
   }
   try(var q=c.prepareStatement("UPDATE os_inbox_aceite_execucao SET resultado='APLICADA' WHERE mensagem_id=?")){q.setObject(1,mensagem);q.executeUpdate();}c.commit();
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
}
