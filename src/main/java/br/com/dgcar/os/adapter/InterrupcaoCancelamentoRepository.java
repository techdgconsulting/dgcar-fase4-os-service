package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Correlaciona confirmações e inicia a liberação após todas as interrupções. */
public final class InterrupcaoCancelamentoRepository {
 private final DataSource db;
 public InterrupcaoCancelamentoRepository(DataSource db){this.db=Objects.requireNonNull(db);}
 public void receber(JsonNode n)throws SQLException{
  UUID mensagem=UUID.fromString(n.path("messageId").asText()),saga=UUID.fromString(n.path("sagaId").asText()),os=UUID.fromString(n.path("osId").asText()),causa=UUID.fromString(n.path("causationId").asText()),execucao=UUID.fromString(n.path("payload").path("executionOperationId").asText());
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   try(var q=c.prepareStatement("INSERT INTO os_inbox_interrupcao_cancelamento(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR') ON CONFLICT DO NOTHING")){
    q.setObject(1,mensagem);q.setString(2,n.toString());if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM os_inbox_interrupcao_cancelamento WHERE mensagem_id=?")){v.setString(1,n.toString());v.setObject(2,mensagem);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Evento conflitante");}}c.commit();return;}
   }
   if(PreparacaoRecuperacaoV2Repository.receberInterrupcao(c,n,mensagem,saga,os,causa,execucao)){c.commit();return;}
   UUID cancelamento;long versao;
   try(var q=c.prepareStatement("""
    SELECT x.operacao_id,s.versao FROM os_cancelamentos x JOIN os_sagas s ON s.id=x.saga_id JOIN os_ordens o ON o.id=x.os_id
    JOIN os_cancelamento_interrupcoes i ON i.cancelamento_id=x.operacao_id JOIN os_outbox b ON b.id=i.comando_id
    WHERE x.saga_id=? AND x.os_id=? AND x.estado IN ('INTERROMPENDO','REVISAO_OPERACIONAL') AND s.etapa='INTERRUPCAO_CANCELAMENTO' AND o.status='AGUARDANDO_PECAS'
      AND i.execucao_id=? AND i.comando_id=? AND i.estado='PENDENTE' AND b.tipo='SolicitarInterrupcao' AND b.saga_id=s.id
      AND b.payload->>'executionOperationId'=? AND b.correlation_id=? FOR UPDATE OF x,s,o,i
    """)){
    q.setObject(1,saga);q.setObject(2,os);q.setObject(3,execucao);q.setObject(4,causa);q.setString(5,execucao.toString());q.setString(6,n.path("correlationId").asText());
    try(var r=q.executeQuery()){if(!r.next()){c.commit();return;}cancelamento=r.getObject(1,UUID.class);versao=r.getLong(2);}
   }
   boolean recusada="InterrupcaoRecusada".equals(n.path("type").asText());
   try(var q=c.prepareStatement("UPDATE os_cancelamento_interrupcoes SET estado=?,evento_id=? WHERE cancelamento_id=? AND execucao_id=?")){q.setString(1,recusada?"RECUSADA":"CONFIRMADA");q.setObject(2,mensagem);q.setObject(3,cancelamento);q.setObject(4,execucao);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_inbox_interrupcao_cancelamento SET resultado='APLICADA' WHERE mensagem_id=?")){q.setObject(1,mensagem);q.executeUpdate();}
   if(recusada){try(var q=c.prepareStatement("UPDATE os_cancelamentos SET estado='REVISAO_OPERACIONAL' WHERE operacao_id=?")){q.setObject(1,cancelamento);q.executeUpdate();}FechamentoRepository.transicao(c,saga,os,versao,"INTERRUPCAO_CANCELAMENTO","AGUARDANDO_PECAS","INTERRUPCAO_RECUSADA_EXECUCAO_CONCLUIDA");}
   boolean faltam;try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_cancelamento_interrupcoes WHERE cancelamento_id=? AND estado<>'CONFIRMADA')")){q.setObject(1,cancelamento);try(var r=q.executeQuery()){r.next();faltam=r.getBoolean(1);}}
   if(!faltam){
    try(var q=c.prepareStatement("UPDATE os_cancelamentos SET estado='AGUARDANDO_LIBERACAO' WHERE operacao_id=?")){q.setObject(1,cancelamento);q.executeUpdate();}
    FechamentoRepository.transicao(c,saga,os,versao,"AGUARDANDO_LIBERACAO_CANCELAMENTO","AGUARDANDO_PECAS","INTERRUPCOES_CONFIRMADAS");
    LiberacaoCancelamentoRepository.iniciar(c,cancelamento,saga,mensagem);
   }
   c.commit();
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
}
