package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Coordena liberações idempotentes após a confirmação das interrupções. */
public final class LiberacaoCancelamentoRepository {
 private static final ObjectMapper JSON=new ObjectMapper();
 private final DataSource db;
 public LiberacaoCancelamentoRepository(DataSource db){this.db=Objects.requireNonNull(db);}
 static void iniciar(Connection c,UUID cancelamento,UUID saga,UUID causa)throws SQLException{
  try(var q=c.prepareStatement("INSERT INTO os_cancelamento_reservas(cancelamento_id,reserva_id,estado) SELECT ?,reserva_id,'PENDENTE' FROM os_reservas_confirmadas WHERE saga_id=?")){q.setObject(1,cancelamento);q.setObject(2,saga);if(q.executeUpdate()==0)throw new SQLException("Cancelamento sem reservas confirmadas");}
  proxima(c,cancelamento,saga,causa);
 }
 private static boolean proxima(Connection c,UUID cancelamento,UUID saga,UUID causa)throws SQLException{
  UUID reserva=null;try(var q=c.prepareStatement("SELECT reserva_id FROM os_cancelamento_reservas WHERE cancelamento_id=? AND estado='PENDENTE' ORDER BY reserva_id LIMIT 1 FOR UPDATE")){q.setObject(1,cancelamento);try(var r=q.executeQuery()){if(r.next())reserva=r.getObject(1,UUID.class);}}
  if(reserva==null)return false;
  var payload=JSON.createObjectNode().put("operationId",UUID.randomUUID().toString()).put("reservaId",reserva.toString());
  UUID comando=FechamentoRepository.enviar(c,saga,"LiberarReserva","catalog.reserva.liberar.v2",cancelamento.toString(),causa,payload);
  try(var q=c.prepareStatement("UPDATE os_cancelamento_reservas SET estado='LIBERANDO',comando_id=? WHERE cancelamento_id=? AND reserva_id=?")){q.setObject(1,comando);q.setObject(2,cancelamento);q.setObject(3,reserva);q.executeUpdate();}
  return true;
 }
 public boolean comandoDoCancelamento(UUID comando)throws SQLException{try(var c=db.getConnection();var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_cancelamento_reservas WHERE comando_id=?)")){q.setObject(1,comando);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
 public void receber(JsonNode n)throws SQLException{
  UUID mensagem=UUID.fromString(n.path("messageId").asText()),saga=UUID.fromString(n.path("sagaId").asText()),os=UUID.fromString(n.path("osId").asText()),causa=UUID.fromString(n.path("causationId").asText()),reserva=UUID.fromString(n.path("payload").path("reservaId").asText()),operacao=UUID.fromString(n.path("payload").path("operationId").asText());
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_cancelamento_reservas WHERE comando_id=?)")){q.setObject(1,causa);try(var r=q.executeQuery()){r.next();if(!r.getBoolean(1)){c.commit();return;}}}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_liberacao_cancelamento(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR') ON CONFLICT DO NOTHING")){
    q.setObject(1,mensagem);q.setString(2,n.toString());if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM os_inbox_liberacao_cancelamento WHERE mensagem_id=?")){v.setString(1,n.toString());v.setObject(2,mensagem);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Evento conflitante");}}c.commit();return;}
   }
   UUID cancelamento;long versao;
   try(var q=c.prepareStatement("""
    SELECT x.operacao_id,s.versao FROM os_cancelamentos x JOIN os_sagas s ON s.id=x.saga_id JOIN os_ordens o ON o.id=x.os_id
    JOIN os_cancelamento_reservas r ON r.cancelamento_id=x.operacao_id JOIN os_outbox b ON b.id=r.comando_id
    WHERE x.saga_id=? AND x.os_id=? AND x.estado='AGUARDANDO_LIBERACAO' AND s.etapa='AGUARDANDO_LIBERACAO_CANCELAMENTO' AND o.status='AGUARDANDO_PECAS'
      AND r.reserva_id=? AND r.comando_id=? AND r.estado='LIBERANDO' AND b.tipo='LiberarReserva' AND b.saga_id=s.id
      AND b.payload->>'operationId'=? AND b.payload->>'reservaId'=? AND b.correlation_id=? FOR UPDATE OF x,s,o,r
    """)){
    q.setObject(1,saga);q.setObject(2,os);q.setObject(3,reserva);q.setObject(4,causa);q.setString(5,operacao.toString());q.setString(6,reserva.toString());q.setString(7,n.path("correlationId").asText());try(var r=q.executeQuery()){if(!r.next()){c.commit();return;}cancelamento=r.getObject(1,UUID.class);versao=r.getLong(2);}
   }
   try(var q=c.prepareStatement("UPDATE os_cancelamento_reservas SET estado='LIBERADA',evento_id=? WHERE cancelamento_id=? AND reserva_id=?")){q.setObject(1,mensagem);q.setObject(2,cancelamento);q.setObject(3,reserva);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_inbox_liberacao_cancelamento SET resultado='APLICADA' WHERE mensagem_id=?")){q.setObject(1,mensagem);q.executeUpdate();}
   if(!proxima(c,cancelamento,saga,mensagem)){
    try(var q=c.prepareStatement("UPDATE os_cancelamentos SET estado='CONCLUIDA',cancelado_em=CURRENT_TIMESTAMP WHERE operacao_id=?")){q.setObject(1,cancelamento);q.executeUpdate();}
    FechamentoRepository.transicao(c,saga,os,versao,"CANCELADA","CANCELADA","OS_CANCELADA_APOS_LIBERACOES");
    try(var q=c.prepareStatement("""
     INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
     SELECT ?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',o.cliente_id,'tipo','STATUS_OS','assunto','Atualização da OS: CANCELADA','corpo',replace(?::text,o.id::text,o.numero)),'dgcar.comandos.v1','notification.enviar.v1',?,?,2 FROM os_ordens o WHERE o.id=? AND o.cliente_id IS NOT NULL
     """)){q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,UUID.randomUUID().toString());q.setString(4,"A ordem de serviço " + os + " foi cancelada.");q.setString(5,cancelamento.toString());q.setObject(6,mensagem);q.setObject(7,os);if(q.executeUpdate()!=1)throw new SQLException("OS sem cliente obrigatório");}
   }
   c.commit();
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
}
