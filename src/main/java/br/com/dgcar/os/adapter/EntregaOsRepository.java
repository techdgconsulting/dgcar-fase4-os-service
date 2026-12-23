package br.com.dgcar.os.adapter;

import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Registra a entrega e sua notificação na mesma transação da OS. */
public final class EntregaOsRepository {
 private final DataSource db;
 public EntregaOsRepository(DataSource db){this.db=Objects.requireNonNull(db);}
 public record Entrega(UUID operacaoId,UUID osId,UUID responsavelId,java.time.Instant entregueEm,java.time.Instant encerradoEm){}
 public Entrega consultar(UUID os)throws SQLException{
  Objects.requireNonNull(os);
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT operacao_id,os_id,responsavel_id,entregue_em,encerrado_em FROM os_entregas WHERE os_id=?")){
   q.setObject(1,os);try(var r=q.executeQuery()){if(!r.next())return null;var encerrado=r.getTimestamp(5);return new Entrega(r.getObject(1,UUID.class),r.getObject(2,UUID.class),r.getObject(3,UUID.class),r.getTimestamp(4).toInstant(),encerrado==null?null:encerrado.toInstant());}
  }
 }
 public boolean entregar(UUID os,UUID operacao,UUID responsavel)throws SQLException{
  Objects.requireNonNull(os);Objects.requireNonNull(operacao);Objects.requireNonNull(responsavel);
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   UUID saga;long versao;String status,etapa;
   try(var q=c.prepareStatement("SELECT s.id,s.versao,o.status,s.etapa FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id WHERE o.id=? FOR UPDATE OF o,s")){
    q.setObject(1,os);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("OS não encontrada");saga=r.getObject(1,UUID.class);versao=r.getLong(2);status=r.getString(3);etapa=r.getString(4);}
   }
   try(var q=c.prepareStatement("SELECT os_id,responsavel_id FROM os_entregas WHERE operacao_id=?")){
    q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){
     if(!os.equals(r.getObject(1,UUID.class))||!responsavel.equals(r.getObject(2,UUID.class)))throw new IllegalStateException("Operação de entrega conflitante");
     c.commit();return false;
    }}
   }
   if(!"AGUARDANDO_RETIRADA".equals(status)||!"AGUARDANDO_RETIRADA".equals(etapa))throw new IllegalStateException("OS não está aguardando retirada");
   try(var q=c.prepareStatement("INSERT INTO os_entregas(operacao_id,os_id,saga_id,responsavel_id) VALUES (?,?,?,?)")){q.setObject(1,operacao);q.setObject(2,os);q.setObject(3,saga);q.setObject(4,responsavel);q.executeUpdate();}
   FechamentoRepository.transicao(c,saga,os,versao,"ENTREGUE","ENTREGUE","VEICULO_ENTREGUE");
   try(var q=c.prepareStatement("UPDATE os_entregas SET encerrado_em=clock_timestamp() WHERE operacao_id=?")){q.setObject(1,operacao);if(q.executeUpdate()!=1)throw new SQLException("Entrega não encontrada para encerramento");}
   try(var q=c.prepareStatement("""
    INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
    SELECT ?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',o.cliente_id,'tipo','STATUS_OS','assunto','Atualização da OS: ENTREGUE','corpo',replace(?::text,o.id::text,o.numero)),'dgcar.comandos.v1','notification.enviar.v1',?,?,2
    FROM os_ordens o WHERE o.id=? AND o.cliente_id IS NOT NULL
    """)){
    q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,UUID.randomUUID().toString());q.setString(4,"O veículo da ordem de serviço " + os + " foi entregue.");q.setString(5,operacao.toString());q.setObject(6,operacao);q.setObject(7,os);
    if(q.executeUpdate()!=1)throw new SQLException("OS sem cliente obrigatório; correção dos dados necessária");
   }
   c.commit();return true;
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
}
