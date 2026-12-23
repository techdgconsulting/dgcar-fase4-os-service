package br.com.dgcar.os.adapter;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class FechamentoRepositoryTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void baixaELiberacaoPrecedemCobrancaEReentregasSaoIdempotentes()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),op=UUID.randomUUID(),comando=UUID.randomUUID(),reserva=UUID.randomUUID();
  var base=new PostgresSagaRepository(db);base.criar(os,saga,Duration.ofDays(7), 1);
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='EM_EXECUCAO' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='EXECUCAO',solicitacao_execucao=? WHERE id=?")){q.setObject(1,op);q.setObject(2,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,versao) VALUES (?,?,'SolicitarExecucao',jsonb_build_object('operationId',?::text,'reservaId',?::text,'orcamentoId',5,'orcamentoVersao',1),'dgcar.comandos.v1','execution.execucao.solicitar.v2','c',2)")){q.setObject(1,comando);q.setObject(2,saga);q.setString(3,op.toString());q.setString(4,reserva.toString());q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aceite_execucao(mensagem_id,conteudo,resultado) VALUES (?,jsonb_build_object('causationId',?::text),'APLICADA')")){q.setObject(1,UUID.randomUUID());q.setString(2,comando.toString());q.executeUpdate();}
  }
  var json=new ObjectMapper();var repo=new FechamentoRepository(db);UUID msg=UUID.randomUUID();
  var conclusao=json.readTree("{\"messageId\":\""+msg+"\",\"sagaId\":\""+saga+"\",\"osId\":\""+os+"\",\"causationId\":\""+comando+"\",\"correlationId\":\"c\",\"payload\":{\"operationId\":\""+op+"\",\"reservaId\":\""+reserva+"\",\"orcamentoId\":5,\"orcamentoVersao\":1,\"pecasUtilizadas\":[{\"pecaId\":1,\"quantidade\":1}]}}");
  try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_sagas SET etapa='ACEITE_EXECUCAO' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
  assertThrows(java.sql.SQLException.class,()->repo.conclusao(conclusao));
  try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_sagas SET etapa='EXECUCAO' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
  try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox ADD CONSTRAINT falha_finalizacao CHECK (tipo <> 'SolicitarNotificacao')");}
  try{assertThrows(java.sql.SQLException.class,()->repo.conclusao(conclusao));assertEquals("EXECUCAO",etapa(db,saga));
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT (SELECT count(*) FROM os_fechamentos WHERE saga_id=?),(SELECT count(*) FROM os_inbox_fechamento WHERE mensagem_id=?)")){q.setObject(1,saga);q.setObject(2,msg);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(0,r.getInt(1));assertEquals(0,r.getInt(2));}}
  }finally{try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox DROP CONSTRAINT falha_finalizacao");}}
  repo.conclusao(conclusao);repo.conclusao(conclusao);assertEquals("BAIXA_ESTOQUE",etapa(db,saga));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT payload->>'tipo',payload->>'assunto',payload->>'corpo',causation_id FROM os_outbox WHERE saga_id=? AND tipo='SolicitarNotificacao'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("STATUS_OS",r.getString(1));assertTrue(r.getString(2).contains("FINALIZADA"));assertTrue(r.getString(3).contains("fechamento e cobrança"));assertEquals(msg,r.getObject(4,UUID.class));assertFalse(r.next());}}
  var comandoBaixa=comando(db,saga);var errado=movimento(json,UUID.randomUUID(),saga,os,UUID.randomUUID(),comandoBaixa,reserva,"PecasBaixadas");repo.movimento(errado);assertEquals("BAIXA_ESTOQUE",etapa(db,saga));
  var baixa=movimento(json,UUID.randomUUID(),saga,os,comandoBaixa[0],comandoBaixa,reserva,"PecasBaixadas");repo.movimento(baixa);repo.movimento(baixa);assertEquals("LIBERACAO_ESTOQUE",etapa(db,saga));
  var comandoLiberacao=comando(db,saga);var liberada=movimento(json,UUID.randomUUID(),saga,os,comandoLiberacao[0],comandoLiberacao,reserva,"ReservaLiberada");repo.movimento(liberada);repo.movimento(liberada);assertEquals("COBRANCA",etapa(db,saga));
  try(var c=db.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT (SELECT count(*) FROM os_outbox WHERE tipo='SolicitarCobranca'),(SELECT count(*) FROM os_inbox_fechamento WHERE resultado='RECONCILIAR'),(SELECT status FROM os_ordens LIMIT 1)")){assertTrue(r.next());assertEquals(1,r.getInt(1));assertEquals(1,r.getInt(2));assertEquals("AGUARDANDO_COBRANCA",r.getString(3));}
 }
 private static String etapa(PGSimpleDataSource d,UUID saga)throws Exception{try(var c=d.getConnection();var q=c.prepareStatement("SELECT etapa FROM os_sagas WHERE id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());return r.getString(1);}}}
 private static UUID[] comando(PGSimpleDataSource d,UUID saga)throws Exception{try(var c=d.getConnection();var q=c.prepareStatement("SELECT b.id,(b.payload->>'operationId')::uuid FROM os_fechamentos f JOIN os_outbox b ON b.id=f.comando_ativo WHERE f.saga_id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());return new UUID[]{r.getObject(1,UUID.class),r.getObject(2,UUID.class)};}}}
 private static com.fasterxml.jackson.databind.JsonNode movimento(ObjectMapper j,UUID msg,UUID saga,UUID os,UUID causa,UUID[] cmd,UUID reserva,String tipo)throws Exception{return j.readTree("{\"messageId\":\""+msg+"\",\"type\":\""+tipo+"\",\"sagaId\":\""+saga+"\",\"osId\":\""+os+"\",\"causationId\":\""+causa+"\",\"correlationId\":\"c\",\"payload\":{\"operationId\":\""+cmd[1]+"\",\"reservaId\":\""+reserva+"\",\"itens\":[{\"pecaId\":1,\"quantidade\":1}]}}");}
}
