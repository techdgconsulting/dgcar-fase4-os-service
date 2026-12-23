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

@Testcontainers class AceiteExecucaoRepositoryTest {
 @Container static final PostgreSQLContainer<?> db=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void correlacionaRespostaERegistraDuplicataUmaVez()throws Exception{
  var ds=new PGSimpleDataSource();ds.setURL(db.getJdbcUrl());ds.setUser(db.getUsername());ds.setPassword(db.getPassword());MigracoesOs.aplicar(ds);
  var repo=new PostgresSagaRepository(ds);UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),op=UUID.randomUUID(),causa=UUID.randomUUID();repo.criar(os,saga,Duration.ofDays(7), 1);
  repo.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
  repo.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});
  repo.executar(saga,"ENCAMINHAR",s->{s.aprovarSemPecas(op);return new PostgresSagaRepository.Resultado(true,new PostgresSagaRepository.Mensagem(causa,"SolicitarExecucao",2,"dgcar.comandos.v1","execution.execucao.solicitar.v2","c",UUID.randomUUID(),"{\"operationId\":\""+op+"\",\"orcamentoId\":3,\"orcamentoVersao\":1}"));});
  var json=new ObjectMapper();var aceites=new AceiteExecucaoRepository(ds);
  var divergente=json.readTree(evento(UUID.randomUUID(),saga,os,UUID.randomUUID(),op));aceites.receber(divergente);
  UUID id=UUID.randomUUID();var valido=json.readTree(evento(id,saga,os,causa,op));
  try(var c=ds.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox ADD CONSTRAINT falha_status_execucao CHECK (tipo <> 'SolicitarNotificacao')");}
  try{
   assertThrows(java.sql.SQLException.class,()->aceites.receber(valido));
   try(var c=ds.getConnection();var q=c.prepareStatement("SELECT s.etapa,o.status,(SELECT count(*) FROM os_inbox_aceite_execucao WHERE mensagem_id=?),(SELECT count(*) FROM os_historico WHERE acao='ExecucaoAceita') FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=?")){q.setObject(1,id);q.setObject(2,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("ACEITE_EXECUCAO",r.getString(1));assertEquals("AGUARDANDO_APROVACAO",r.getString(2));assertEquals(0,r.getInt(3));assertEquals(0,r.getInt(4));}}
  }finally{try(var c=ds.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox DROP CONSTRAINT falha_status_execucao");}}
  aceites.receber(valido);aceites.receber(valido);
  var alterado=((com.fasterxml.jackson.databind.node.ObjectNode)valido.deepCopy());alterado.put("correlationId","outro");assertThrows(IllegalArgumentException.class,()->aceites.receber(alterado));
  try(var c=ds.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT s.etapa,o.status,(SELECT count(*) FROM os_inbox_aceite_execucao WHERE resultado='APLICADA'),(SELECT count(*) FROM os_inbox_aceite_execucao WHERE resultado='RECONCILIAR'),(SELECT count(*) FROM os_historico WHERE acao='ExecucaoAceita') FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id")){
   assertTrue(r.next());assertEquals("EXECUCAO",r.getString(1));assertEquals("EM_EXECUCAO",r.getString(2));assertEquals(1,r.getInt(3));assertEquals(1,r.getInt(4));assertEquals(1,r.getInt(5));
  }
  try(var c=ds.getConnection();var q=c.prepareStatement("SELECT payload->>'clienteId',payload->>'tipo',payload->>'corpo',correlation_id,causation_id FROM os_outbox WHERE saga_id=? AND tipo='SolicitarNotificacao'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("1",r.getString(1));assertEquals("STATUS_OS",r.getString(2));assertTrue(r.getString(3).contains("EM_EXECUCAO"));assertEquals("c",r.getString(4));assertEquals(id,r.getObject(5,UUID.class));assertFalse(r.next());}}
 }
 private static String evento(UUID id,UUID saga,UUID os,UUID causa,UUID op){return """
 {"messageId":"%s","type":"ExecucaoAceita","version":2,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","causationId":"%s","sagaId":"%s","osId":"%s","payload":{"operationId":"%s","orcamentoId":3,"orcamentoVersao":1}}
 """.formatted(id,causa,saga,os,op);}
}
