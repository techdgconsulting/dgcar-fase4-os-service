package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import com.rabbitmq.client.ConnectionFactory;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers class ReposicaoSagaIntegracaoTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @Test void eventoAntesDaRespostaReiniciaReservaIntegralUmaVez()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var sagas=new PostgresSagaRepository(db);var repo=new ReposicaoSagaRepository(db);UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),tentativa=UUID.randomUUID(),mensagem=UUID.randomUUID(),operacao=UUID.randomUUID();
  sagas.criar(os,saga,Duration.ofDays(7),1);
  sagas.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
  sagas.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});
  String payload="{\"operationId\":\""+tentativa+"\",\"orcamentoId\":123,\"orcamentoVersao\":1,\"itens\":[{\"pecaId\":10,\"quantidade\":2},{\"pecaId\":11,\"quantidade\":1}]}";
  sagas.executar(saga,"RESERVA",s->{s.aprovarComPecas(tentativa);return new PostgresSagaRepository.Resultado(true,new PostgresSagaRepository.Mensagem(UUID.randomUUID(),"SolicitarReservaPecas",2,"dgcar.comandos.v1","catalog.reserva.solicitar.v2","corr",null,payload));});
  var f=new ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");var consumidor=new ConsumidorReposicaoRabbit(f,repo,5000);
  String evento="{\"messageId\":\""+mensagem+"\",\"type\":\"EstoqueReposto\",\"version\":1,\"occurredAt\":\"2026-01-01T00:00:00Z\",\"payload\":{\"operationId\":\""+operacao+"\",\"pecaId\":10}}";
  try(var conn=f.newConnection();var canal=conn.createChannel()){
   ConsumidorReposicaoRabbit.declarar(canal);canal.basicPublish(ConsumidorReposicaoRabbit.EXCHANGE,ConsumidorReposicaoRabbit.ROTA,null,evento.getBytes(StandardCharsets.UTF_8));
   assertTrue(consumidor.consumirUm());assertFalse(repo.retentarUma());
   sagas.executar(saga,"ESTOQUE_INSUFICIENTE",s->new PostgresSagaRepository.Resultado(s.estoqueInsuficiente(tentativa,Instant.parse("2026-01-01T00:00:00Z")),null));
   var pool=java.util.concurrent.Executors.newFixedThreadPool(2);var inicio=new java.util.concurrent.CountDownLatch(1);
   try{
    java.util.concurrent.Callable<Boolean> tarefa=()->{inicio.await();return repo.retentarUma();};
    var a=pool.submit(tarefa);var b=pool.submit(tarefa);inicio.countDown();
    assertNotEquals(a.get(15,java.util.concurrent.TimeUnit.SECONDS),b.get(15,java.util.concurrent.TimeUnit.SECONDS));
   }finally{pool.shutdownNow();}
   assertFalse(repo.retentarUma());
   canal.basicPublish(ConsumidorReposicaoRabbit.EXCHANGE,ConsumidorReposicaoRabbit.ROTA,null,evento.getBytes(StandardCharsets.UTF_8));assertTrue(consumidor.consumirUm());assertFalse(repo.retentarUma());
   canal.basicPublish(ConsumidorReposicaoRabbit.EXCHANGE,ConsumidorReposicaoRabbit.ROTA,null,"{}".getBytes(StandardCharsets.UTF_8));assertTrue(consumidor.consumirUm());assertNotNull(canal.basicGet(ConsumidorReposicaoRabbit.FALHAS,true));
  }
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT o.status,s.etapa,s.tentativa_reserva,s.vencimento_estoque,b.payload::text,b.causation_id FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id JOIN os_outbox b ON b.saga_id=s.id AND b.payload->>'operationId'=s.tentativa_reserva::text WHERE s.id=?")){
   q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("AGUARDANDO_PECAS",r.getString(1));assertEquals("RESERVA",r.getString(2));assertNotEquals(tentativa,r.getObject(3,UUID.class));assertEquals(Instant.parse("2026-01-08T00:00:00Z"),r.getTimestamp(4).toInstant());var json=new com.fasterxml.jackson.databind.ObjectMapper().readTree(r.getString(5));assertEquals(2,json.get("itens").size());assertEquals(mensagem,r.getObject(6,UUID.class));assertFalse(r.next());}
  }
 }
 @Test void umaReposicaoAtendeDuasSagasSemDuplicarTentativas()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var sagas=new PostgresSagaRepository(db);var repo=new ReposicaoSagaRepository(db);UUID evento=UUID.randomUUID(),operacao=UUID.randomUUID();
  for(int i=0;i<2;i++){
   UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),tentativa=UUID.randomUUID();sagas.criar(os,saga,Duration.ofDays(7),1);
   sagas.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
   sagas.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});
   String payload="{\"operationId\":\""+tentativa+"\",\"orcamentoId\":321,\"orcamentoVersao\":1,\"itens\":[{\"pecaId\":991,\"quantidade\":1}]}";
   sagas.executar(saga,"RESERVA",s->{s.aprovarComPecas(tentativa);return new PostgresSagaRepository.Resultado(true,new PostgresSagaRepository.Mensagem(UUID.randomUUID(),"SolicitarReservaPecas",2,"dgcar.comandos.v1","catalog.reserva.solicitar.v2","corr",null,payload));});
   sagas.executar(saga,"SEM_ESTOQUE",s->new PostgresSagaRepository.Resultado(s.estoqueInsuficiente(tentativa,Instant.parse("2026-01-01T00:00:00Z")),null));
  }
  String corpo="{\"messageId\":\""+evento+"\",\"type\":\"EstoqueReposto\",\"version\":1,\"occurredAt\":\"2026-01-01T00:00:00Z\",\"payload\":{\"operationId\":\""+operacao+"\",\"pecaId\":991}}";
  repo.receber(evento,operacao,991,corpo);assertTrue(repo.retentarUma());assertTrue(repo.retentarUma());assertFalse(repo.retentarUma());
  try(var c=db.getConnection();var p=c.prepareStatement("SELECT count(*),count(DISTINCT saga_id) FROM os_retentativas_reposicao WHERE mensagem_id=?")){p.setObject(1,evento);try(var r=p.executeQuery()){assertTrue(r.next());assertEquals(2,r.getInt(1));assertEquals(2,r.getInt(2));}}
 }
}
