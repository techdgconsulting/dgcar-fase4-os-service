package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.application.AprovacaoOrcamentoService;
import br.com.dgcar.os.application.SolicitacaoOrcamentoService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.ConnectionFactory;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class NotificacaoOrcamentoTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @org.junit.jupiter.api.BeforeEach void limpar()throws Exception{var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());try(var c=db.getConnection();var s=c.createStatement()){s.execute("DROP SCHEMA public CASCADE");s.execute("CREATE SCHEMA public");}}
 @Test void eventoPersistidoUmaVezReverteFalhasEProtegeCorrelacao()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var repo=new PostgresSagaRepository(db);UUID os=UUID.randomUUID(),saga=UUID.randomUUID();repo.criar(os,saga,Duration.ofDays(7), 1);
  try(var c=db.getConnection();var p=c.prepareStatement("UPDATE os_ordens SET cliente_id=123 WHERE id=?")){p.setObject(1,os);p.executeUpdate();}
  repo.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
  new SolicitacaoOrcamentoService(repo).solicitar(new SolicitacaoOrcamentoService.Diagnostico(UUID.randomUUID(),saga,os,UUID.randomUUID(),1,"corr-123",List.of(new SolicitacaoOrcamentoService.Item(SolicitacaoOrcamentoService.Tipo.PECA,1,"Filtro",1,new BigDecimal("20.00")))));
  UUID causa;try(var c=db.getConnection();var q=c.prepareStatement("SELECT id FROM os_outbox WHERE saga_id=? AND tipo='SolicitarOrcamento'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());causa=r.getObject(1,UUID.class);}}
  var f=new ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");
  var consumer=new ConsumidorBillingRabbit(f,new AprovacaoOrcamentoService(repo),repo,5000);var json=new ObjectMapper();UUID msg=UUID.randomUUID();
  var evento=json.createObjectNode().put("messageId",msg.toString()).put("type","OrcamentoGerado").put("version",2).put("occurredAt","2026-01-01T00:00:00Z").put("correlationId","corr-123").put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",causa.toString());
  evento.putObject("payload").put("orcamentoId",100).put("orcamentoVersao",1).putArray("itens").addObject().put("pecaId",1).put("quantidade",1);
  try(var conn=f.newConnection();var ch=conn.createChannel()){
   ConsumidorBillingRabbit.declarar(ch);ch.confirmSelect();
   var errado=evento.deepCopy().put("correlationId","divergente");enviar(ch,errado.toString());assertTrue(consumer.consumirUm());assertNotNull(ch.basicGet(ConsumidorBillingRabbit.FALHAS,true));
   try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox ADD CONSTRAINT falha_notificacao_orcamento CHECK (tipo <> 'SolicitarNotificacao')");}
   enviar(ch,evento.toString());assertThrows(java.sql.SQLException.class,consumer::consumirUm);
   try(var c=db.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT (SELECT count(*) FROM os_inbox_orcamento_gerado),(SELECT orcamento_esperado_id IS NULL FROM os_sagas LIMIT 1)")){assertTrue(r.next());assertEquals(0,r.getInt(1));assertTrue(r.getBoolean(2));}
   try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox DROP CONSTRAINT falha_notificacao_orcamento");}
   try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox ADD CONSTRAINT falha_status_teste CHECK (payload->>'tipo' IS DISTINCT FROM 'STATUS_OS')");}
   assertThrows(java.sql.SQLException.class,consumer::consumirUm);
   try(var c=db.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT (SELECT count(*) FROM os_inbox_orcamento_gerado),(SELECT count(*) FROM os_outbox WHERE tipo='SolicitarNotificacao')")){assertTrue(r.next());assertEquals(0,r.getInt(1));assertEquals(0,r.getInt(2));}
   try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox DROP CONSTRAINT falha_status_teste");}
   assertTrue(consumer.consumirUm());enviar(ch,evento.toString());assertTrue(consumer.consumirUm());
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT i.resultado,b.payload->>'clienteId',b.payload->>'tipo',b.causation_id,b.correlation_id FROM os_inbox_orcamento_gerado i JOIN os_outbox b ON b.id=i.notificacao_outbox_id WHERE i.mensagem_id=?")){q.setObject(1,msg);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("ENFILEIRADA",r.getString(1));assertEquals("123",r.getString(2));assertEquals("ORCAMENTO",r.getString(3));assertEquals(msg,r.getObject(4,UUID.class));assertEquals("corr-123",r.getString(5));assertFalse(r.next());}}
   try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_sagas SET etapa='RESERVA' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
   enviar(ch,evento.toString());assertTrue(consumer.consumirUm());
   var conflitante=evento.deepCopy();conflitante.withObject("payload").put("orcamentoId",101);enviar(ch,conflitante.toString());assertTrue(consumer.consumirUm());assertNotNull(ch.basicGet(ConsumidorBillingRabbit.FALHAS,true));
   enviar(ch,evento.deepCopy().put("messageId",UUID.randomUUID().toString()).toString());assertTrue(consumer.consumirUm());assertNotNull(ch.basicGet(ConsumidorBillingRabbit.FALHAS,true));
   ch.exchangeDeclare("dgcar.comandos.v1","topic",true);var fila=ch.queueDeclare().getQueue();ch.queueBind(fila,"dgcar.comandos.v1","notification.enviar.v1");var pub=new PublicadorOutboxRabbit(db,f,5000,true);
   var tipos=new java.util.HashSet<String>();for(int i=0;i<2;i++){assertTrue(pub.publicarUm());var recebido=ch.basicGet(fila,true);assertNotNull(recebido);var payload=json.readTree(recebido.getBody()).path("payload");tipos.add(payload.path("tipo").asText());if("STATUS_OS".equals(payload.path("tipo").asText()))assertTrue(payload.path("corpo").asText().contains("AGUARDANDO_APROVACAO"));}assertEquals(java.util.Set.of("ORCAMENTO","STATUS_OS"),tipos);assertFalse(pub.publicarUm());
  }
 }
 @Test void exigeClienteETrataCorrelacaoLonga()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var repo=new PostgresSagaRepository(db);
  for(boolean temCliente:new boolean[]{false,true}){
   UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),causa=UUID.randomUUID(),msg=UUID.randomUUID();String corr="c".repeat(129);repo.criar(os,saga,Duration.ofDays(7), 1);
   try(var c=db.getConnection()){
    try(var p=c.prepareStatement("UPDATE os_ordens SET cliente_id=42 WHERE id=?")){p.setObject(1,os);p.executeUpdate();}
    try(var p=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,versao) VALUES (?,?,'SolicitarOrcamento','{\"orcamentoVersao\":1}','dgcar.comandos.v1','billing.orcamento.solicitar.v2',?,2)")){p.setObject(1,causa);p.setObject(2,saga);p.setString(3,corr);p.executeUpdate();}
    try(var p=c.prepareStatement("UPDATE os_sagas SET etapa='APROVACAO',solicitacao_orcamento_id=? WHERE id=?")){p.setObject(1,causa);p.setObject(2,saga);p.executeUpdate();}
   }
   var evento=new AprovacaoOrcamentoService.Aprovacao(msg,saga,os,100,1,corr,List.of());assertTrue(repo.registrarOrcamentoGerado(evento,causa,"{}"));assertFalse(repo.registrarOrcamentoGerado(evento,causa,"{}"));
   try(var c=db.getConnection();var p=c.prepareStatement("SELECT i.resultado,b.correlation_id FROM os_inbox_orcamento_gerado i LEFT JOIN os_outbox b ON b.id=i.notificacao_outbox_id WHERE i.mensagem_id=?")){p.setObject(1,msg);try(var r=p.executeQuery()){assertTrue(r.next());assertEquals("ENFILEIRADA",r.getString(1));assertEquals(msg.toString(),r.getString(2));}}
   try(var c=db.getConnection();var p=c.prepareStatement("UPDATE os_ordens SET cliente_id=NULL WHERE id=?")){p.setObject(1,os);assertThrows(java.sql.SQLException.class,p::executeUpdate);}
  }
 }
 private static void enviar(com.rabbitmq.client.Channel ch,String corpo)throws Exception{ch.basicPublish(ConsumidorBillingRabbit.EXCHANGE,ConsumidorBillingRabbit.ROTA,null,corpo.getBytes(StandardCharsets.UTF_8));ch.waitForConfirmsOrDie(5000);}
}
