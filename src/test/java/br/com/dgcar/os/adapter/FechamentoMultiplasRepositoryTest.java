package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class FechamentoMultiplasRepositoryTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final org.testcontainers.containers.GenericContainer<?> rabbit=new org.testcontainers.containers.GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(org.testcontainers.containers.wait.strategy.Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @Test void validaEConciliaCadaReservaAntesDeAguardarCobrancaConsolidada()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),op=UUID.randomUUID(),cmd=UUID.randomUUID(),r1=UUID.randomUUID(),r2=UUID.randomUUID();new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7), 1);
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='EM_EXECUCAO' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='EXECUCAO',complemento=true,solicitacao_execucao=? WHERE id=?")){q.setObject(1,op);q.setObject(2,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,versao) VALUES (?,?,'SolicitarExecucao',jsonb_build_object('operationId',?::text,'reservaId',?::text,'orcamentoId',2,'orcamentoVersao',2),'dgcar.comandos.v1','execution.execucao.solicitar.v2','c',2)")){q.setObject(1,cmd);q.setObject(2,saga);q.setString(3,op.toString());q.setString(4,r2.toString());q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aceite_execucao(mensagem_id,conteudo,resultado) VALUES (?,jsonb_build_object('causationId',?::text),'APLICADA')")){q.setObject(1,UUID.randomUUID());q.setString(2,cmd.toString());q.executeUpdate();}
   for(int i=1;i<=2;i++){
    UUID aprov=UUID.randomUUID(),evento=UUID.randomUUID(),reserva=i==1?r1:r2;
    try(var q=c.prepareStatement("INSERT INTO os_inbox_aprovacoes(mensagem_id,saga_id,os_id,conteudo) VALUES (?,?,?,'{}')")){q.setObject(1,aprov);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_orcamentos_aprovados(saga_id,os_id,orcamento_id,orcamento_versao,mensagem_id,itens) VALUES (?,?,?,?,?,'[{\"pecaId\":1,\"quantidade\":2}]')")){q.setObject(1,saga);q.setObject(2,os);q.setInt(3,i);q.setInt(4,i);q.setObject(5,aprov);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_inbox_catalog(mensagem_id,saga_id,os_id,tipo,conteudo,resultado) VALUES (?,?,?,'PecasReservadas','{}','APLICADA')")){q.setObject(1,evento);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_reservas_confirmadas(saga_id,os_id,orcamento_id,orcamento_versao,reserva_id,operacao_id,mensagem_id) VALUES (?,?,?,?,?,?,?)")){q.setObject(1,saga);q.setObject(2,os);q.setInt(3,i);q.setInt(4,i);q.setObject(5,reserva);q.setObject(6,UUID.randomUUID());q.setObject(7,evento);q.executeUpdate();}
   }
  }
  var json=new ObjectMapper();var repo=new FechamentoMultiplasRepository(db);var n=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","ExecucaoConcluida").put("version",2).put("occurredAt","2026-01-01T00:00:00Z").put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",cmd.toString()).put("correlationId","c");
  var p=n.putObject("payload").put("operationId",op.toString()).put("orcamentoId",2).put("orcamentoVersao",2).put("reservaId",r2.toString()).put("responsavelId",UUID.randomUUID().toString());var reservas=p.putArray("reservas");reservas.addObject().put("reservaId",r1.toString()).putArray("pecas").addObject().put("pecaId",1).put("quantidade",1);reservas.addObject().put("reservaId",r2.toString()).putArray("pecas");
  var factory=new com.rabbitmq.client.ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");var consumidor=new ConsumidorFechamentoRabbit(factory,new FechamentoRepository(db),5000);
  try(var conn=factory.newConnection();var canal=conn.createChannel()){
  ConsumidorFechamentoRabbit.declarar(canal);
  var invalida=n.deepCopy();invalida.put("messageId",UUID.randomUUID().toString());((ObjectNode)invalida.path("payload").path("reservas").get(0).path("pecas").get(0)).put("quantidade",3);enviar(canal,consumidor,"execution.conclusao.v2",invalida);assertFalse(repo.pertence(saga));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*) FROM os_outbox WHERE saga_id=? AND tipo='SolicitarNotificacao'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(0,r.getInt(1));}}
  try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox ADD CONSTRAINT falha_finalizacao CHECK (tipo <> 'SolicitarNotificacao')");}
  try{assertThrows(java.sql.SQLException.class,()->repo.conclusao(n));assertFalse(repo.pertence(saga));assertEquals("EXECUCAO",etapa(db,saga));}
  finally{try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox DROP CONSTRAINT falha_finalizacao");}}
  enviar(canal,consumidor,"execution.conclusao.v2",n);enviar(canal,consumidor,"execution.conclusao.v2",n);assertTrue(repo.pertence(saga));assertEquals("BAIXA_ESTOQUE",etapa(db,saga));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT payload->>'assunto',causation_id FROM os_outbox WHERE saga_id=? AND tipo='SolicitarNotificacao'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertTrue(r.getString(1).contains("FINALIZADA"));assertEquals(UUID.fromString(n.path("messageId").asText()),r.getObject(2,UUID.class));assertFalse(r.next());}}
  var baixa=comando(db,saga);enviar(canal,consumidor,"catalog.estoque.v2",evento(json,saga,os,baixa,UUID.randomUUID(),"PecasBaixadas"));assertEquals("BAIXA_ESTOQUE",etapa(db,saga));
  var eventoBaixa=evento(json,saga,os,baixa,baixa[0],"PecasBaixadas");enviar(canal,consumidor,"catalog.estoque.v2",eventoBaixa);enviar(canal,consumidor,"catalog.estoque.v2",eventoBaixa);assertEquals("LIBERACAO_ESTOQUE",etapa(db,saga));
  var liberacao1=comando(db,saga);enviar(canal,consumidor,"catalog.estoque.v2",evento(json,saga,os,liberacao1,liberacao1[0],"ReservaLiberada"));assertEquals("LIBERACAO_ESTOQUE",etapa(db,saga));
  var liberacao2=comando(db,saga);assertNotEquals(liberacao1[1],liberacao2[1]);enviar(canal,consumidor,"catalog.estoque.v2",evento(json,saga,os,liberacao2,liberacao2[0],"ReservaLiberada"));assertEquals("COBRANCA",etapa(db,saga));
  }
  try(var c=db.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT (SELECT count(*) FROM os_fechamento_reservas WHERE etapa='LIBERADA'),(SELECT count(*) FROM os_outbox WHERE tipo='SolicitarCobranca' AND versao=3 AND jsonb_array_length(payload->'orcamentos')=2),(SELECT status FROM os_ordens LIMIT 1)")){assertTrue(r.next());assertEquals(2,r.getInt(1));assertEquals(1,r.getInt(2));assertEquals("AGUARDANDO_COBRANCA",r.getString(3));}
 }
 private static String etapa(PGSimpleDataSource db,UUID saga)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT etapa FROM os_sagas WHERE id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());return r.getString(1);}}}
 private static UUID[] comando(PGSimpleDataSource db,UUID saga)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT b.id,(b.payload->>'operationId')::uuid,(b.payload->>'reservaId')::uuid FROM os_fechamentos_multiplos f JOIN os_outbox b ON b.id=f.comando_ativo WHERE f.saga_id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());return new UUID[]{r.getObject(1,UUID.class),r.getObject(2,UUID.class),r.getObject(3,UUID.class)};}}}
 private static ObjectNode evento(ObjectMapper j,UUID saga,UUID os,UUID[] comando,UUID causa,String tipo){var n=j.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",causa.toString()).put("correlationId","c").put("type",tipo).put("version",2).put("occurredAt","2026-01-01T00:00:00Z");var p=n.putObject("payload").put("operationId",comando[1].toString()).put("reservaId",comando[2].toString());if(tipo.equals("PecasBaixadas"))p.putArray("itens").addObject().put("pecaId",1).put("quantidade",1);else p.putArray("itens");return n;}
 private static void enviar(com.rabbitmq.client.Channel canal,ConsumidorFechamentoRabbit consumidor,String rota,ObjectNode evento)throws Exception{canal.basicPublish("dgcar.eventos.v1",rota,null,evento.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));assertTrue(consumidor.consumirUm());}
}
