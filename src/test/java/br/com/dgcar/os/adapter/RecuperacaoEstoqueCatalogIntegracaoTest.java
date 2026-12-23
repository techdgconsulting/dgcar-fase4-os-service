package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.ConnectionFactory;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers @EnabledIfSystemProperty(named="dgcar.catalog.jar",matches=".+") class RecuperacaoEstoqueCatalogIntegracaoTest {
 @Container static final PostgreSQLContainer<?> osDb=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final PostgreSQLContainer<?> catalogDb=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @Test void recuperaEventoDaBaixaDoCatalogRealSemRepetirEstoque()throws Exception{
  var os=fonte(osDb);var cat=fonte(catalogDb);MigracoesOs.aplicar(os);var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");var cred=new CredenciaisTeste();String token=cred.token("ATENDENTE",Instant.now());int porta;try(var s=new ServerSocket(0)){porta=s.getLocalPort();}
  String javaExe=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();var bp=new ProcessBuilder(javaExe,"-jar",Path.of(System.getProperty("dgcar.catalog.jar")).toAbsolutePath().toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);var env=bp.environment();env.put("CATALOG_JDBC_URL",catalogDb.getJdbcUrl());env.put("CATALOG_DB_USER",catalogDb.getUsername());env.put("CATALOG_DB_PASSWORD",catalogDb.getPassword());env.put("CATALOG_RABBIT_URI","amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672));env.put("CATALOG_OUTBOX_IDLE_MS","100");env.put("CATALOG_HTTP_LOCAL","true");env.put("CATALOG_HTTP_PORT",Integer.toString(porta));env.put("CATALOG_PUBLIC_KEY_FILE",cred.chavePublica().toString());env.put("CATALOG_TOKEN_ISSUER",CredenciaisTeste.ISS);env.put("CATALOG_TOKEN_AUDIENCE",CredenciaisTeste.AUD);env.put("CATALOG_TOKEN_KEY_ID",CredenciaisTeste.KID);
  Process processo=bp.start();try(var conn=factory.newConnection();var canal=conn.createChannel()){
   canal.exchangeDeclare("dgcar.eventos.v1","topic",true);String fila=canal.queueDeclare().getQueue();canal.queueBind(fila,"dgcar.eventos.v1","catalog.estoque.v2");canal.exchangeDeclare("dgcar.comandos.v1","topic",true);ConsumidorFechamentoRabbit.declarar(canal);
   aguardar(90,()->existe(cat,"SELECT to_regclass('catalog_pecas') IS NOT NULL"),"Catalog não iniciou");aguardar(90,()->{try(var socket=new java.net.Socket("127.0.0.1",porta)){return socket.isConnected();}catch(java.io.IOException ex){return false;}},"API do Catalog não iniciou");try(var c=cat.getConnection();var q=c.createStatement()){q.execute("INSERT INTO catalog_pecas(id,quantidade_estoque) VALUES (1,10)");}
   UUID osId=UUID.randomUUID(),saga=UUID.randomUUID(),cancel=UUID.randomUUID(),operador=cred.autorizador().operadorId(java.util.List.of(token)),tentativa=UUID.randomUUID(),comando=UUID.randomUUID(),movimento=UUID.randomUUID();var j=new ObjectMapper();var pedido=j.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","SolicitarReservaPecas").put("version",2).put("occurredAt",Instant.now().toString()).put("sagaId",saga.toString()).put("osId",osId.toString()).put("correlationId",cancel.toString());pedido.putObject("payload").put("operationId",tentativa.toString()).put("orcamentoId",1).put("orcamentoVersao",1).putArray("itens").addObject().put("pecaId",1).put("quantidade",3);publicar(canal,"catalog.reserva.solicitar.v2",pedido.toString());
   aguardar(90,()->existe(cat,"SELECT EXISTS(SELECT 1 FROM catalog_tentativas_reserva WHERE resultado='RESERVADA')"),"Reserva não concluída");UUID reserva;try(var c=cat.getConnection();var q=c.prepareStatement("SELECT reserva_id FROM catalog_tentativas_reserva WHERE operacao_id=?")){q.setObject(1,tentativa);try(var r=q.executeQuery()){assertTrue(r.next());reserva=r.getObject(1,UUID.class);}}
   var uso=j.createObjectNode().put("messageId",comando.toString()).put("type","RegistrarUsoPecas").put("version",2).put("occurredAt",Instant.now().toString()).put("sagaId",saga.toString()).put("osId",osId.toString()).put("correlationId",cancel.toString());uso.putObject("payload").put("operationId",movimento.toString()).put("reservaId",reserva.toString()).putArray("itens").addObject().put("pecaId",1).put("quantidade",2);
   new PostgresSagaRepository(os).criar(osId,saga,Duration.ofDays(7),1);try(var c=os.getConnection()){
    try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_PECAS' WHERE id=?")){q.setObject(1,osId);q.executeUpdate();}try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='CONCILIACAO_CANCELAMENTO' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_cancelamentos(operacao_id,os_id,saga_id,responsavel_id,motivo,estado,cancelado_em) VALUES (?,?,?,?,'teste','CONCILIANDO_ESTOQUE',NULL)")){q.setObject(1,cancel);q.setObject(2,osId);q.setObject(3,saga);q.setObject(4,operador);q.executeUpdate();}try(var q=c.prepareStatement("INSERT INTO os_revisao_conciliacoes(operacao_id,cancelamento_id,responsavel_id,motivo) VALUES (?,?,?,'teste')")){q.setObject(1,UUID.randomUUID());q.setObject(2,cancel);q.setObject(3,operador);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,versao,publicado_em) VALUES (?,?,'RegistrarUsoPecas',CAST(? AS jsonb),'dgcar.comandos.v1','catalog.reserva.usar.v2',?,2,now())")){q.setObject(1,comando);q.setObject(2,saga);q.setString(3,uso.path("payload").toString());q.setString(4,cancel.toString());q.executeUpdate();}try(var q=c.prepareStatement("INSERT INTO os_revisao_comandos(comando_id,cancelamento_id) VALUES (?,?)")){q.setObject(1,comando);q.setObject(2,cancel);q.executeUpdate();}try(var q=c.prepareStatement("INSERT INTO os_revisao_reservas(cancelamento_id,reserva_id,itens,estado,comando_ativo) VALUES (?,?,'[{\"pecaId\":1,\"quantidade\":2}]','BAIXANDO',?)")){q.setObject(1,cancel);q.setObject(2,reserva);q.setObject(3,comando);q.executeUpdate();}
   }
   // Simula uma divergência somente na base descartável do teste; a correção restaura a reserva original.
   try(var c=cat.getConnection()){c.setAutoCommit(false);try(var q=c.prepareStatement("UPDATE catalog_tentativa_itens SET quantidade=1 WHERE operacao_id=? AND peca_id=1")){q.setObject(1,tentativa);assertEquals(1,q.executeUpdate());}try(var q=c.createStatement()){assertEquals(1,q.executeUpdate("UPDATE catalog_pecas SET quantidade_reservada=1 WHERE id=1"));}c.commit();}
   publicar(canal,"catalog.reserva.usar.v2",uso.toString());
   aguardar(90,()->existe(cat,"SELECT EXISTS(SELECT 1 FROM catalog_rejeicoes_movimento)"),"Rejeição não registrada");
   assertTrue(existe(os,"SELECT EXISTS(SELECT 1 FROM os_cancelamentos WHERE estado='CONCILIANDO_ESTOQUE')"));
   assertFalse(existe(cat,"SELECT EXISTS(SELECT 1 FROM catalog_movimentos_reserva WHERE concluida=true)"));
   var abertura=new br.com.dgcar.os.application.AberturaOsService(os,Duration.ofDays(7),(cliente,veiculo,auth)->true);
   try(var api=ApiLocalOs.iniciar(abertura,0,cred.autorizador(),null,null,new CancelamentoOsRepository(os),8084,porta)){
    var http=HttpClient.newHttpClient();String base="http://127.0.0.1:"+api.porta()+"/v1/ordens/"+osId+"/cancelamento/";String corpo="{\"reservaId\":\""+reserva+"\",\"motivo\":\"Conferido\"}";
    var retry=requisicao(base+"retentativa-estoque",token,UUID.randomUUID(),corpo);assertEquals(409,http.send(retry,HttpResponse.BodyHandlers.discarding()).statusCode());
    String bloqueio="{\"reservaId\":\""+reserva+"\",\"motivo\":\"Análise pendente\",\"decisao\":\"MANTER_BLOQUEADA\"}";
    assertEquals(201,http.send(requisicao(base+"revisao-rejeicao-estoque",token,UUID.randomUUID(),bloqueio),HttpResponse.BodyHandlers.discarding()).statusCode());
    assertEquals(409,http.send(retry,HttpResponse.BodyHandlers.discarding()).statusCode());
    try(var c=cat.getConnection()){c.setAutoCommit(false);try(var q=c.prepareStatement("UPDATE catalog_tentativa_itens SET quantidade=3 WHERE operacao_id=? AND peca_id=1")){q.setObject(1,tentativa);assertEquals(1,q.executeUpdate());}try(var q=c.createStatement()){assertEquals(1,q.executeUpdate("UPDATE catalog_pecas SET quantidade_reservada=3 WHERE id=1"));}c.commit();}
    String autorizacao="{\"reservaId\":\""+reserva+"\",\"motivo\":\"Reserva restaurada e conferida\",\"decisao\":\"AUTORIZAR_RETENTATIVA\"}";
    assertEquals(201,http.send(requisicao(base+"revisao-rejeicao-estoque",token,UUID.randomUUID(),autorizacao),HttpResponse.BodyHandlers.discarding()).statusCode());
    assertEquals(202,http.send(retry,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(200,http.send(retry,HttpResponse.BodyHandlers.discarding()).statusCode());
    assertTrue(new PublicadorOutboxRabbit(os,factory,5000).publicarUm());aguardar(90,()->existe(cat,"SELECT EXISTS(SELECT 1 FROM catalog_movimentos_reserva WHERE concluida=true)"),"Baixa não concluída");
    assertEquals(409,http.send(requisicao(base+"retentativa-estoque",token,UUID.randomUUID(),corpo),HttpResponse.BodyHandlers.discarding()).statusCode());
    assertEquals(202,http.send(requisicao(base+"recuperacao-estoque",token,UUID.randomUUID(),corpo),HttpResponse.BodyHandlers.discarding()).statusCode());
    var auditoria=j.readTree(new CancelamentoOsRepository(os).consultar(osId));assertEquals(2,auditoria.path("revisoesRejeicaoEstoque").size());assertEquals("VALIDACAO_NEGOCIO",auditoria.path("revisoesRejeicaoEstoque").get(0).path("evidencias").get(0).path("codigo").asText());
    assertTrue(new PublicadorOutboxRabbit(os,factory,5000).publicarUm());var consumidor=new ConsumidorFechamentoRabbit(factory,new FechamentoRepository(os),5000);
    aguardar(90,()->{while(consumidor.consumirUm()){}return existe(os,"SELECT EXISTS(SELECT 1 FROM os_cancelamentos WHERE estado='AGUARDANDO_DECISAO_FINANCEIRA')");},"Liberação não confirmada na Saga");
   }
   try(var c=cat.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT quantidade_estoque,quantidade_reservada,(SELECT count(*) FROM catalog_movimentos_reserva WHERE tipo='CONSUMO') FROM catalog_pecas WHERE id=1")){assertTrue(r.next());assertEquals(8,r.getInt(1));assertEquals(0,r.getInt(2));assertEquals(1,r.getInt(3));}
   assertTrue(existe(os,"SELECT EXISTS(SELECT 1 FROM os_revisao_reservas WHERE estado='LIBERADA')"));assertTrue(processo.isAlive());
  }finally{processo.destroy();if(!processo.waitFor(5,TimeUnit.SECONDS)){processo.destroyForcibly();processo.waitFor();}}
 }
 private static PGSimpleDataSource fonte(PostgreSQLContainer<?> p){var d=new PGSimpleDataSource();d.setURL(p.getJdbcUrl());d.setUser(p.getUsername());d.setPassword(p.getPassword());return d;}
 private static HttpRequest requisicao(String url,String token,UUID operacao,String corpo){return HttpRequest.newBuilder(URI.create(url)).header("Authorization",token).header("Content-Type","application/json").header("Idempotency-Key",operacao.toString()).POST(HttpRequest.BodyPublishers.ofString(corpo)).build();}
 private static boolean existe(PGSimpleDataSource db,String sql)throws Exception{try(var c=db.getConnection();var q=c.createStatement();var r=q.executeQuery(sql)){r.next();return r.getBoolean(1);}}
 private static void publicar(com.rabbitmq.client.Channel canal,String rota,String corpo)throws Exception{canal.confirmSelect();canal.basicPublish("dgcar.comandos.v1",rota,null,corpo.getBytes(StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(5000);}
 private static void aguardar(int segundos,Checked teste,String erro)throws Exception{long fim=System.nanoTime()+TimeUnit.SECONDS.toNanos(segundos);while(System.nanoTime()<fim){if(teste.get())return;Thread.sleep(200);}fail(erro);}
 @FunctionalInterface interface Checked{boolean get()throws Exception;}
}
