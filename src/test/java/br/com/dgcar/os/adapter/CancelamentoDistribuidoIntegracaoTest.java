package br.com.dgcar.os.adapter;

import br.com.dgcar.os.OsRuntime;
import br.com.dgcar.os.application.AberturaOsService;
import br.com.dgcar.os.application.AprovacaoOrcamentoService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.ConnectionFactory;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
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

@Testcontainers
@EnabledIfSystemProperty(named="dgcar.catalog.jar",matches=".+")
@EnabledIfSystemProperty(named="dgcar.execution.jar",matches=".+")
class CancelamentoDistribuidoIntegracaoTest {
 @Container static final PostgreSQLContainer<?> bancoOs=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final PostgreSQLContainer<?> bancoCatalog=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final GenericContainer<?> mongo=new GenericContainer<>("mongo:7.0").withExposedPorts(27017).waitingFor(Wait.forListeningPort());
 @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));

 @Test void cancelaAposInterrupcoesELiberacoesComRecuperacaoEDuplicata() throws Exception {
  var osDb=fonte(bancoOs); var catalogDb=fonte(bancoCatalog);
  var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");
  String uri="amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672);
  var catalogBuilder=processo("CATALOG",System.getProperty("dgcar.catalog.jar"),uri);
  catalogBuilder.environment().put("CATALOG_JDBC_URL",bancoCatalog.getJdbcUrl());catalogBuilder.environment().put("CATALOG_DB_USER",bancoCatalog.getUsername());catalogBuilder.environment().put("CATALOG_DB_PASSWORD",bancoCatalog.getPassword());catalogBuilder.environment().put("CATALOG_OUTBOX_IDLE_MS","100");catalogBuilder.environment().put("CATALOG_OUTBOX_RETRY_MS","100");
  var executionBuilder=processo("EXECUTION",System.getProperty("dgcar.execution.jar"),uri);
  executionBuilder.environment().put("EXECUTION_MONGO_URI","mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true");executionBuilder.environment().put("EXECUTION_MONGO_DATABASE","cancelamento_integracao");
  Process catalog=catalogBuilder.start(), execution=executionBuilder.start();
  try(var conn=factory.newConnection();var canal=conn.createChannel()) {
   canal.exchangeDeclare("dgcar.eventos.v1","topic",true);String espia=canal.queueDeclare().getQueue();canal.queueBind(espia,"dgcar.eventos.v1","catalog.estoque.v2");
   canal.exchangeDeclare("dgcar.comandos.v1","topic",true);String notificacoes=canal.queueDeclare().getQueue();canal.queueBind(notificacoes,"dgcar.comandos.v1","notification.enviar.v1");
   aguardar(90,()->tabela(catalogDb,"catalog_pecas"),"Catalog não iniciou");
   try(var c=catalogDb.getConnection();var q=c.createStatement()){q.execute("INSERT INTO catalog_pecas(id,quantidade_estoque) VALUES (1,2)");}
   var erros=new java.util.concurrent.ConcurrentLinkedQueue<Exception>();
   try(var runtime=OsRuntime.iniciar(osDb,factory,100,100,1000,5000,erros::add)) {
    var repo=new PostgresSagaRepository(osDb);var aprovacao=new AprovacaoOrcamentoService(repo);
    UUID os=UUID.randomUUID(),saga=UUID.randomUUID();repo.criar(os,saga,Duration.ofDays(7),1);
    repo.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
    repo.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});
    for(int n=1;n<=2;n++) {
     repo.registrarOrcamentoEsperado(saga,os,n,1);
     assertTrue(aprovacao.aprovar(new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),saga,os,n,1,"integracao",List.of(new AprovacaoOrcamentoService.Item(1,1)))));
     final int esperado=n;aguardar(90,()->"EXECUCAO".equals(etapa(osDb,saga))&&contar(osDb,"SELECT count(*) FROM os_reservas_confirmadas")>=esperado,"Reserva ou aceite real não chegou");
     repo.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});
    }
    repo.registrarOrcamentoEsperado(saga,os,3,1);
    assertTrue(aprovacao.aprovar(new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),saga,os,3,1,"integracao",List.of(new AprovacaoOrcamentoService.Item(1,1)))));
    aguardar(90,()->"PECAS".equals(etapa(osDb,saga)),"Indisponibilidade não chegou");
    assertEquals(2,contar(catalogDb,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));
    catalog.destroy();assertTrue(catalog.waitFor(15,TimeUnit.SECONDS),"Catalog não encerrou");
    var cred=new CredenciaisTeste();String token=cred.token("ATENDENTE",Instant.now());var cancelamentos=new CancelamentoOsRepository(osDb);
    var abertura=new AberturaOsService(osDb,Duration.ofDays(7),(cliente,veiculo,auth)->true);
    UUID operacao=UUID.randomUUID();
    try(var api=ApiLocalOs.iniciar(abertura,0,cred.autorizador(),null,null,cancelamentos)) {
     var req=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os+"/cancelamento")).header("Authorization",token).header("Idempotency-Key",operacao.toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString("{\"motivo\":\"Pecas indisponiveis\"}")).build();
     var http=HttpClient.newHttpClient();assertEquals(202,http.send(req,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(200,http.send(req,HttpResponse.BodyHandlers.discarding()).statusCode());
    }
    aguardar(90,()->"AGUARDANDO_LIBERACAO_CANCELAMENTO".equals(etapa(osDb,saga)),"Interrupções não foram confirmadas");
    assertEquals(2,contar(osDb,"SELECT count(*) FROM os_cancelamento_interrupcoes WHERE estado='CONFIRMADA'"));
    assertEquals(1,contar(osDb,"SELECT count(*) FROM os_outbox WHERE tipo='LiberarReserva'"));
    assertEquals(2,contar(catalogDb,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));
    assertTrue(cancelamentos.aguardando(os));
    var consulta=mongo.execInContainer("mongosh","--quiet","--eval","db.getSiblingDB('cancelamento_integracao').execucoes.countDocuments({status:'INTERROMPIDA'})");assertEquals(0,consulta.getExitCode());assertEquals("2",consulta.getStdout().trim());
    catalog=catalogBuilder.start();
    aguardar(90,()->"CANCELADA".equals(etapa(osDb,saga)),"Liberações não concluíram o cancelamento");
    assertEquals(0,contar(catalogDb,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));
    assertEquals(2,contar(osDb,"SELECT count(*) FROM os_cancelamento_reservas WHERE estado='LIBERADA'"));
    assertEquals(2,contar(osDb,"SELECT count(*) FROM os_outbox WHERE tipo='LiberarReserva'"));
    assertEquals(1,contar(osDb,"SELECT count(*) FROM os_outbox WHERE tipo='SolicitarNotificacao' AND payload->>'assunto'='Atualização da OS: CANCELADA'"));
    assertFalse(cancelamentos.aguardando(os));
    byte[] repetido=null;var json=new ObjectMapper();com.rabbitmq.client.GetResponse msg;
    while((msg=canal.basicGet(espia,true))!=null)if("ReservaLiberada".equals(json.readTree(msg.getBody()).path("type").asText())){repetido=msg.getBody();break;}
    assertNotNull(repetido,"Evento real de liberação não capturado");canal.confirmSelect();canal.basicPublish("dgcar.eventos.v1","catalog.estoque.v2",null,repetido);
    var marcador=json.readTree(repetido).deepCopy();((com.fasterxml.jackson.databind.node.ObjectNode)marcador).put("messageId",UUID.randomUUID().toString());
    canal.basicPublish("dgcar.eventos.v1","catalog.estoque.v2",null,json.writeValueAsBytes(marcador));canal.waitForConfirmsOrDie(5000);
    aguardar(30,()->contar(osDb,"SELECT count(*) FROM os_inbox_liberacao_cancelamento WHERE resultado='RECONCILIAR'")==1,"Eventos repetidos não foram consumidos");
    assertEquals(3,contar(osDb,"SELECT count(*) FROM os_inbox_liberacao_cancelamento"));
    assertEquals(2,contar(osDb,"SELECT count(*) FROM os_inbox_liberacao_cancelamento WHERE resultado='APLICADA'"));
    assertEquals(1,contar(osDb,"SELECT count(*) FROM os_outbox WHERE tipo='SolicitarNotificacao' AND payload->>'assunto'='Atualização da OS: CANCELADA'"));
    assertTrue(runtime.ativo());assertTrue(catalog.isAlive());assertTrue(execution.isAlive());
   }
  } finally {parar(catalog);parar(execution);}
 }
 private static ProcessBuilder processo(String tipo,String caminho,String uri){assertNotNull(caminho);Path jar=Path.of(caminho).toAbsolutePath();assertTrue(java.nio.file.Files.isRegularFile(jar));String java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();var p=new ProcessBuilder(java,"-jar",jar.toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);p.environment().put(tipo+"_RABBIT_URI",uri);p.environment().put(tipo+"_IDLE_MS","100");p.environment().put(tipo+"_RETRY_MS","100");return p;}
 private static void parar(Process p)throws Exception{if(p.isAlive()){p.destroy();if(!p.waitFor(10,TimeUnit.SECONDS)){p.destroyForcibly();p.waitFor();}}}
 private static PGSimpleDataSource fonte(PostgreSQLContainer<?> p){var d=new PGSimpleDataSource();d.setURL(p.getJdbcUrl());d.setUser(p.getUsername());d.setPassword(p.getPassword());return d;}
 private static boolean tabela(PGSimpleDataSource d,String nome)throws Exception{try(var c=d.getConnection();var q=c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){q.setString(1,nome);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
 private static int contar(PGSimpleDataSource d,String sql)throws Exception{try(var c=d.getConnection();var q=c.createStatement();var r=q.executeQuery(sql)){r.next();return r.getInt(1);}}
 private static String etapa(PGSimpleDataSource d,UUID saga)throws Exception{try(var c=d.getConnection();var q=c.prepareStatement("SELECT etapa FROM os_sagas WHERE id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){return r.next()?r.getString(1):"";}}}
 @FunctionalInterface interface Condicao{boolean verificar()throws Exception;}
 private static void aguardar(int segundos,Condicao condicao,String erro)throws Exception{long fim=System.nanoTime()+TimeUnit.SECONDS.toNanos(segundos);while(System.nanoTime()<fim){if(condicao.verificar())return;Thread.sleep(100);}fail(erro);}
}
