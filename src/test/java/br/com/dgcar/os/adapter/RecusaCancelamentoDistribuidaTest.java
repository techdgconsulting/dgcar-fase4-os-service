package br.com.dgcar.os.adapter;

import br.com.dgcar.os.OsRuntime;
import br.com.dgcar.os.application.AberturaOsService;
import br.com.dgcar.os.application.AprovacaoOrcamentoService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.ConnectionFactory;
import java.net.ServerSocket;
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

/** A OS e as aprovações são preparadas no teste; Catalog e Execution são processos reais. */
@Testcontainers
@EnabledIfSystemProperty(named="dgcar.catalog.jar",matches=".+")
@EnabledIfSystemProperty(named="dgcar.execution.jar",matches=".+")
class RecusaCancelamentoDistribuidaTest {
 @Container static final PostgreSQLContainer<?> bancoOs=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final PostgreSQLContainer<?> bancoCatalog=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final GenericContainer<?> mongo=new GenericContainer<>("mongo:7.0").withExposedPorts(27017).waitingFor(Wait.forListeningPort());
 @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));

 @Test void execucaoConcluidaRecusaCancelamentoEPreservaReserva(@org.junit.jupiter.api.io.TempDir Path temp)throws Exception{
  var osDb=fonte(bancoOs);var catalogDb=fonte(bancoCatalog);var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");
  String rabbitUri="amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672);var cred=new CredenciaisTeste();Path chave=temp.resolve("publica.pem");java.nio.file.Files.writeString(chave,"-----BEGIN PUBLIC KEY-----\n"+java.util.Base64.getMimeEncoder(64,new byte[]{'\n'}).encodeToString(cred.par.getPublic().getEncoded())+"\n-----END PUBLIC KEY-----\n");
  int porta;try(var socket=new ServerSocket(0)){porta=socket.getLocalPort();}
  var catalogBuilder=processo("CATALOG",System.getProperty("dgcar.catalog.jar"),rabbitUri);catalogBuilder.environment().put("CATALOG_JDBC_URL",bancoCatalog.getJdbcUrl());catalogBuilder.environment().put("CATALOG_DB_USER",bancoCatalog.getUsername());catalogBuilder.environment().put("CATALOG_DB_PASSWORD",bancoCatalog.getPassword());catalogBuilder.environment().put("CATALOG_OUTBOX_IDLE_MS","100");catalogBuilder.environment().put("CATALOG_OUTBOX_RETRY_MS","100");
  var execBuilder=processo("EXECUTION",System.getProperty("dgcar.execution.jar"),rabbitUri);execBuilder.environment().put("EXECUTION_MONGO_URI","mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true");execBuilder.environment().put("EXECUTION_MONGO_DATABASE","recusa_integracao");execBuilder.environment().put("EXECUTION_HTTP_LOCAL","true");execBuilder.environment().put("EXECUTION_HTTP_PORT",Integer.toString(porta));execBuilder.environment().put("EXECUTION_PUBLIC_KEY_FILE",chave.toString());execBuilder.environment().put("EXECUTION_TOKEN_ISSUER",CredenciaisTeste.ISS);execBuilder.environment().put("EXECUTION_TOKEN_AUDIENCE",CredenciaisTeste.AUD);execBuilder.environment().put("EXECUTION_TOKEN_KEY_ID",CredenciaisTeste.KID);
  String segredoExecution="credencial_execution_os_teste_123456789";execBuilder.environment().put("EXECUTION_OS_SERVICE_TOKEN",segredoExecution);
  Process catalog=catalogBuilder.start(),execution=execBuilder.start();
  try(var conn=factory.newConnection();var canal=conn.createChannel()){
   canal.exchangeDeclare("dgcar.eventos.v1","topic",true);String espia=canal.queueDeclare().getQueue();canal.queueBind(espia,"dgcar.eventos.v1","execution.interrupcao.v1");String estoqueEspia=canal.queueDeclare().getQueue();canal.queueBind(estoqueEspia,"dgcar.eventos.v1","catalog.estoque.v2");
   canal.exchangeDeclare("dgcar.comandos.v1","topic",true);String notificacoes=canal.queueDeclare().getQueue();canal.queueBind(notificacoes,"dgcar.comandos.v1","notification.enviar.v1");
   aguardar(90,()->tabela(catalogDb,"catalog_pecas"),"Catalog não iniciou");try(var c=catalogDb.getConnection();var q=c.createStatement()){q.execute("INSERT INTO catalog_pecas(id,quantidade_estoque) VALUES (1,2)");}
   try(var runtime=OsRuntime.iniciar(osDb,factory,100,100,1000,5000,e->{})){
    var repo=new PostgresSagaRepository(osDb);var aprovacao=new AprovacaoOrcamentoService(repo);UUID os=UUID.randomUUID(),saga=UUID.randomUUID();repo.criar(os,saga,Duration.ofDays(7),1);
    repo.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});repo.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});
    repo.registrarOrcamentoEsperado(saga,os,1,1);assertTrue(aprovacao.aprovar(new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),saga,os,1,1,"integracao",List.of(new AprovacaoOrcamentoService.Item(1,2)))));
    aguardar(90,()->"EXECUCAO".equals(etapa(osDb,saga)),"Execução não foi aceita");
    UUID execucao;try(var c=osDb.getConnection();var q=c.prepareStatement("SELECT (payload->>'operationId')::uuid FROM os_outbox WHERE saga_id=? AND tipo='SolicitarExecucao'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());execucao=r.getObject(1,UUID.class);}}
    var httpConsulta=HttpClient.newHttpClient();String gestorConsulta=cred.token("GESTOR",Instant.now());String urlExecution="http://127.0.0.1:"+porta;
    var atribuir=HttpRequest.newBuilder(URI.create(urlExecution+"/v1/execucoes/"+execucao+"/responsavel")).header("Authorization",gestorConsulta).header("Idempotency-Key",UUID.randomUUID().toString()).header("Content-Type","application/json").PUT(HttpRequest.BodyPublishers.ofString("{\"nome\":\"Mecanico Teste\"}")).build();assertEquals(201,httpConsulta.send(atribuir,HttpResponse.BodyHandlers.discarding()).statusCode());
    var consultaReal=new ConsultaResponsavelExecution(urlExecution,segredoExecution);assertEquals("Mecanico Teste",consultaReal.consultar(os));assertThrows(java.io.IOException.class,()->new ConsultaResponsavelExecution(urlExecution,"credencial_incorreta_teste_123456789").consultar(os));
    var consultaOs=new AberturaOsService(osDb,Duration.ofDays(7),(cliente,veiculo,auth)->true);
    try(var apiConsulta=ApiLocalOs.iniciar(consultaOs,0,cred.autorizador(),null,null,null,"http://127.0.0.1:8084","http://127.0.0.1:8086","127.0.0.1",consultaReal)){
     String baseOs="http://127.0.0.1:"+apiConsulta.porta()+"/v1/ordens";var mapper=new ObjectMapper();
     for(String caminho:new String[]{"/"+os,"","/fila"}){var req=HttpRequest.newBuilder(URI.create(baseOs+caminho)).header("Authorization",gestorConsulta).GET().build();var resp=httpConsulta.send(req,HttpResponse.BodyHandlers.ofString());assertEquals(200,resp.statusCode());var corpo=mapper.readTree(resp.body());var item=caminho.equals("/"+os)?corpo:corpo.path("ordens").get(0);assertEquals("Mecanico Teste",item.path("mecanicoNome").asText());assertTrue(item.path("responsavelDisponivel").asBoolean());}
    }
    repo.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});repo.registrarOrcamentoEsperado(saga,os,2,1);assertTrue(aprovacao.aprovar(new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),saga,os,2,1,"integracao",List.of(new AprovacaoOrcamentoService.Item(1,1)))));aguardar(90,()->"PECAS".equals(etapa(osDb,saga)),"Falta de estoque não foi registrada");
    var http=HttpClient.newHttpClient();String mecanico=cred.token("MECANICO",Instant.now());var concluir=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/execucoes/"+execucao+"/conclusao")).header("Authorization",mecanico).header("Idempotency-Key",UUID.randomUUID().toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString("{\"observacao\":\"Reparo concluido\",\"pecasUtilizadas\":[{\"pecaId\":1,\"quantidade\":1}]}")).build();assertEquals(201,http.send(concluir,HttpResponse.BodyHandlers.discarding()).statusCode());
    var cancelamentos=new CancelamentoOsRepository(osDb);var abertura=new AberturaOsService(osDb,Duration.ofDays(7),(cliente,veiculo,auth)->true);String atendente=cred.token("ATENDENTE",Instant.now());
    try(var api=ApiLocalOs.iniciar(abertura,0,cred.autorizador(),null,null,cancelamentos)){
     URI uri=URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os+"/cancelamento");var solicitar=HttpRequest.newBuilder(uri).header("Authorization",atendente).header("Idempotency-Key",UUID.randomUUID().toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString("{\"motivo\":\"Pecas indisponiveis\"}")).build();assertEquals(202,http.send(solicitar,HttpResponse.BodyHandlers.discarding()).statusCode());
     aguardar(90,()->"REVISAO_OPERACIONAL".equals(estado(osDb,os)),"Recusa real não chegou ao OS");
     var resposta=http.send(HttpRequest.newBuilder(uri).header("Authorization",atendente).GET().build(),HttpResponse.BodyHandlers.ofString());assertEquals(200,resposta.statusCode());var json=new ObjectMapper();var consulta=json.readTree(resposta.body());assertEquals("REVISAO_OPERACIONAL",consulta.path("estado").asText());assertEquals(execucao.toString(),consulta.path("interrupcoes").get(0).path("execucaoId").asText());assertEquals("RECUSADA",consulta.path("interrupcoes").get(0).path("estado").asText());
     assertEquals(2,contar(catalogDb,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));assertEquals(0,contar(osDb,"SELECT count(*) FROM os_outbox WHERE tipo='LiberarReserva'"));assertEquals(1,contar(osDb,"SELECT count(*) FROM os_ordens WHERE status='AGUARDANDO_PECAS'"));assertEquals(0,contar(osDb,"SELECT count(*) FROM os_outbox WHERE tipo='SolicitarNotificacao' AND payload->>'assunto'='Atualização da OS: CANCELADA'"));
     var evento=canal.basicGet(espia,true);assertNotNull(evento,"Evento real de recusa não capturado");var corpo=json.readTree(evento.getBody());assertEquals("InterrupcaoRecusada",corpo.path("type").asText());assertEquals("EXECUCAO_CONCLUIDA",corpo.path("payload").path("motivo").asText());canal.confirmSelect();canal.basicPublish("dgcar.eventos.v1","execution.interrupcao.v1",null,evento.getBody());
     var marcador=corpo.deepCopy();((com.fasterxml.jackson.databind.node.ObjectNode)marcador).put("messageId",UUID.randomUUID().toString());canal.basicPublish("dgcar.eventos.v1","execution.interrupcao.v1",null,json.writeValueAsBytes(marcador));canal.waitForConfirmsOrDie(5000);
     aguardar(30,()->contar(osDb,"SELECT count(*) FROM os_inbox_interrupcao_cancelamento WHERE resultado='RECONCILIAR'")==1,"Reentregas não processadas");assertEquals(1,contar(osDb,"SELECT count(*) FROM os_inbox_interrupcao_cancelamento WHERE resultado='APLICADA'"));assertEquals(2,contar(osDb,"SELECT count(*) FROM os_inbox_interrupcao_cancelamento"));assertEquals("REVISAO_OPERACIONAL",estado(osDb,os));assertEquals(0,contar(osDb,"SELECT count(*) FROM os_outbox WHERE tipo='LiberarReserva'"));assertEquals(2,contar(catalogDb,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));
     UUID reserva;try(var c=osDb.getConnection();var q=c.prepareStatement("SELECT reserva_id FROM os_reservas_confirmadas WHERE saga_id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());reserva=r.getObject(1,UUID.class);}}
     URI evidencia=URI.create(uri+"/evidencia-consumo");UUID chaveEvidencia=UUID.randomUUID();String corpoEvidencia="{\"motivo\":\"Conferencia de consumo\",\"reservas\":[{\"reservaId\":\""+reserva+"\",\"pecas\":[{\"pecaId\":1,\"quantidade\":1}]}]}";
     var invalida=HttpRequest.newBuilder(evidencia).header("Authorization",atendente).header("Idempotency-Key",UUID.randomUUID().toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString("{\"motivo\":\"Conferencia\",\"reservas\":[]}")).build();assertEquals(400,http.send(invalida,HttpResponse.BodyHandlers.discarding()).statusCode());
     var registrar=HttpRequest.newBuilder(evidencia).header("Authorization",atendente).header("Idempotency-Key",chaveEvidencia.toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(corpoEvidencia)).build();assertEquals(201,http.send(registrar,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(200,http.send(registrar,HttpResponse.BodyHandlers.discarding()).statusCode());
     var registrada=json.readTree(http.send(HttpRequest.newBuilder(uri).header("Authorization",atendente).GET().build(),HttpResponse.BodyHandlers.ofString()).body());assertEquals(reserva.toString(),registrada.path("evidenciaConsumo").path("reservas").get(0).path("reservaId").asText());assertEquals("REVISAO_OPERACIONAL",registrada.path("estado").asText());assertEquals(2,contar(catalogDb,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));assertEquals(0,contar(osDb,"SELECT count(*) FROM os_outbox WHERE tipo IN ('LiberarReserva','RegistrarUsoPecas')"));
     catalog.destroy();assertTrue(catalog.waitFor(15,TimeUnit.SECONDS));URI conciliar=URI.create(uri+"/conciliacao-estoque");var solicitarConciliacao=HttpRequest.newBuilder(conciliar).header("Authorization",atendente).header("Idempotency-Key",UUID.randomUUID().toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString("{\"motivo\":\"Consumo conferido\"}")).build();assertEquals(202,http.send(solicitarConciliacao,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(200,http.send(solicitarConciliacao,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals("CONCILIANDO_ESTOQUE",estado(osDb,os));assertEquals(2,contar(catalogDb,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));assertEquals(0,contar(osDb,"SELECT count(*) FROM os_outbox WHERE tipo='LiberarReserva'"));catalog=catalogBuilder.start();
     aguardar(90,()->"AGUARDANDO_DECISAO_FINANCEIRA".equals(estado(osDb,os)),"Conciliação não chegou à decisão financeira");assertEquals(1,contar(catalogDb,"SELECT quantidade_estoque FROM catalog_pecas WHERE id=1"));assertEquals(0,contar(catalogDb,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));assertEquals(1,contar(osDb,"SELECT count(*) FROM os_outbox WHERE tipo='RegistrarUsoPecas'"));assertEquals(1,contar(osDb,"SELECT count(*) FROM os_outbox WHERE tipo='LiberarReserva'"));assertEquals(0,contar(osDb,"SELECT count(*) FROM os_outbox WHERE tipo IN ('SolicitarCobranca','SolicitarPagamento')"));
     byte[] baixa=null;com.rabbitmq.client.GetResponse ev;while((ev=canal.basicGet(estoqueEspia,true))!=null)if("PecasBaixadas".equals(json.readTree(ev.getBody()).path("type").asText())){baixa=ev.getBody();break;}assertNotNull(baixa);canal.basicPublish("dgcar.eventos.v1","catalog.estoque.v2",null,baixa);var marcaBaixa=json.readTree(baixa).deepCopy();((com.fasterxml.jackson.databind.node.ObjectNode)marcaBaixa).put("messageId",UUID.randomUUID().toString());canal.basicPublish("dgcar.eventos.v1","catalog.estoque.v2",null,json.writeValueAsBytes(marcaBaixa));canal.waitForConfirmsOrDie(5000);aguardar(30,()->contar(osDb,"SELECT count(*) FROM os_inbox_revisao_cancelamento WHERE resultado='RECONCILIAR'")==1,"Reentrega da baixa não processada");assertEquals(2,contar(osDb,"SELECT count(*) FROM os_inbox_revisao_cancelamento WHERE resultado='APLICADA'"));assertEquals(1,contar(catalogDb,"SELECT quantidade_estoque FROM catalog_pecas WHERE id=1"));
    }
    assertTrue(runtime.ativo());assertTrue(catalog.isAlive());assertTrue(execution.isAlive());
    execution.destroy();assertTrue(execution.waitFor(15,TimeUnit.SECONDS));
    try(var apiConsulta=ApiLocalOs.iniciar(consultaOs,0,cred.autorizador(),null,null,null,"http://127.0.0.1:8084","http://127.0.0.1:8086","127.0.0.1",consultaReal)){
     var req=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+apiConsulta.porta()+"/v1/ordens/"+os)).header("Authorization",gestorConsulta).GET().build();var resp=httpConsulta.send(req,HttpResponse.BodyHandlers.ofString());assertEquals(200,resp.statusCode());var item=new ObjectMapper().readTree(resp.body());assertTrue(item.path("mecanicoNome").isNull());assertFalse(item.path("responsavelDisponivel").asBoolean());
    }
   }
  }finally{parar(catalog);parar(execution);}
 }
 private static ProcessBuilder processo(String nome,String caminho,String uri){assertNotNull(caminho);Path jar=Path.of(caminho).toAbsolutePath();assertTrue(java.nio.file.Files.isRegularFile(jar));String java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();var p=new ProcessBuilder(java,"-jar",jar.toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);p.environment().put(nome+"_RABBIT_URI",uri);p.environment().put(nome+"_IDLE_MS","100");p.environment().put(nome+"_RETRY_MS","100");return p;}
 private static void parar(Process p)throws Exception{if(p.isAlive()){p.destroy();if(!p.waitFor(10,TimeUnit.SECONDS)){p.destroyForcibly();p.waitFor();}}}
 private static PGSimpleDataSource fonte(PostgreSQLContainer<?> p){var d=new PGSimpleDataSource();d.setURL(p.getJdbcUrl());d.setUser(p.getUsername());d.setPassword(p.getPassword());return d;}
 private static boolean tabela(PGSimpleDataSource d,String nome)throws Exception{try(var c=d.getConnection();var q=c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){q.setString(1,nome);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
 private static int contar(PGSimpleDataSource d,String sql)throws Exception{try(var c=d.getConnection();var q=c.createStatement();var r=q.executeQuery(sql)){r.next();return r.getInt(1);}}
 private static String etapa(PGSimpleDataSource d,UUID saga)throws Exception{try(var c=d.getConnection();var q=c.prepareStatement("SELECT etapa FROM os_sagas WHERE id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){return r.next()?r.getString(1):"";}}}
 private static String estado(PGSimpleDataSource d,UUID os)throws Exception{try(var c=d.getConnection();var q=c.prepareStatement("SELECT estado FROM os_cancelamentos WHERE os_id=?")){q.setObject(1,os);try(var r=q.executeQuery()){return r.next()?r.getString(1):"";}}}
 @FunctionalInterface interface Condicao{boolean verificar()throws Exception;}
 private static void aguardar(int segundos,Condicao condicao,String erro)throws Exception{long fim=System.nanoTime()+TimeUnit.SECONDS.toNanos(segundos);while(System.nanoTime()<fim){if(condicao.verificar())return;Thread.sleep(100);}fail(erro);}
}
