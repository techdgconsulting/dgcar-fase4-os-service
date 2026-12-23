package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@EnabledIfSystemProperty(named="dgcar.customer.integracao",matches="true")
class CustomerOsIntegracaoTest {
 @Container static final PostgreSQLContainer<?> customer=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final PostgreSQLContainer<?> os=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void aberturaConsultaCustomerERejeitaSemGravar()throws Exception{
  var dbCustomer=db(customer);var dbOs=db(os);MigracoesOs.aplicar(dbOs);
  var credenciais=new CredenciaisTeste();var chavePublica=credenciais.chavePublica();String token=credenciais.token("ATENDENTE",java.time.Instant.now());
  String jar=System.getProperty("dgcar.customer.jar");assertNotNull(jar);var arquivo=Path.of(jar).toAbsolutePath();assertTrue(java.nio.file.Files.isRegularFile(arquivo));
  int porta;try(var s=new ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"))){porta=s.getLocalPort();}
  String executavelJava=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();
  var pb=new ProcessBuilder(executavelJava,"-jar",arquivo.toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);
  pb.environment().put("CUSTOMER_JDBC_URL",customer.getJdbcUrl());pb.environment().put("CUSTOMER_DB_USER",customer.getUsername());pb.environment().put("CUSTOMER_DB_PASSWORD",customer.getPassword());pb.environment().put("CUSTOMER_HTTP_LOCAL","true");pb.environment().put("CUSTOMER_HTTP_PORT",Integer.toString(porta));pb.environment().put("CUSTOMER_HTTP_BIND","0.0.0.0");
  pb.environment().put("CUSTOMER_PUBLIC_KEY_FILE",chavePublica.toString());pb.environment().put("CUSTOMER_TOKEN_ISSUER",CredenciaisTeste.ISS);pb.environment().put("CUSTOMER_TOKEN_AUDIENCE",CredenciaisTeste.AUD);pb.environment().put("CUSTOMER_TOKEN_KEY_ID",CredenciaisTeste.KID);
  Process processo=pb.start();
  try{
   var http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
   esperar(http,porta,processo,token);
   try(var c=dbCustomer.getConnection();var s=c.createStatement()){
    s.execute("INSERT INTO customer_clientes(nome,email,status,versao) VALUES ('Ativo','ativo@exemplo.com','ATIVO',1),('Inativo','inativo@exemplo.com','INATIVO',1),('Outro','outro@exemplo.com','ATIVO',1)");
    s.execute("INSERT INTO customer_veiculos(cliente_id,placa) VALUES (1,'ABC1234'),(2,'DEF1234'),(3,'GHI1234')");
   }
   var abertura=new AberturaOsService(dbOs,Duration.ofDays(7),new ClienteCustomerLocal("http://localhost:"+porta));
   try(var api=ApiLocalOs.iniciar(abertura,0,credenciais.autorizador())){
    String mecanico=credenciais.token("MECANICO",java.time.Instant.now());String expirado=credenciais.token("ATENDENTE",java.time.Instant.now().minusSeconds(600));
    String chaveErrada=new CredenciaisTeste().token("ATENDENTE",java.time.Instant.now());
    assertEquals(401,postSemToken(http,api));
    assertEquals(401,post(http,api,UUID.randomUUID().toString(),1,1,"Bearer invalido").statusCode());
    assertEquals(401,post(http,api,UUID.randomUUID().toString(),1,1,expirado).statusCode());
    assertEquals(401,post(http,api,UUID.randomUUID().toString(),1,1,chaveErrada).statusCode());
    assertEquals(403,post(http,api,UUID.randomUUID().toString(),1,1,mecanico).statusCode());
    assertEquals(401,customerStatus(http,porta,null));assertEquals(403,customerStatus(http,porta,mecanico));
    assertEquals(200,customerStatus(http,porta,credenciais.token("GESTOR",java.time.Instant.now())));
    String chave=UUID.randomUUID().toString();var ok=post(http,api,chave,1,1,token);assertEquals(201,ok.statusCode());var json=new ObjectMapper().readTree(ok.body());
    assertEquals(422,post(http,api,UUID.randomUUID().toString(),2,2,token).statusCode());
    assertEquals(422,post(http,api,UUID.randomUUID().toString(),1,3,token).statusCode());
    assertEquals(422,post(http,api,UUID.randomUUID().toString(),999,1,token).statusCode());
    assertEquals(422,post(http,api,UUID.randomUUID().toString(),1,999,token).statusCode());
    processo.destroy();assertTrue(processo.waitFor(10,TimeUnit.SECONDS));
    assertEquals(503,post(http,api,UUID.randomUUID().toString(),1,1,token).statusCode());
    var replay=post(http,api,chave,1,1,token);assertEquals(200,replay.statusCode());assertEquals(json,new ObjectMapper().readTree(replay.body()));
    assertEquals(409,post(http,api,chave,1,3,token).statusCode());
    try(var c=dbOs.getConnection();var s=c.createStatement();var r=s.executeQuery("SELECT (SELECT count(*) FROM os_ordens),(SELECT count(*) FROM os_sagas),(SELECT count(*) FROM os_aberturas),(SELECT count(*) FROM os_outbox WHERE tipo='SolicitarNotificacao')")){r.next();for(int i=1;i<=3;i++)assertEquals(1,r.getInt(i));assertEquals(1,r.getInt(4));}
   }
  }finally{processo.destroy();if(!processo.waitFor(10,TimeUnit.SECONDS)){processo.destroyForcibly();processo.waitFor();}java.nio.file.Files.deleteIfExists(chavePublica);}
 }
 private static PGSimpleDataSource db(PostgreSQLContainer<?> p){var d=new PGSimpleDataSource();d.setURL(p.getJdbcUrl());d.setUser(p.getUsername());d.setPassword(p.getPassword());return d;}
 private static int postSemToken(HttpClient h,ApiLocalOs api)throws Exception{
  var req=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens")).header("Content-Type","application/json").header("Idempotency-Key",UUID.randomUUID().toString()).POST(HttpRequest.BodyPublishers.ofString("{\"clienteId\":1,\"veiculoId\":1}")).build();return h.send(req,HttpResponse.BodyHandlers.discarding()).statusCode();
 }
 private static int customerStatus(HttpClient h,int porta,String token)throws Exception{
  var b=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/interno/v1/clientes/1/veiculos/1/elegibilidade"));if(token!=null)b.header("Authorization",token);return h.send(b.GET().build(),HttpResponse.BodyHandlers.discarding()).statusCode();
 }
 private static HttpResponse<String> post(HttpClient h,ApiLocalOs api,String chave,long cliente,long veiculo,String token)throws Exception{
  var req=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens")).header("Authorization",token).header("Content-Type","application/json").header("Idempotency-Key",chave).POST(HttpRequest.BodyPublishers.ofString("{\"clienteId\":"+cliente+",\"veiculoId\":"+veiculo+"}")).build();return h.send(req,HttpResponse.BodyHandlers.ofString());
 }
 private static void esperar(HttpClient h,int porta,Process p,String token)throws Exception{
  long limite=System.nanoTime()+TimeUnit.SECONDS.toNanos(60);var req=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/interno/v1/clientes/1/veiculos/1/elegibilidade")).header("Authorization",token).timeout(Duration.ofSeconds(1)).GET().build();
  while(System.nanoTime()<limite){assertTrue(p.isAlive(),"Customer encerrou");try{if(h.send(req,HttpResponse.BodyHandlers.discarding()).statusCode()==200)return;}catch(java.io.IOException ignored){}Thread.sleep(200);}fail("Customer não iniciou");
 }
}
