package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers @EnabledIfSystemProperty(named="dgcar.consulta.customer.integracao",matches="true") class ConsultaCustomerIntegracaoTest {
 @Container static final PostgreSQLContainer<?> customerDb=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final PostgreSQLContainer<?> osDb=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void consultaCustomerRealAposAutorizarOsETrataIndisponibilidade()throws Exception{
  var cred=new CredenciaisTeste();Path chave=cred.chavePublica();int porta;try(var socket=new ServerSocket(0)){porta=socket.getLocalPort();}String segredo="consulta_os_credencial_teste_123456789",jar=System.getProperty("dgcar.customer.jar");assertNotNull(jar);
  var java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java");var pb=new ProcessBuilder(java.toString(),"-jar",Path.of(jar).toAbsolutePath().toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);var env=pb.environment();env.keySet().removeIf(k->k.toUpperCase(Locale.ROOT).startsWith("CUSTOMER_"));env.put("CUSTOMER_JDBC_URL",customerDb.getJdbcUrl());env.put("CUSTOMER_DB_USER",customerDb.getUsername());env.put("CUSTOMER_DB_PASSWORD",customerDb.getPassword());env.put("CUSTOMER_HTTP_LOCAL","true");env.put("CUSTOMER_HTTP_PORT",Integer.toString(porta));env.put("CUSTOMER_PUBLIC_KEY_FILE",chave.toString());env.put("CUSTOMER_TOKEN_ISSUER",CredenciaisTeste.ISS);env.put("CUSTOMER_TOKEN_AUDIENCE",CredenciaisTeste.AUD);env.put("CUSTOMER_TOKEN_KEY_ID",CredenciaisTeste.KID);env.put("CUSTOMER_OS_CONSULTA_TOKEN",segredo);
  Process customer=pb.start();try{var http=HttpClient.newHttpClient();String base="http://127.0.0.1:"+porta,gestor=cred.token("GESTOR",Instant.now());var listar=HttpRequest.newBuilder(URI.create(base+"/v1/clientes")).header("Authorization",gestor).GET().build();long fim=System.nanoTime()+TimeUnit.SECONDS.toNanos(45);boolean pronto=false;while(System.nanoTime()<fim){assertTrue(customer.isAlive());try{if(http.send(listar,HttpResponse.BodyHandlers.discarding()).statusCode()==200){pronto=true;break;}}catch(java.io.IOException ex){}Thread.sleep(200);}assertTrue(pronto);
   var mapper=new ObjectMapper();var cli=post(http,base+"/v1/clientes",gestor,"{\"documento\":\"12345678909\",\"nome\":\"Cliente Teste\",\"email\":\"cliente@example.invalid\"}");assertEquals(201,cli.statusCode(),cli.body());long id=mapper.readTree(cli.body()).path("id").asLong();var veic=post(http,base+"/v1/veiculos",gestor,"{\"clienteId\":"+id+",\"placa\":\"ABC1234\",\"marca\":\"Marca\",\"modelo\":\"Modelo\",\"ano\":2020}");assertEquals(201,veic.statusCode(),veic.body());long veiculo=mapper.readTree(veic.body()).path("id").asLong();
   var db=new PGSimpleDataSource();db.setURL(osDb.getJdbcUrl());db.setUser(osDb.getUsername());db.setPassword(osDb.getPassword());MigracoesOs.aplicar(db);var servico=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var os=servico.abrir(UUID.randomUUID(),id,veiculo);try(var api=ApiLocalOs.iniciar(servico,0,cred.autorizador(),null,null,null,"http://127.0.0.1:8084","http://127.0.0.1:8086","127.0.0.1",null,null,null,new ConsultaDadosCustomer(base,segredo))){String osBase="http://127.0.0.1:"+api.porta()+"/v1/ordens";var req=HttpRequest.newBuilder(URI.create(osBase+"/"+os.osId())).header("Authorization",gestor).GET().build();var resposta=http.send(req,HttpResponse.BodyHandlers.ofString());assertEquals(200,resposta.statusCode());var dados=mapper.readTree(resposta.body());assertTrue(dados.path("dadosCustomerDisponiveis").asBoolean());assertEquals("Cliente Teste",dados.path("clienteNome").asText());assertEquals("123.456.789-09",dados.path("clienteDocumento").asText());assertEquals("Marca Modelo 2020",dados.path("veiculoDescricao").asText());
    for(String caminho:new String[]{"", "?paginado=true", "/fila", "/fila?pagina=0"}){var lista=HttpRequest.newBuilder(URI.create(osBase+caminho)).header("Authorization",gestor).GET().build();var r=http.send(lista,HttpResponse.BodyHandlers.ofString());assertEquals(200,r.statusCode());var itens=mapper.readTree(r.body()).path("ordens");assertEquals(1,itens.size());var item=itens.get(0);assertEquals(os.osId().toString(),item.path("osId").asText());assertTrue(item.path("dadosCustomerDisponiveis").asBoolean());assertEquals("Cliente Teste",item.path("clienteNome").asText());assertEquals("ABC1234",item.path("veiculoPlaca").asText());}
    customer.destroy();assertTrue(customer.waitFor(10,TimeUnit.SECONDS));dados=mapper.readTree(http.send(req,HttpResponse.BodyHandlers.ofString()).body());assertFalse(dados.path("dadosCustomerDisponiveis").asBoolean());assertTrue(dados.path("clienteNome").isNull());
    for(String caminho:new String[]{"", "/fila"}){var lista=HttpRequest.newBuilder(URI.create(osBase+caminho)).header("Authorization",gestor).GET().build();var r=http.send(lista,HttpResponse.BodyHandlers.ofString());assertEquals(200,r.statusCode());var item=mapper.readTree(r.body()).path("ordens").get(0);assertEquals(os.osId().toString(),item.path("osId").asText());assertFalse(item.path("dadosCustomerDisponiveis").asBoolean());assertTrue(item.path("clienteNome").isNull());}
   }
  }finally{if(customer.isAlive()){customer.destroyForcibly();customer.waitFor();}Files.deleteIfExists(chave);}
 }
 private static HttpResponse<String> post(HttpClient http,String url,String token,String body)throws Exception{return http.send(HttpRequest.newBuilder(URI.create(url)).header("Authorization",token).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build(),HttpResponse.BodyHandlers.ofString());}
}
