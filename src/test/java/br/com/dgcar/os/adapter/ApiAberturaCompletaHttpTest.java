package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class ApiAberturaCompletaHttpTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void itensAposDiagnosticoRespeitamPerfilEIdempotencia()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var service=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var ordem=service.abrir(UUID.randomUUID(),1,2,null,null,null,java.util.List.of());service.iniciarDiagnostico(UUID.randomUUID(),ordem.osId(),UUID.randomUUID());UUID causa,operacao;
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid FROM os_outbox WHERE saga_id=? AND tipo='SolicitarDiagnostico'")){q.setObject(1,ordem.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());causa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);}}
  UUID msg=UUID.randomUUID(),diag=UUID.randomUUID();String evento="{\"correlationId\":\"c\",\"payload\":{\"operationId\":\""+operacao+"\",\"diagnosticoId\":\""+diag+"\",\"itens\":[]}}";new RecebimentoDiagnosticoRepository(db).registrar(msg,ordem.sagaId(),ordem.osId(),causa,operacao,evento);
  var cred=new CredenciaisTeste();var http=HttpClient.newHttpClient();String corpo="[{\"tipo\":\"PECA\",\"referenciaId\":8,\"quantidade\":3}]",chave=UUID.randomUUID().toString();
  var catalog=com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1",0),0);var chamadas=new AtomicInteger();var modo=new AtomicInteger(200);catalog.createContext("/",e->{chamadas.incrementAndGet();String dados=e.getRequestURI().getPath().startsWith("/v1/estoque/")?"{\"pecaId\":8,\"quantidadeDisponivel\":3}":"{\"tipo\":\"PECA\",\"id\":8,\"ativo\":true,\"descricao\":\"Filtro\",\"preco\":12,\"versao\":1}";byte[] b=dados.getBytes(java.nio.charset.StandardCharsets.UTF_8);e.sendResponseHeaders(modo.get(),b.length);try(var out=e.getResponseBody()){out.write(b);}});catalog.start();
  try(var api=ApiLocalOs.iniciar(service,0,cred.autorizador(),null,null,null,"http://localhost:8084","http://127.0.0.1:"+catalog.getAddress().getPort(),"127.0.0.1",null,null,null)){
   String url="http://127.0.0.1:"+api.porta()+"/v1/ordens/"+ordem.osId()+"/itens";String mecanico=cred.token("MECANICO",Instant.now());
   assertEquals(401,post(http,url,null,chave,corpo).statusCode());assertEquals(403,post(http,url,cred.token("ATENDENTE",Instant.now()),chave,corpo).statusCode());
   modo.set(404);assertEquals(409,post(http,url,mecanico,chave,corpo).statusCode());modo.set(503);assertEquals(503,post(http,url,mecanico,chave,corpo).statusCode());modo.set(200);
   assertEquals(202,post(http,url,mecanico,chave,corpo).statusCode());assertEquals(200,post(http,url,mecanico,chave,corpo).statusCode());assertEquals(4,chamadas.get());assertEquals(400,post(http,url,mecanico,chave,corpo.replace(":3",":4")).statusCode());assertEquals(409,post(http,url,mecanico,UUID.randomUUID().toString(),corpo).statusCode());
  }finally{catalog.stop(0);}
 }
 @Test void abreComCadastroEItensValidaAutorizacaoERepeticao()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var service=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var chamadas=new AtomicInteger();
  var coordenador=new CoordenadorAberturaCompleta(service,(itens,auth)->{chamadas.incrementAndGet();return itens.stream().map(i->new AberturaOsService.PrecoInicial(i.tipo(),i.referenciaId(),i.quantidade(),"Item",new BigDecimal("12.50"),1)).toList();},(cliente,veiculo,auth)->new LocalizadorCadastroCustomer.Identificadores(1,2));
  var cred=new CredenciaisTeste();var http=HttpClient.newHttpClient();String corpo="{\"cliente\":{\"documento\":\"52998224725\",\"nome\":\"Cliente\",\"email\":\"cliente@example.invalid\"},\"veiculo\":{\"placa\":\"ABC1234\",\"marca\":\"Marca\",\"modelo\":\"Modelo\",\"ano\":2020},\"servicos\":[{\"servicoId\":5,\"quantidade\":2}],\"pecas\":[{\"pecaId\":9,\"quantidade\":1}]}";
  try(var api=ApiLocalOs.iniciar(service,0,cred.autorizador(),null,null,null,"http://localhost:8084","http://localhost:8086","127.0.0.1",null,null,coordenador)){
   String url="http://127.0.0.1:"+api.porta()+"/v1/ordens/completa",atendente=cred.token("ATENDENTE",Instant.now()),mecanico=cred.token("MECANICO",Instant.now()),chave=UUID.randomUUID().toString();
   assertEquals(401,post(http,url,null,chave,corpo).statusCode());assertEquals(403,post(http,url,mecanico,chave,corpo).statusCode());assertEquals(400,post(http,url,atendente,chave,corpo.replace("cliente@example.invalid","invalido")).statusCode());assertEquals(0,chamadas.get());
   var criada=post(http,url,atendente,chave,corpo);assertEquals(201,criada.statusCode());var json=new ObjectMapper().readTree(criada.body());var repetida=post(http,url,atendente,chave,corpo);assertEquals(200,repetida.statusCode());assertEquals(json,new ObjectMapper().readTree(repetida.body()));assertEquals(1,chamadas.get());
   assertEquals(409,post(http,url,atendente,chave,corpo.replace("\"quantidade\":2","\"quantidade\":3")).statusCode());
   var consulta=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+json.path("osId").asText())).header("Authorization",atendente).GET().build();var dados=new ObjectMapper().readTree(http.send(consulta,HttpResponse.BodyHandlers.ofString()).body());assertEquals(2,dados.path("itensIniciais").size());
  }
 }
 private static HttpResponse<String> post(HttpClient http,String url,String token,String chave,String corpo)throws Exception{var req=HttpRequest.newBuilder(URI.create(url)).header("Content-Type","application/json").header("Idempotency-Key",chave);if(token!=null)req.header("Authorization",token);return http.send(req.POST(HttpRequest.BodyPublishers.ofString(corpo)).build(),HttpResponse.BodyHandlers.ofString());}
}
