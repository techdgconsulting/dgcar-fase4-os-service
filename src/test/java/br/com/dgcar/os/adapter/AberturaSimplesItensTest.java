package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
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

@Testcontainers class AberturaSimplesItensTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void aberturaComItensGuardaPrecoERepeteSemConsultarCatalog()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var catalog=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);var chamadas=new AtomicInteger();catalog.createContext("/v1/itens/SERVICO/4",e->{chamadas.incrementAndGet();byte[] b="{\"tipo\":\"SERVICO\",\"id\":4,\"ativo\":true,\"descricao\":\"Revisão\",\"preco\":12.50,\"versao\":1}".getBytes(StandardCharsets.UTF_8);e.sendResponseHeaders(200,b.length);try(var out=e.getResponseBody()){out.write(b);}});catalog.start();
  try{
   var servico=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var cred=new CredenciaisTeste();var http=HttpClient.newHttpClient();
   try(var api=ApiLocalOs.iniciar(servico,0,cred.autorizador(),null,null,null,"http://127.0.0.1:8084","http://127.0.0.1:"+catalog.getAddress().getPort(),"127.0.0.1")){
    String url="http://127.0.0.1:"+api.porta()+"/v1/ordens",token=cred.token("ATENDENTE",Instant.now()),chave=UUID.randomUUID().toString();String corpo="{\"clienteId\":1,\"veiculoId\":2,\"itens\":[{\"tipo\":\"servico\",\"referenciaId\":4,\"quantidade\":2}]}";
    var req=HttpRequest.newBuilder(URI.create(url)).header("Authorization",token).header("Content-Type","application/json").header("Idempotency-Key",chave).POST(HttpRequest.BodyPublishers.ofString(corpo)).build();var primeira=http.send(req,HttpResponse.BodyHandlers.ofString());assertEquals(201,primeira.statusCode());var id=UUID.fromString(new ObjectMapper().readTree(primeira.body()).path("osId").asText());var itens=servico.consultarItensRegistrados(id,null);assertEquals(1,itens.itens().size());assertEquals("Revisão",itens.itens().get(0).descricao());assertEquals(0,new java.math.BigDecimal("25.00").compareTo(itens.valorTotal()));assertEquals(1,chamadas.get());
    catalog.stop(0);var repeticao=http.send(req,HttpResponse.BodyHandlers.ofString());assertEquals(200,repeticao.statusCode());assertEquals(id.toString(),new ObjectMapper().readTree(repeticao.body()).path("osId").asText());
    var conflito=HttpRequest.newBuilder(URI.create(url)).header("Authorization",token).header("Content-Type","application/json").header("Idempotency-Key",chave).POST(HttpRequest.BodyPublishers.ofString(corpo.replace("\"quantidade\":2","\"quantidade\":3"))).build();assertEquals(409,http.send(conflito,HttpResponse.BodyHandlers.discarding()).statusCode());
   }
  }finally{catalog.stop(0);}
 }
 @Test void concorrenciaMantemUmaOrdemEUmaFotografia()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var service=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var encontro=new java.util.concurrent.CountDownLatch(2);var sequencia=new AtomicInteger();
  var coordenador=new CoordenadorAberturaSimples(service,(itens,auth)->{int preco=sequencia.incrementAndGet();encontro.countDown();try{if(!encontro.await(15,java.util.concurrent.TimeUnit.SECONDS))throw new IllegalStateException("Chamadas não iniciadas");}catch(InterruptedException ex){Thread.currentThread().interrupt();throw new IllegalStateException(ex);}return java.util.List.of(new AberturaOsService.PrecoInicial("SERVICO",4,2,"Revisão",new java.math.BigDecimal(preco+".00"),preco));});
  UUID chave=UUID.randomUUID(),operador=UUID.randomUUID();var itens=java.util.List.of(new AberturaOsService.ItemInicial("SERVICO",4,2));var pool=java.util.concurrent.Executors.newFixedThreadPool(2);
  try{var a=pool.submit(()->coordenador.abrir(chave,11,12,itens,"Bearer teste",operador,"atendente"));var b=pool.submit(()->coordenador.abrir(chave,11,12,itens,"Bearer teste",operador,"atendente"));var x=a.get(30,java.util.concurrent.TimeUnit.SECONDS);var y=b.get(30,java.util.concurrent.TimeUnit.SECONDS);assertEquals(x.osId(),y.osId());assertNotEquals(x.criada(),y.criada());
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT a.precos_iniciais=k.precos_preparados,(SELECT count(*) FROM os_aberturas WHERE requisicao_id=?) FROM os_aberturas a JOIN os_chaves_abertura_completa k ON k.requisicao_id=a.requisicao_id WHERE a.requisicao_id=?")){q.setObject(1,chave);q.setObject(2,chave);try(var r=q.executeQuery()){assertTrue(r.next());assertTrue(r.getBoolean(1));assertEquals(1,r.getInt(2));}}
  }finally{pool.shutdownNow();}
 }
 @Test void recuperaFotografiaAposFalhaDoCustomer()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);var primeira=new java.util.concurrent.atomic.AtomicBoolean(true);var chamadas=new AtomicInteger();
  var service=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->{if(primeira.getAndSet(false))throw new AberturaOsService.CustomerIndisponivel(new java.io.IOException("indisponível"));return true;});
  var coordenador=new CoordenadorAberturaSimples(service,(itens,auth)->{if(chamadas.incrementAndGet()>1)throw new IllegalStateException("Catalog indisponível");return java.util.List.of(new AberturaOsService.PrecoInicial("SERVICO",4,2,"Revisão",new java.math.BigDecimal("12.50"),1));});
  UUID chave=UUID.randomUUID(),operador=UUID.randomUUID();var itens=java.util.List.of(new AberturaOsService.ItemInicial("SERVICO",4,2));assertThrows(AberturaOsService.CustomerIndisponivel.class,()->coordenador.abrir(chave,21,22,itens,"Bearer teste",operador,"atendente"));
  var resultado=coordenador.abrir(chave,21,22,itens,"Bearer teste",operador,"atendente");assertTrue(resultado.criada());assertEquals(1,chamadas.get());assertEquals(0,new java.math.BigDecimal("25.00").compareTo(service.consultarItensRegistrados(resultado.osId(),null).valorTotal()));
 }
}
