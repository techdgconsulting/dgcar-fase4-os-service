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
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class ConsultaItensOsTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void consultaItensIniciaisEAcrescidosRespeitaTitularidade()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var service=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var coord=new CoordenadorAberturaCompleta(service,(itens,auth)->precos(itens,"10.00"),(c,v,a)->new LocalizadorCadastroCustomer.Identificadores(1,2));
  var cliente=new LocalizadorCadastroCustomer.Cliente("52998224725","Cliente",null,"c@example.invalid",null,null,null,null,null);var veiculo=new LocalizadorCadastroCustomer.Veiculo("ABC1234","Marca","Modelo",2020);
  var pedido=new CoordenadorAberturaCompleta.Requisicao(cliente,veiculo,List.of(new AberturaOsService.ItemInicial("PECA",8,2)));var ordem=coord.abrir(UUID.randomUUID(),pedido,"Bearer teste",UUID.randomUUID(),"atendente");
  var itens=List.of(new AberturaOsService.ItemInicial("PECA",8,1),new AberturaOsService.ItemInicial("SERVICO",3,2));UUID key=UUID.randomUUID();assertTrue(service.adicionarItensDiagnostico(key,ordem.osId(),itens,l->precos(l,"15.00")));assertFalse(service.adicionarItensDiagnostico(key,ordem.osId(),itens,l->{throw new AssertionError();}));
  service.iniciarDiagnostico(UUID.randomUUID(),ordem.osId(),UUID.randomUUID(),"mecanico.inicial");
  var outra=service.abrir(UUID.randomUUID(),2,3);var cred=new CredenciaisTeste();var http=HttpClient.newHttpClient();var chamadas=new java.util.concurrent.atomic.AtomicInteger();var modo=new java.util.concurrent.atomic.AtomicInteger();try(var api=ApiLocalOs.iniciar(service,0,cred.autorizador(),null,null,null,"http://127.0.0.1:8084","http://127.0.0.1:8086","127.0.0.1",id->{chamadas.incrementAndGet();if(modo.get()==2)throw new java.io.IOException("indisponível");return modo.get()==0?"Mecânico atual":null;})){
   String url="http://127.0.0.1:"+api.porta()+"/v1/ordens/",token=cred.token("CLIENTE",Instant.now());var req=HttpRequest.newBuilder(URI.create(url+ordem.osId())).header("Authorization",token).GET().build();var resposta=http.send(req,HttpResponse.BodyHandlers.ofString());assertEquals(200,resposta.statusCode());var json=new ObjectMapper().readTree(resposta.body());var linhas=json.path("itensRegistrados");assertEquals(3,linhas.size());assertEquals("Item 8",linhas.get(0).path("descricao").asText());assertEquals(0,new BigDecimal("20.00").compareTo(linhas.get(0).path("subtotal").decimalValue()));assertEquals(0,new BigDecimal("15.00").compareTo(linhas.get(1).path("valorUnitario").decimalValue()));assertEquals(0,new BigDecimal("65.00").compareTo(json.path("valorTotalRegistrado").decimalValue()));
   assertEquals("Mecânico atual",json.path("mecanicoNome").asText());assertTrue(json.path("responsavelDisponivel").asBoolean());
   var filaReq=HttpRequest.newBuilder(URI.create(url+"fila")).header("Authorization",cred.token("MECANICO",Instant.now())).GET().build();var fila=new ObjectMapper().readTree(http.send(filaReq,HttpResponse.BodyHandlers.ofString()).body()).path("ordens");com.fasterxml.jackson.databind.JsonNode ordemFila=null;for(var item:fila)if(item.path("osId").asText().equals(ordem.osId().toString()))ordemFila=item;assertNotNull(ordemFila);assertEquals("atendente",ordemFila.path("atendenteNome").asText());assertEquals("Mecânico atual",ordemFila.path("mecanicoNome").asText());assertTrue(ordemFila.path("responsavelDisponivel").asBoolean());assertEquals(3,ordemFila.path("itensRegistrados").size());assertEquals(0,new BigDecimal("65.00").compareTo(ordemFila.path("valorTotalRegistrado").decimalValue()));assertTrue(ordemFila.path("dataFinalizacao").isNull());
   int antesNaoTitular=chamadas.get();
   var naoTitular=HttpRequest.newBuilder(URI.create(url+outra.osId())).header("Authorization",token).GET().build();assertEquals(404,http.send(naoTitular,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(antesNaoTitular,chamadas.get());
   var listaReq=HttpRequest.newBuilder(URI.create(url.substring(0,url.length()-1))).header("Authorization",token).GET().build();var listaResposta=http.send(listaReq,HttpResponse.BodyHandlers.ofString());assertEquals(200,listaResposta.statusCode());boolean encontrou=false;for(var linha:new ObjectMapper().readTree(listaResposta.body()).path("ordens")){assertEquals(1,linha.path("clienteId").asLong());if(linha.path("osId").asText().equals(ordem.osId().toString())){encontrou=true;assertEquals("atendente",linha.path("atendenteNome").asText());assertEquals("Mecânico atual",linha.path("mecanicoNome").asText());assertEquals(3,linha.path("itensRegistrados").size());assertEquals(0,new BigDecimal("65.00").compareTo(linha.path("valorTotalRegistrado").decimalValue()));}}assertTrue(encontrou);
   int antesFiltro=chamadas.get();var filtroOutro=HttpRequest.newBuilder(URI.create(url.substring(0,url.length()-1)+"?clienteId=2")).header("Authorization",token).GET().build();assertEquals(403,http.send(filtroOutro,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(antesFiltro,chamadas.get());
   modo.set(1);var vazio=new ObjectMapper().readTree(http.send(req,HttpResponse.BodyHandlers.ofString()).body());assertEquals("mecanico.inicial",vazio.path("mecanicoNome").asText());modo.set(2);var falha=new ObjectMapper().readTree(http.send(req,HttpResponse.BodyHandlers.ofString()).body());assertEquals("mecanico.inicial",falha.path("mecanicoNome").asText());assertTrue(falha.path("responsavelDisponivel").asBoolean());
   fila=new ObjectMapper().readTree(http.send(filaReq,HttpResponse.BodyHandlers.ofString()).body()).path("ordens");ordemFila=null;for(var item:fila)if(item.path("osId").asText().equals(ordem.osId().toString()))ordemFila=item;assertNotNull(ordemFila);assertEquals("mecanico.inicial",ordemFila.path("mecanicoNome").asText());assertTrue(ordemFila.path("responsavelDisponivel").asBoolean());
  }
  var incompleta=service.abrir(UUID.randomUUID(),1,4,null,null,null,List.of(new AberturaOsService.ItemInicial("PECA",8,1)));var consulta=service.consultarItensRegistrados(incompleta.osId(),1L);assertNull(consulta.valorTotal());assertNull(consulta.itens().get(0).valorUnitario());assertEquals(0,service.consultarItensRegistrados(ordem.osId(),2L).itens().size());
 }
 private static List<AberturaOsService.PrecoInicial> precos(List<AberturaOsService.ItemInicial> itens,String valor){return itens.stream().map(i->new AberturaOsService.PrecoInicial(i.tipo(),i.referenciaId(),i.quantidade(),"Item "+i.referenciaId(),new BigDecimal(valor),1)).toList();}
 @Test void dadosCustomerSoSaoConsultadosDepoisDaTitularidade()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);var servico=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var minha=servico.abrir(UUID.randomUUID(),1,2);var outra=servico.abrir(UUID.randomUUID(),2,3);var cred=new CredenciaisTeste();var http=HttpClient.newHttpClient();var chamadas=new java.util.concurrent.atomic.AtomicInteger();var falha=new java.util.concurrent.atomic.AtomicBoolean();
  try(var api=ApiLocalOs.iniciar(servico,0,cred.autorizador(),null,null,null,"http://127.0.0.1:8084","http://127.0.0.1:8086","127.0.0.1",null,null,null,(c,v)->{chamadas.incrementAndGet();if(falha.get())throw new java.io.IOException();assertEquals(1,c);assertEquals(2,v);return new ApiLocalOs.Cadastro("Ana","123.456.789-09","ABC1234","Marca Modelo 2020");})){
   String base="http://127.0.0.1:"+api.porta()+"/v1/ordens/",token=cred.token("CLIENTE",Instant.now());var nao=HttpRequest.newBuilder(URI.create(base+outra.osId())).header("Authorization",token).GET().build();assertEquals(404,http.send(nao,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(0,chamadas.get());
   var req=HttpRequest.newBuilder(URI.create(base+minha.osId())).header("Authorization",token).GET().build();var resposta=http.send(req,HttpResponse.BodyHandlers.ofString());assertEquals(200,resposta.statusCode());var dados=new ObjectMapper().readTree(resposta.body());assertEquals("Ana",dados.path("clienteNome").asText());assertEquals("Marca Modelo 2020",dados.path("veiculoDescricao").asText());assertTrue(dados.path("dadosCustomerDisponiveis").asBoolean());
   falha.set(true);dados=new ObjectMapper().readTree(http.send(req,HttpResponse.BodyHandlers.ofString()).body());assertFalse(dados.path("dadosCustomerDisponiveis").asBoolean());assertTrue(dados.path("clienteNome").isNull());assertEquals(minha.osId().toString(),dados.path("osId").asText());
  }
 }
 @Test void filaAgregaCadastroSemDependerDaDisponibilidadeDoCustomer()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var servico=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var primeira=servico.abrir(UUID.randomUUID(),901,902);var segunda=servico.abrir(UUID.randomUUID(),901,902);
  var cred=new CredenciaisTeste();var http=HttpClient.newHttpClient();var chamadas=new java.util.concurrent.atomic.AtomicInteger();var chamadasPar=new java.util.concurrent.atomic.AtomicInteger();var falha=new java.util.concurrent.atomic.AtomicBoolean();
  try(var api=ApiLocalOs.iniciar(servico,0,cred.autorizador(),null,null,null,"http://127.0.0.1:8084","http://127.0.0.1:8086","127.0.0.1",null,null,null,(c,v)->{chamadas.incrementAndGet();if(falha.get())throw new java.io.IOException();if(c==901&&v==902)chamadasPar.incrementAndGet();return new ApiLocalOs.Cadastro("Ana","123.456.789-09","ABC1234","Marca Modelo 2020");})){
   String url="http://127.0.0.1:"+api.porta()+"/v1/ordens/fila";var cliente=HttpRequest.newBuilder(URI.create(url)).header("Authorization",cred.token("CLIENTE",Instant.now())).GET().build();assertEquals(403,http.send(cliente,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(0,chamadas.get());
   var req=HttpRequest.newBuilder(URI.create(url)).header("Authorization",cred.token("MECANICO",Instant.now())).GET().build();var resposta=http.send(req,HttpResponse.BodyHandlers.ofString());assertEquals(200,resposta.statusCode());var ordens=new ObjectMapper().readTree(resposta.body()).path("ordens");int encontradas=0;for(var item:ordens)if(item.path("osId").asText().equals(primeira.osId().toString())||item.path("osId").asText().equals(segunda.osId().toString())){encontradas++;assertEquals("Ana",item.path("clienteNome").asText());assertEquals("ABC1234",item.path("veiculoPlaca").asText());assertTrue(item.path("dadosCustomerDisponiveis").asBoolean());}assertEquals(2,encontradas);assertEquals(1,chamadasPar.get());
   falha.set(true);int anteriores=chamadas.get();resposta=http.send(req,HttpResponse.BodyHandlers.ofString());assertEquals(200,resposta.statusCode());ordens=new ObjectMapper().readTree(resposta.body()).path("ordens");assertFalse(ordens.isEmpty());for(var item:ordens){assertFalse(item.path("dadosCustomerDisponiveis").asBoolean());assertTrue(item.path("clienteNome").isNull());}assertEquals(1,chamadas.get()-anteriores);
  }
 }
}
