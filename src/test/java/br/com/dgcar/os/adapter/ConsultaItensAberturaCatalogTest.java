package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService.ItemInicial;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ConsultaItensAberturaCatalogTest {
 @Test void consultaDadosAtivosESaldoSemReservar()throws Exception{
  var servidor=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);var chamadas=new AtomicInteger();
  servidor.createContext("/v1/",e->{chamadas.incrementAndGet();assertEquals("GET",e.getRequestMethod());assertEquals("Bearer teste",e.getRequestHeaders().getFirst("Authorization"));String p=e.getRequestURI().getPath();String corpo=p.equals("/v1/estoque/2")?"{\"pecaId\":2,\"quantidadeEstoque\":5,\"quantidadeReservada\":2,\"quantidadeDisponivel\":3}":p.equals("/v1/itens/PECA/2")?"{\"tipo\":\"PECA\",\"id\":2,\"descricao\":\"Peça\",\"preco\":12.35,\"ativo\":true,\"versao\":4}":"{\"tipo\":\"SERVICO\",\"id\":1,\"descricao\":\"Serviço\",\"preco\":99.99,\"ativo\":true,\"versao\":2}";byte[] b=corpo.getBytes(StandardCharsets.UTF_8);e.sendResponseHeaders(200,b.length);try(var out=e.getResponseBody()){out.write(b);}});servidor.start();
  try{var catalog=new ConsultaItensAberturaCatalog("http://127.0.0.1:"+servidor.getAddress().getPort());var dados=catalog.consultar(List.of(new ItemInicial("SERVICO",1,1),new ItemInicial("PECA",2,3)),"Bearer teste");assertEquals(2,dados.size());assertEquals(new java.math.BigDecimal("12.35"),dados.get(1).valorUnitario());assertEquals(4,dados.get(1).versao());assertEquals(3,chamadas.get());assertThrows(ConsultaItensAberturaCatalog.ItemInvalido.class,()->catalog.consultar(List.of(new ItemInicial("PECA",2,4)),"Bearer teste"));}finally{servidor.stop(0);}
 }
 @Test void rejeitaInativoInexistenteEIndisponivel()throws Exception{
  var estado=new AtomicInteger();var servidor=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
  servidor.createContext("/v1/",e->{int status=estado.get()==1?404:estado.get()==2?503:200;String corpo="{\"tipo\":\"SERVICO\",\"id\":1,\"descricao\":\"Serviço\",\"preco\":10,\"ativo\":false,\"versao\":1}";byte[] b=corpo.getBytes(StandardCharsets.UTF_8);e.sendResponseHeaders(status,b.length);try(var out=e.getResponseBody()){out.write(b);}});servidor.start();
  try{var catalog=new ConsultaItensAberturaCatalog("http://127.0.0.1:"+servidor.getAddress().getPort());var itens=List.of(new ItemInicial("SERVICO",1,1));assertThrows(ConsultaItensAberturaCatalog.ItemInvalido.class,()->catalog.consultar(itens,"Bearer teste"));estado.set(1);assertThrows(ConsultaItensAberturaCatalog.ItemInvalido.class,()->catalog.consultar(itens,"Bearer teste"));estado.set(2);assertThrows(ConsultaItensAberturaCatalog.Indisponivel.class,()->catalog.consultar(itens,"Bearer teste"));}finally{servidor.stop(0);}
 }
}
