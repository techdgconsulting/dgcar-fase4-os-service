package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.application.AberturaOsService;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class ClienteReservaCustomerTest {
 @Test void validaRespostasEPropagaFalhasSemCancelar() throws Exception {
  var requisicao=UUID.randomUUID();var os=UUID.randomUUID();String token="abcdefghijklmnopqrstuvwxyz0123456789",tokenCancelamento="zyxwvutsrqponmlkjihgfedcba9876543210";
  var status=new AtomicInteger(200);var resposta=new AtomicReference<String>();var caminho=new AtomicReference<String>();
  var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
  server.createContext("/",e->{try(e){assertEquals(e.getRequestURI().getPath().endsWith("/cancelamento")?tokenCancelamento:token,e.getRequestHeaders().getFirst("X-DGCar-Service-Token"));caminho.set(e.getRequestMethod()+" "+e.getRequestURI().getPath());byte[] b=resposta.get().getBytes(StandardCharsets.UTF_8);e.sendResponseHeaders(status.get(),b.length);e.getResponseBody().write(b);}});server.start();
  try{
   var cliente=new ClienteReservaCustomer("http://127.0.0.1:"+server.getAddress().getPort(),token,tokenCancelamento);
   resposta.set(json(requisicao,"PENDENTE","null"));assertNull(cliente.reservar(requisicao,1,2).osConfirmada());assertEquals("PUT /interno/v1/reservas-abertura/"+requisicao,caminho.get());
   assertTrue(cliente.pendente(requisicao,1,2));assertTrue(caminho.get().startsWith("GET "));
   resposta.set(json(requisicao,"CONFIRMADA","\""+os+"\""));assertEquals(os,cliente.reservar(requisicao,1,2).osConfirmada());cliente.confirmar(requisicao,os,1,2);assertTrue(caminho.get().endsWith("/confirmacao"));
   assertFalse(cliente.pendente(requisicao,1,2));
   assertThrows(AberturaOsService.CustomerIndisponivel.class,()->cliente.confirmar(requisicao,UUID.randomUUID(),1,2));
   resposta.set(json(requisicao,"PENDENTE","null").replace("\"clienteId\":1","\"clienteId\":3"));assertThrows(AberturaOsService.CustomerIndisponivel.class,()->cliente.reservar(requisicao,1,2));
   status.set(422);assertThrows(AberturaOsService.ClienteInvalido.class,()->cliente.reservar(requisicao,1,2));
   status.set(409);assertThrows(IllegalStateException.class,()->cliente.reservar(requisicao,1,2));
   status.set(503);assertThrows(AberturaOsService.CustomerIndisponivel.class,()->cliente.reservar(requisicao,1,2));
   status.set(200);resposta.set(json(requisicao,"CANCELADA","null"));cliente.cancelar(requisicao,1,2);assertTrue(caminho.get().endsWith("/cancelamento"));status.set(404);assertThrows(AberturaOsService.CustomerIndisponivel.class,()->cliente.cancelar(requisicao,1,2));status.set(409);assertThrows(ClienteReservaCustomer.ConflitoReserva.class,()->cliente.cancelar(requisicao,1,2));
  }finally{server.stop(0);}
 }
 private static String json(UUID id,String estado,String os){return "{\"requisicaoId\":\""+id+"\",\"clienteId\":1,\"veiculoId\":2,\"estado\":\""+estado+"\",\"osId\":"+os+"}";}
}
