package br.com.dgcar.os.adapter;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ConsultaResponsavelExecutionTest {
 @Test void consultaProtegidaValidaRespostaEFalha()throws Exception{
  String segredo="token_"+"a".repeat(40);UUID os=UUID.randomUUID();var resposta=new AtomicReference<>("{\"nome\":\"Ana Costa\"}");var codigo=new java.util.concurrent.atomic.AtomicInteger(200);
  var servidor=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);servidor.createContext("/interno/v1/ordens/"+os+"/responsavel",e->{assertEquals(segredo,e.getRequestHeaders().getFirst("X-DGCar-Service-Token"));byte[] bytes=resposta.get().getBytes(StandardCharsets.UTF_8);e.sendResponseHeaders(codigo.get(),bytes.length);try(var o=e.getResponseBody()){o.write(bytes);}});servidor.start();
  try{var consulta=new ConsultaResponsavelExecution("http://127.0.0.1:"+servidor.getAddress().getPort(),segredo);assertEquals("Ana Costa",consulta.consultar(os));resposta.set("{\"nome\":null}");assertNull(consulta.consultar(os));resposta.set("{\"nome\":42}");assertThrows(java.io.IOException.class,()->consulta.consultar(os));codigo.set(401);assertThrows(java.io.IOException.class,()->consulta.consultar(os));}
  finally{servidor.stop(0);}
  assertThrows(IllegalArgumentException.class,()->new ConsultaResponsavelExecution("http://127.0.0.1:8081","curto"));
 }
}
