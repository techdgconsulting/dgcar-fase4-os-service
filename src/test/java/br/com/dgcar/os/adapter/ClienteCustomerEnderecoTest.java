package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ClienteCustomerEnderecoTest {
 @Test void usaDestinoConfiguradoEPreservaAutorizacao() throws Exception {
  var recebido=new AtomicReference<String>();
  var servidor=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
  servidor.createContext("/interno/v1/clientes/4/veiculos/7/elegibilidade",e->{recebido.set(e.getRequestHeaders().getFirst("Authorization"));byte[] b="{\"elegivel\":true}".getBytes(StandardCharsets.UTF_8);e.sendResponseHeaders(200,b.length);try(var out=e.getResponseBody()){out.write(b);}});
  servidor.start();
  try {var cliente=new ClienteCustomerLocal("http://localhost:"+servidor.getAddress().getPort());assertTrue(cliente.elegivel(4,7,"Bearer teste"));assertEquals("Bearer teste",recebido.get());}
  finally {servidor.stop(0);}
 }
 @Test void rejeitaUrlMalformadaEComponentesNaoPermitidos() {
  for(String url:new String[]{"", "ftp://customer:80", "http://user@customer:80", "http://customer:80/path", "http://customer:80?x=1", "http://customer:80#x", "http://customer:0"})
   assertThrows(IllegalArgumentException.class,()->new ClienteCustomerLocal(url),url);
 }
 @Test void trataRespostaInvalidaComoIndisponibilidade() throws Exception {
  var servidor=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
  servidor.createContext("/",e->{byte[] b="{}".getBytes(StandardCharsets.UTF_8);e.sendResponseHeaders(200,b.length);try(var out=e.getResponseBody()){out.write(b);}});servidor.start();
  try {var cliente=new ClienteCustomerLocal("http://127.0.0.1:"+servidor.getAddress().getPort());assertThrows(AberturaOsService.CustomerIndisponivel.class,()->cliente.elegivel(4,7,"Bearer teste"));}
  finally {servidor.stop(0);}
 }
}
