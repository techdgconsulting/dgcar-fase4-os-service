package br.com.dgcar.os.adapter;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ConsultaDadosCustomerTest {
 @Test void validaRespostaIdentificadoresEIndisponibilidade()throws Exception{
  String token="consulta_os_credencial_teste_123456789";var modo=new AtomicInteger();var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);server.createContext("/",e->{assertEquals(token,e.getRequestHeaders().getFirst("X-DGCar-Service-Token"));String json="{\"clienteId\":"+(modo.get()==1?99:1)+",\"clienteNome\":\"Ana\",\"clienteDocumento\":\"123.456.789-09\",\"veiculoId\":2,\"veiculoPlaca\":\"ABC1234\",\"marca\":\"Marca\",\"modelo\":\"Modelo\",\"ano\":2020}";byte[] body=json.getBytes(StandardCharsets.UTF_8);e.sendResponseHeaders(modo.get()==2?503:200,body.length);try(var out=e.getResponseBody()){out.write(body);}});server.start();
  try{var cliente=new ConsultaDadosCustomer("http://127.0.0.1:"+server.getAddress().getPort(),token);var dados=cliente.consultar(1,2);assertEquals("Ana",dados.clienteNome());assertEquals("Marca Modelo 2020",dados.veiculoDescricao());modo.set(1);assertThrows(java.io.IOException.class,()->cliente.consultar(1,2));modo.set(2);assertThrows(java.io.IOException.class,()->cliente.consultar(1,2));assertThrows(IllegalArgumentException.class,()->new ConsultaDadosCustomer("http://localhost:8083","curto"));}finally{server.stop(0);}
 }
}
