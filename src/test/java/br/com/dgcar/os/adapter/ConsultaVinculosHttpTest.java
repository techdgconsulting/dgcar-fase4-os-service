package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import java.net.URI;
import java.net.http.*;
import java.sql.SQLException;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import static org.junit.jupiter.api.Assertions.*;

class ConsultaVinculosHttpTest {
 @Test void protegeConsultaEReportaIndisponibilidade()throws Exception{
  var db=new PGSimpleDataSource(){@Override public java.sql.Connection getConnection()throws SQLException{throw new SQLException("Indisponível no teste");}};
  var service=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var cred=new CredenciaisTeste();String segredo="x".repeat(40);var http=HttpClient.newHttpClient();
  try(var api=ApiLocalOs.iniciar(service,0,cred.autorizador(),null,null,null,"http://127.0.0.1:8084","http://127.0.0.1:8086","127.0.0.1",null,segredo)){
   String base="http://127.0.0.1:"+api.porta()+"/interno/v1/vinculos/";assertEquals(401,get(http,base+"clientes/1/ordens",null));assertEquals(401,get(http,base+"clientes/1/ordens","y".repeat(40)));assertEquals(400,get(http,base+"clientes/0/ordens",segredo));assertEquals(400,get(http,base+"veiculos/1/ordens?x=1",segredo));assertEquals(503,get(http,base+"clientes/1/ordens",segredo));assertEquals(503,get(http,base+"veiculos/1/ordens",segredo));
   String abertura="http://127.0.0.1:"+api.porta()+"/interno/v1/aberturas/";assertEquals(401,get(http,abertura+java.util.UUID.randomUUID(),null));assertEquals(400,get(http,abertura+"invalida",segredo));assertEquals(400,get(http,abertura+java.util.UUID.randomUUID()+"?x=1",segredo));assertEquals(503,get(http,abertura+java.util.UUID.randomUUID(),segredo));
  }
  try(var api=ApiLocalOs.iniciar(service,0,cred.autorizador())){assertEquals(404,get(http,"http://127.0.0.1:"+api.porta()+"/interno/v1/vinculos/clientes/1/ordens",segredo));}
 }
 private static int get(HttpClient h,String url,String token)throws Exception{var b=HttpRequest.newBuilder(URI.create(url)).GET();if(token!=null)b.header("X-DGCar-Service-Token",token);return h.send(b.build(),HttpResponse.BodyHandlers.discarding()).statusCode();}
}
