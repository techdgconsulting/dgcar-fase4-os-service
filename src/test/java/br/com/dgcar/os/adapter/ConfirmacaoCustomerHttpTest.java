package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.application.AberturaOsService;
import java.net.URI;
import java.net.http.*;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

class ConfirmacaoCustomerHttpTest {
 @Test void exigeGestorEValidaEntradaAntesDoBanco()throws Exception{
  var db=new PGSimpleDataSource(){@Override public java.sql.Connection getConnection()throws SQLException{throw new SQLException("banco indisponível");}};
  var servico=new AberturaOsService(db,Duration.ofDays(7),(a,b,c)->true);var cred=new CredenciaisTeste();var http=HttpClient.newHttpClient();
  try(var api=ApiLocalOs.iniciar(servico,0,cred.autorizador())){
   String base="http://127.0.0.1:"+api.porta()+"/v1/ordens/confirmacoes-customer",gestor=cred.token("GESTOR",Instant.now()),atendente=cred.token("ATENDENTE",Instant.now());
   assertEquals(401,enviar(http,base,null,null,null));assertEquals(403,enviar(http,base,atendente,null,null));assertEquals(400,enviar(http,base+"?outro=1",gestor,null,null));assertEquals(503,enviar(http,base,gestor,null,null));
   String retentativa=base+"/"+UUID.randomUUID()+"/retentativa";assertEquals(403,enviar(http,retentativa,atendente,UUID.randomUUID().toString(),"{\"motivo\":\"revisado\"}"));assertEquals(400,enviar(http,retentativa,gestor,UUID.randomUUID().toString(),"{\"motivo\":\"\"}"));assertEquals(503,enviar(http,retentativa,gestor,UUID.randomUUID().toString(),"{\"motivo\":\"revisado\"}"));
   String auditoria=base+"/"+UUID.randomUUID()+"/retentativas";assertEquals(401,enviar(http,auditoria,null,null,null));assertEquals(403,enviar(http,auditoria,atendente,null,null));assertEquals(400,enviar(http,auditoria+"?apos=incorreto",gestor,null,null));assertEquals(503,enviar(http,auditoria,gestor,null,null));
   String reconciliacao="http://127.0.0.1:"+api.porta()+"/v1/ordens/reconciliacoes-abertura/"+UUID.randomUUID();String corpo="{\"clienteId\":1,\"veiculoId\":2,\"motivo\":\"verificado\"}";assertEquals(401,enviar(http,reconciliacao,null,UUID.randomUUID().toString(),corpo));assertEquals(403,enviar(http,reconciliacao,atendente,UUID.randomUUID().toString(),corpo));assertEquals(404,enviar(http,reconciliacao,gestor,UUID.randomUUID().toString(),corpo));
   assertEquals(401,enviar(http,reconciliacao,null,null,null));assertEquals(403,enviar(http,reconciliacao,atendente,null,null));assertEquals(503,enviar(http,reconciliacao,gestor,null,null));
   String retry=reconciliacao+"/retentativa",historico=reconciliacao+"/retentativas";assertEquals(403,enviar(http,retry,atendente,UUID.randomUUID().toString(),"{\"motivo\":\"corrigido\"}"));assertEquals(400,enviar(http,retry,gestor,UUID.randomUUID().toString(),"{\"motivo\":\"\"}"));assertEquals(503,enviar(http,retry,gestor,UUID.randomUUID().toString(),"{\"motivo\":\"corrigido\"}"));assertEquals(401,enviar(http,historico,null,null,null));assertEquals(400,enviar(http,historico+"?apos=invalido",gestor,null,null));assertEquals(503,enviar(http,historico,gestor,null,null));
  }
 }
 private static int enviar(HttpClient http,String url,String token,String chave,String corpo)throws Exception{var req=HttpRequest.newBuilder(URI.create(url));if(token!=null)req.header("Authorization",token);if(chave!=null)req.header("Idempotency-Key",chave);if(corpo==null)req.GET();else req.header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(corpo));return http.send(req.build(),HttpResponse.BodyHandlers.discarding()).statusCode();}
}
