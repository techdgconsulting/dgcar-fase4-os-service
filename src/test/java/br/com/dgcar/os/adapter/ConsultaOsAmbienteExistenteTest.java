package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nimbusds.jose.*;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.*;
import java.net.URI;
import java.net.http.*;
import java.security.interfaces.RSAPrivateKey;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.postgresql.ds.PGSimpleDataSource;
import static org.junit.jupiter.api.Assertions.*;

/** Teste opt-in somente de leitura, contra banco de ensaio previamente disponível. */
@EnabledIfSystemProperty(named="dgcar.consulta.ambiente",matches="true")
class ConsultaOsAmbienteExistenteTest {
 @Test void consultaAutorizacaoTitularidadeEHistorico() throws Exception {
  var db=new PGSimpleDataSource();db.setURL(System.getenv("DGCAR_OS_JDBC"));db.setUser(System.getenv("DGCAR_OS_USER"));db.setPassword(System.getenv("DGCAR_OS_PASSWORD"));
  UUID os;long cliente;try(var c=db.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT id,cliente_id FROM os_ordens WHERE cliente_id IS NOT NULL ORDER BY id LIMIT 1")){assertTrue(r.next(),"O banco de ensaio precisa conter uma OS");os=r.getObject(1,UUID.class);cliente=r.getLong(2);}
  var cred=new CredenciaisTeste();var servico=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var http=HttpClient.newHttpClient();
  try(var api=ApiLocalOs.iniciar(servico,0,cred.autorizador())){
   String url="http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os;
   assertEquals(401,get(http,url,null).statusCode());
   assertEquals(403,get(http,url,cred.token("MECANICO",Instant.now())).statusCode());
   var statusMecanico=get(http,url+"/status",cred.token("MECANICO",Instant.now()));assertEquals(200,statusMecanico.statusCode());assertEquals(1,new ObjectMapper().readTree(statusMecanico.body()).size());
   assertEquals(200,get(http,url+"/status",cliente(cred,cliente)).statusCode());assertEquals(404,get(http,url+"/status",cliente(cred,cliente+1)).statusCode());
   assertEquals(404,get(http,url,cliente(cred,cliente+1)).statusCode());
   var consulta=get(http,url,cliente(cred,cliente));assertEquals(200,consulta.statusCode());var json=new ObjectMapper().readTree(consulta.body());
   assertEquals(os.toString(),json.path("osId").asText());assertEquals(cliente,json.path("clienteId").asLong());assertFalse(json.path("status").asText().isBlank());assertTrue(json.path("historico").isArray());
   assertEquals(200,get(http,url,cred.token("ATENDENTE",Instant.now())).statusCode());
   assertEquals(400,get(http,url+"?apos=-1",cred.token("ATENDENTE",Instant.now())).statusCode());
   var pagina=get(http,url+"?apos=0",cred.token("ATENDENTE",Instant.now()));assertEquals(200,pagina.statusCode());
   var eventos=new ObjectMapper().readTree(pagina.body()).path("historico");long anterior=0;
   for(var evento:eventos){assertTrue(evento.path("versao").asLong()>anterior);anterior=evento.path("versao").asLong();}
   assertEquals(404,get(http,"http://127.0.0.1:"+api.porta()+"/v1/ordens/"+UUID.randomUUID(),cliente(cred,cliente)).statusCode());
   String lista="http://127.0.0.1:"+api.porta()+"/v1/ordens", titular=cliente(cred,cliente);
   assertEquals(401,get(http,lista,null).statusCode());assertEquals(403,get(http,lista,cred.token("MECANICO",Instant.now())).statusCode());
   assertEquals(403,get(http,lista,cred.token("ATENDENTE",Instant.now())).statusCode());
   assertEquals(403,get(http,lista+"?clienteId="+(cliente+1),titular).statusCode());
   assertEquals(403,get(http,lista+"?status=ENTREGUE",titular).statusCode());
   var listaCliente=get(http,lista,titular);assertEquals(200,listaCliente.statusCode());var itens=new ObjectMapper().readTree(listaCliente.body()).path("ordens");assertFalse(itens.isEmpty());
   for(var item:itens)assertEquals(cliente,item.path("clienteId").asLong());
   assertEquals(200,get(http,lista+"?clienteId="+cliente,cred.token("ATENDENTE",Instant.now())).statusCode());
   var gestor=cred.token("GESTOR",Instant.now());var porStatus=get(http,lista+"?status=ENTREGUE",gestor);assertEquals(200,porStatus.statusCode());
   for(var item:new ObjectMapper().readTree(porStatus.body()).path("ordens"))assertEquals("ENTREGUE",item.path("status").asText());
   assertEquals(400,get(http,lista+"?status=INVALIDO",gestor).statusCode());assertEquals(400,get(http,lista+"?apos=invalid",gestor).statusCode());
   String fila=lista+"/fila";assertEquals(401,get(http,fila,null).statusCode());assertEquals(403,get(http,fila,titular).statusCode());
   var filaMecanico=get(http,fila,cred.token("MECANICO",Instant.now()));assertEquals(200,filaMecanico.statusCode());
   var prioridades=java.util.Map.of("EM_EXECUCAO",1,"AGUARDANDO_APROVACAO",2,"AGUARDANDO_PECAS",3,"EM_DIAGNOSTICO",4,"RECEBIDA",5);
   int anteriorFila=0;for(var item:new ObjectMapper().readTree(filaMecanico.body()).path("ordens")){var prioridade=prioridades.get(item.path("status").asText());assertNotNull(prioridade);assertTrue(prioridade>=anteriorFila);anteriorFila=prioridade;}
   assertEquals(200,get(http,fila+"?pagina=1",gestor).statusCode());assertEquals(400,get(http,fila+"?pagina=-1",gestor).statusCode());
   String metricas=lista+"/metricas/tempo-medio";assertEquals(401,get(http,metricas,null).statusCode());assertEquals(403,get(http,metricas,titular).statusCode());
   String individual=url+"/metricas";assertEquals(401,get(http,individual,null).statusCode());assertEquals(403,get(http,individual,titular).statusCode());
   var medida=get(http,individual,gestor);assertEquals(200,medida.statusCode());var detalhe=new ObjectMapper().readTree(medida.body());assertEquals(os.toString(),detalhe.path("osId").asText());
   if(!detalhe.path("dataConclusao").isNull())assertEquals(Duration.between(Instant.parse(detalhe.path("dataCriacao").asText()),Instant.parse(detalhe.path("dataConclusao").asText())).toMinutes(),detalhe.path("tempoExecucaoMinutos").asLong());
   assertEquals(404,get(http,lista+"/"+UUID.randomUUID()+"/metricas",gestor).statusCode());assertEquals(400,get(http,individual+"?x=1",gestor).statusCode());
   var media=get(http,metricas,gestor);assertEquals(200,media.statusCode());var dados=new ObjectMapper().readTree(media.body());assertTrue(dados.path("ordensEntregues").asLong()>=dados.path("ordensComConclusao").asLong());assertTrue(dados.has("tempoMedioExecucaoMinutos"));assertEquals(400,get(http,metricas+"?x=1",gestor).statusCode());
   try(var c=db.getConnection();var q=c.createStatement();var rows=q.executeQuery("SELECT o.id,h.acao,h.registrado_em FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id JOIN os_historico h ON h.saga_id=s.id WHERE o.status='ENTREGUE' AND h.acao='CRIACAO' UNION ALL SELECT o.id,'ENTREGUE',e.entregue_em FROM os_ordens o JOIN os_entregas e ON e.os_id=o.id WHERE o.status='ENTREGUE' ORDER BY 3")){
    var tempos=new java.util.HashMap<UUID,java.util.Map<String,Instant>>();while(rows.next())tempos.computeIfAbsent(rows.getObject(1,UUID.class),k->new java.util.HashMap<>()).putIfAbsent(rows.getString(2),rows.getTimestamp(3).toInstant());
    long soma=0,quantidade=0;for(var t:tempos.values())if(t.containsKey("CRIACAO")&&t.containsKey("ENTREGUE")){soma+=Duration.between(t.get("CRIACAO"),t.get("ENTREGUE")).toMinutes();quantidade++;}
    assertEquals(quantidade,dados.path("ordensComEntrega").asLong());if(quantidade>0)assertEquals(Math.round((double)soma/quantidade),dados.path("tempoMedioAtendimentoMinutos").asLong());
   }
  }
 }
 private static HttpResponse<String> get(HttpClient http,String url,String token)throws Exception{var q=HttpRequest.newBuilder(URI.create(url)).GET();if(token!=null)q.header("Authorization",token);return http.send(q.build(),HttpResponse.BodyHandlers.ofString());}
 private static String cliente(CredenciaisTeste cred,long id)throws Exception{
  Instant now=Instant.now();var c=new JWTClaimsSet.Builder().issuer(CredenciaisTeste.ISS).audience(CredenciaisTeste.AUD).subject(UUID.randomUUID().toString()).jwtID(UUID.randomUUID().toString()).issueTime(Date.from(now)).notBeforeTime(Date.from(now)).expirationTime(Date.from(now.plusSeconds(300))).claim("perfil","CLIENTE").claim("clienteId",id).build();
  var jwt=new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).type(new JOSEObjectType("at+jwt")).keyID(CredenciaisTeste.KID).build(),c);jwt.sign(new RSASSASigner((RSAPrivateKey)cred.par.getPrivate()));return "Bearer "+jwt.serialize();
 }
}
