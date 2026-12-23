package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class FilaCompletaOsTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void filaCompletaPreservaPrioridadeEPermitePaginacao()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  try(var c=db.getConnection();var s=c.createStatement()){
   s.execute("""
    WITH ordens AS (
      INSERT INTO os_ordens(id,status,cliente_id,veiculo_id)
      SELECT gen_random_uuid(),CASE n WHEN 1 THEN 'EM_EXECUCAO' WHEN 2 THEN 'AGUARDANDO_APROVACAO' WHEN 3 THEN 'AGUARDANDO_PECAS' WHEN 4 THEN 'EM_DIAGNOSTICO' WHEN 106 THEN 'ENTREGUE' ELSE 'RECEBIDA' END,1,1
      FROM generate_series(1,106) n RETURNING id,status
    ), sagas AS (
      INSERT INTO os_sagas(id,ordem_id,etapa,prazo_estoque,complemento)
      SELECT gen_random_uuid(),id,'RECEBIDA','P7D',false FROM ordens RETURNING id,ordem_id
    ) INSERT INTO os_historico(saga_id,versao,acao,status,etapa)
      SELECT sagas.id,0,'ABERTURA',ordens.status,'RECEBIDA' FROM sagas JOIN ordens ON ordens.id=sagas.ordem_id
    """);
  }
  var cred=new CredenciaisTeste();var service=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var http=HttpClient.newHttpClient();var json=new ObjectMapper();
  try(var api=ApiLocalOs.iniciar(service,0,cred.autorizador())){
   String url="http://127.0.0.1:"+api.porta()+"/v1/ordens/fila";String mecanico=cred.token("MECANICO",Instant.now()),cliente=cred.token("CLIENTE",Instant.now());
   var completa=json.readTree(get(http,url,mecanico).body());assertEquals(105,completa.path("ordens").size());assertTrue(completa.path("pagina").isNull());assertFalse(completa.path("haMais").asBoolean());
   assertEquals("EM_EXECUCAO",completa.path("ordens").get(0).path("status").asText());assertEquals("AGUARDANDO_APROVACAO",completa.path("ordens").get(1).path("status").asText());assertEquals("AGUARDANDO_PECAS",completa.path("ordens").get(2).path("status").asText());assertEquals("EM_DIAGNOSTICO",completa.path("ordens").get(3).path("status").asText());
   var primeira=json.readTree(get(http,url+"?pagina=0",mecanico).body());var segunda=json.readTree(get(http,url+"?pagina=1",mecanico).body());assertEquals(100,primeira.path("ordens").size());assertTrue(primeira.path("haMais").asBoolean());assertEquals(5,segunda.path("ordens").size());assertFalse(segunda.path("haMais").asBoolean());
   var ids=new ArrayList<String>();primeira.path("ordens").forEach(x->ids.add(x.path("osId").asText()));segunda.path("ordens").forEach(x->ids.add(x.path("osId").asText()));for(int i=0;i<ids.size();i++)assertEquals(completa.path("ordens").get(i).path("osId").asText(),ids.get(i));
   assertEquals(403,get(http,url,cliente).statusCode());assertEquals(400,get(http,url+"?pagina=-1",mecanico).statusCode());
  }
 }
 private static HttpResponse<String> get(HttpClient http,String url,String token)throws Exception{return http.send(HttpRequest.newBuilder(URI.create(url)).header("Authorization",token).GET().build(),HttpResponse.BodyHandlers.ofString());}
}
