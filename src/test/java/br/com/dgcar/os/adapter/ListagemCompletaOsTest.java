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
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class ListagemCompletaOsTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void listaCompletaFiltradaEPaginacaoExplicita()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  try(var c=db.getConnection();var s=c.createStatement()){
   s.execute("INSERT INTO os_ordens(id,status,cliente_id,veiculo_id) SELECT gen_random_uuid(),'RECEBIDA',1,1 FROM generate_series(1,105)");
   s.execute("INSERT INTO os_ordens(id,status,cliente_id,veiculo_id) VALUES(gen_random_uuid(),'EM_EXECUCAO',2,2)");
  }
  var cred=new CredenciaisTeste();var service=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var http=HttpClient.newHttpClient();var json=new ObjectMapper();
  try(var api=ApiLocalOs.iniciar(service,0,cred.autorizador())){
   String base="http://127.0.0.1:"+api.porta()+"/v1/ordens";String cliente=cred.token("CLIENTE",Instant.now()),gestor=cred.token("GESTOR",Instant.now());
   var completa=json.readTree(get(http,base,cliente).body());assertEquals(105,completa.path("ordens").size());assertFalse(completa.path("haMais").asBoolean());
   var filtrada=json.readTree(get(http,base+"?status=EM_EXECUCAO",gestor).body());assertEquals(1,filtrada.path("ordens").size());assertEquals(2,filtrada.path("ordens").get(0).path("clienteId").asInt());
   var primeira=json.readTree(get(http,base+"?paginado=true",cliente).body());assertEquals(100,primeira.path("ordens").size());assertTrue(primeira.path("haMais").asBoolean());
   String ultimo=primeira.path("ordens").get(99).path("osId").asText();var segunda=json.readTree(get(http,base+"?apos="+ultimo,cliente).body());assertEquals(5,segunda.path("ordens").size());assertFalse(segunda.path("haMais").asBoolean());
   assertEquals(403,get(http,base+"?clienteId=2",cliente).statusCode());assertEquals(400,get(http,base+"?paginado=false",gestor).statusCode());
  }
 }
 private static HttpResponse<String> get(HttpClient client,String uri,String token)throws Exception{return client.send(HttpRequest.newBuilder(URI.create(uri)).header("Authorization",token).GET().build(),HttpResponse.BodyHandlers.ofString());}
}
