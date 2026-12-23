package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class InicioDiagnosticoManualTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void recebeItensEIniciaUmaUnicaVez()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var servico=new AberturaOsService(db,Duration.ofDays(7),(a,b,c)->true);var os=servico.abrir(UUID.randomUUID(),1,2);UUID chave=UUID.randomUUID(),operador=UUID.randomUUID();
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT o.status,s.etapa,(SELECT count(*) FROM os_outbox b WHERE b.saga_id=s.id AND b.tipo='SolicitarDiagnostico') FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id WHERE o.id=?")){q.setObject(1,os.osId());try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("RECEBIDA",r.getString(1));assertEquals("RECEBIDA",r.getString(2));assertEquals(0,r.getInt(3));}}
  var itens=List.of(new AberturaOsService.ItemInicial("PECA",8,2));UUID chaveItens=UUID.randomUUID();assertTrue(servico.adicionarItensDiagnostico(chaveItens,os.osId(),itens,l->List.of(new AberturaOsService.PrecoInicial("PECA",8,2,"Peça",new java.math.BigDecimal("12"),1))));
  try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox ADD CONSTRAINT falha_inicio_manual CHECK (tipo <> 'SolicitarDiagnostico') NOT VALID");}
  try{assertThrows(java.sql.SQLException.class,()->servico.iniciarDiagnostico(chave,os.osId(),operador));}finally{try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox DROP CONSTRAINT falha_inicio_manual");}}
  assertTrue(servico.iniciarDiagnostico(chave,os.osId(),operador));assertFalse(servico.iniciarDiagnostico(chave,os.osId(),operador));assertThrows(IllegalStateException.class,()->servico.iniciarDiagnostico(chave,os.osId(),UUID.randomUUID()));assertThrows(IllegalStateException.class,()->servico.iniciarDiagnostico(UUID.randomUUID(),os.osId(),operador));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT o.status,s.etapa,(SELECT count(*) FROM os_outbox b WHERE b.saga_id=s.id AND b.tipo='SolicitarDiagnostico' AND (b.payload->>'permiteSemItens')::boolean),(SELECT count(*) FROM os_itens_antes_diagnostico i WHERE i.ordem_id=o.id AND i.orcamento_versao=1),(SELECT count(*) FROM os_outbox b WHERE b.saga_id=s.id AND b.tipo='SolicitarNotificacao') FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id WHERE o.id=?")){q.setObject(1,os.osId());try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("EM_DIAGNOSTICO",r.getString(1));assertEquals("DIAGNOSTICO",r.getString(2));assertEquals(1,r.getInt(3));assertEquals(1,r.getInt(4));assertEquals(2,r.getInt(5));}}
 }
 @Test void apiExigeMecanicoOuGestor()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);var servico=new AberturaOsService(db,Duration.ofDays(7),(a,b,c)->true);var os=servico.abrir(UUID.randomUUID(),1,2);var cred=new CredenciaisTeste();var http=java.net.http.HttpClient.newHttpClient();
  try(var api=ApiLocalOs.iniciar(servico,0,cred.autorizador())){var uri=java.net.URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os.osId()+"/iniciar-diagnostico");String chave=UUID.randomUUID().toString();
   var anon=java.net.http.HttpRequest.newBuilder(uri).header("Idempotency-Key",chave).method("PATCH",java.net.http.HttpRequest.BodyPublishers.noBody()).build();assertEquals(401,http.send(anon,java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode());
   var atendente=java.net.http.HttpRequest.newBuilder(uri).header("Authorization",cred.token("ATENDENTE",java.time.Instant.now())).header("Idempotency-Key",chave).method("PATCH",java.net.http.HttpRequest.BodyPublishers.noBody()).build();assertEquals(403,http.send(atendente,java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode());
   String token=cred.token("MECANICO",java.time.Instant.now(),"mecanico.teste");var mecanico=java.net.http.HttpRequest.newBuilder(uri).header("Authorization",token).header("Idempotency-Key",chave).method("PATCH",java.net.http.HttpRequest.BodyPublishers.noBody()).build();assertEquals(202,http.send(mecanico,java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(200,http.send(mecanico,java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode());
   assertEquals("mecanico.teste",servico.consultarResponsavelDiagnostico(os.osId()));var status=java.net.http.HttpRequest.newBuilder(java.net.URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/numero/"+os.numero()+"/status")).header("Authorization",token).GET().build();var resposta=http.send(status,java.net.http.HttpResponse.BodyHandlers.ofString());assertEquals(200,resposta.statusCode());var dados=new com.fasterxml.jackson.databind.ObjectMapper().readTree(resposta.body());assertEquals("mecanico.teste",dados.path("mecanicoNome").asText());assertTrue(dados.path("responsavelDisponivel").asBoolean());
  }
  try(var api=ApiLocalOs.iniciar(servico,0,cred.autorizador(),null,null,null,"http://127.0.0.1:8084","http://127.0.0.1:8086","127.0.0.1",id->"Outro mecânico")){var status=java.net.http.HttpRequest.newBuilder(java.net.URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/numero/"+os.numero()+"/status")).header("Authorization",cred.token("GESTOR",java.time.Instant.now())).GET().build();assertEquals("Outro mecânico",new com.fasterxml.jackson.databind.ObjectMapper().readTree(http.send(status,java.net.http.HttpResponse.BodyHandlers.ofString()).body()).path("mecanicoNome").asText());}
  try(var api=ApiLocalOs.iniciar(servico,0,cred.autorizador(),null,null,null,"http://127.0.0.1:8084","http://127.0.0.1:8086","127.0.0.1",id->{throw new java.io.IOException("Execution indisponível");})){var status=java.net.http.HttpRequest.newBuilder(java.net.URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/numero/"+os.numero()+"/status")).header("Authorization",cred.token("GESTOR",java.time.Instant.now())).GET().build();var dados=new com.fasterxml.jackson.databind.ObjectMapper().readTree(http.send(status,java.net.http.HttpResponse.BodyHandlers.ofString()).body());assertEquals("mecanico.teste",dados.path("mecanicoNome").asText());assertTrue(dados.path("responsavelDisponivel").asBoolean());}
 }
}
