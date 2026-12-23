package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class MetricasEntregaTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void entregaRegistradaEntraNasMetricasIndividuaisEMedias()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var service=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var entrega=new EntregaOsRepository(db);
  var cred=new CredenciaisTeste();var http=HttpClient.newHttpClient();String gestor=cred.token("GESTOR",Instant.now());try(var api=ApiLocalOs.iniciar(service,0,cred.autorizador())){var pedido=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/metricas/tempo-medio")).header("Authorization",gestor).GET().build();var vazio=new ObjectMapper().readTree(http.send(pedido,HttpResponse.BodyHandlers.ofString()).body());assertEquals("sem dados",vazio.path("tempoMedioExecucao").asText());assertEquals("sem dados",vazio.path("tempoMedioAtendimento").asText());}
  var a=service.abrir(UUID.randomUUID(),1,2);var b=service.abrir(UUID.randomUUID(),1,3);var aguardando=service.abrir(UUID.randomUUID(),1,4);
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("UPDATE os_historico SET registrado_em=clock_timestamp()-interval '125 minutes' WHERE saga_id=? AND versao=0")){q.setObject(1,a.sagaId());q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_historico SET registrado_em=clock_timestamp()-interval '65 minutes' WHERE saga_id=? AND versao=0")){q.setObject(1,b.sagaId());q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa,registrado_em) VALUES (?,1,'ExecucaoConcluida','AGUARDANDO_PAGAMENTO','PAGAMENTO',clock_timestamp()-interval '30 minutes')")){q.setObject(1,a.sagaId());q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='AGUARDANDO_RETIRADA',versao=CASE WHEN id=? THEN 1 ELSE 0 END WHERE id IN (?,?)")){q.setObject(1,a.sagaId());q.setObject(2,a.sagaId());q.setObject(3,b.sagaId());q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_RETIRADA' WHERE id IN (?,?)")){q.setObject(1,a.osId());q.setObject(2,b.osId());q.executeUpdate();}
  }
  assertTrue(entrega.entregar(a.osId(),UUID.randomUUID(),UUID.randomUUID()));assertTrue(entrega.entregar(b.osId(),UUID.randomUUID(),UUID.randomUUID()));
  var ma=service.metricas(a.osId());var mb=service.metricas(b.osId());var pendente=service.metricas(aguardando.osId());
  assertEquals(entrega.consultar(a.osId()).entregueEm(),ma.entrega());assertEquals(entrega.consultar(b.osId()).entregueEm(),mb.entrega());assertNull(pendente.entrega());assertNull(pendente.atendimentoMinutos());
  assertEquals(Duration.between(ma.criacao(),ma.entrega()).toMinutes(),ma.atendimentoMinutos());assertNull(mb.execucaoMinutos());
  var media=service.medias();assertEquals(2,media.ordensEntregues());assertEquals(2,media.comEntrega());assertEquals(1,media.comConclusao());assertEquals(Math.round((ma.atendimentoMinutos()+mb.atendimentoMinutos())/2.0),media.atendimentoMinutos());assertEquals(ma.execucaoMinutos(),media.execucaoMinutos());
  try(var api=ApiLocalOs.iniciar(service,0,cred.autorizador())){String base="http://127.0.0.1:"+api.porta()+"/v1/ordens/";var individual=HttpRequest.newBuilder(URI.create(base+a.osId()+"/metricas")).header("Authorization",gestor).GET().build();var resp=http.send(individual,HttpResponse.BodyHandlers.ofString());assertEquals(200,resp.statusCode());var json=new ObjectMapper().readTree(resp.body());assertEquals(ma.entrega(),Instant.parse(json.path("dataEntrega").asText()));assertEquals(ma.conclusao(),Instant.parse(json.path("dataFinalizacao").asText()));assertEquals(ma.atendimentoMinutos(),json.path("tempoAtendimentoMinutos").asLong());assertEquals("2h 5min",json.path("tempoAtendimento").asText());assertEquals("1h 35min",json.path("tempoExecucao").asText());var medias=HttpRequest.newBuilder(URI.create(base+"metricas/tempo-medio")).header("Authorization",gestor).GET().build();var resultado=http.send(medias,HttpResponse.BodyHandlers.ofString());assertEquals(200,resultado.statusCode());var resumo=new ObjectMapper().readTree(resultado.body());assertEquals(2,resumo.path("ordensComEntrega").asInt());assertEquals(media.atendimentoMinutos(),resumo.path("tempoMedioAtendimentoMinutos").asLong());assertEquals("1h 35min",resumo.path("tempoMedioAtendimento").asText());assertEquals("1h 35min",resumo.path("tempoMedioExecucao").asText());var pend=HttpRequest.newBuilder(URI.create(base+aguardando.osId()+"/metricas")).header("Authorization",gestor).GET().build();var pendJson=new ObjectMapper().readTree(http.send(pend,HttpResponse.BodyHandlers.ofString()).body());assertTrue(pendJson.path("tempoAtendimento").isNull());assertTrue(pendJson.path("tempoExecucao").isNull());}
 }
 @Test void formataTemposComoAFase3(){assertEquals("0min",ApiLocalOs.formatarDuracao(0));assertEquals("0min",ApiLocalOs.formatarDuracao(-1));assertEquals("59min",ApiLocalOs.formatarDuracao(59));assertEquals("1h",ApiLocalOs.formatarDuracao(60));assertEquals("1d 1h 1min",ApiLocalOs.formatarDuracao(1501));}
}
