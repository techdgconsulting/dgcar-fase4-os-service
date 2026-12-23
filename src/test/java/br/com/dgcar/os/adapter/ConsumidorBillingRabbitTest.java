package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.application.AprovacaoOrcamentoService;
import br.com.dgcar.os.application.SolicitacaoOrcamentoService;
import com.rabbitmq.client.ConnectionFactory;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class ConsumidorBillingRabbitTest {
    @Container static final PostgreSQLContainer<?> db=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
    @Test void aprovaUmaVezEEncaminhaAprovacaoDivergenteParaFalhas() throws Exception {
        var ds=new PGSimpleDataSource();ds.setURL(db.getJdbcUrl());ds.setUser(db.getUsername());ds.setPassword(db.getPassword());MigracoesOs.aplicar(ds);
        var repo=new PostgresSagaRepository(ds);UUID os=UUID.randomUUID(),saga=UUID.randomUUID();repo.criar(os,saga,Duration.ofDays(7), 1);
        repo.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
        new SolicitacaoOrcamentoService(repo).solicitar(new SolicitacaoOrcamentoService.Diagnostico(UUID.randomUUID(),saga,os,UUID.randomUUID(),1,"teste",java.util.List.of(new SolicitacaoOrcamentoService.Item(SolicitacaoOrcamentoService.Tipo.PECA,1,"Filtro",2,new java.math.BigDecimal("20.00")))));
        UUID causa;try(var con=ds.getConnection();var q=con.createStatement();var r=q.executeQuery("SELECT id FROM os_outbox WHERE tipo='SolicitarOrcamento'")){assertTrue(r.next());causa=r.getObject(1,UUID.class);}
        var f=new ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");
        var consumidor=new ConsumidorBillingRabbit(f,new AprovacaoOrcamentoService(repo),repo,5000);
        try(var c=f.newConnection();var canal=c.createChannel()){
            ConsumidorBillingRabbit.declarar(canal);
            canal.confirmSelect();
            String gerado=evento(UUID.randomUUID(),saga,os,100).replace("OrcamentoAprovado","OrcamentoGerado").replace("\"type\":", "\"causationId\":\""+causa+"\",\"type\":");
            enviar(canal,gerado.replace(causa.toString(),UUID.randomUUID().toString()));assertTrue(consumidor.consumirUm());assertNotNull(canal.basicGet(ConsumidorBillingRabbit.FALHAS,true));
            enviar(canal,gerado);enviar(canal,gerado);assertTrue(consumidor.consumirUm());assertTrue(consumidor.consumirUm());
            String antiga=evento(UUID.randomUUID(),saga,os,99);enviar(canal,antiga);assertTrue(consumidor.consumirUm());assertNotNull(canal.basicGet(ConsumidorBillingRabbit.FALHAS,true));
            String mensagem=evento(UUID.randomUUID(),saga,os,100);enviar(canal,mensagem);enviar(canal,mensagem);assertTrue(consumidor.consumirUm());assertTrue(consumidor.consumirUm());
            try(var con=ds.getConnection();var q=con.createStatement();var r=q.executeQuery("SELECT etapa,(SELECT count(*) FROM os_outbox),(SELECT count(*) FROM os_inbox_aprovacoes) FROM os_sagas")){
                assertTrue(r.next());assertEquals("RESERVA",r.getString(1));assertEquals(4,r.getInt(2));assertEquals(1,r.getInt(3));
            }
            enviar(canal,"{}");assertTrue(consumidor.consumirUm());assertNotNull(canal.basicGet(ConsumidorBillingRabbit.FALHAS,true));
            UUID os2=UUID.randomUUID(),saga2=UUID.randomUUID();repo.criar(os2,saga2,Duration.ofDays(7), 1);
            repo.executar(saga2,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
            repo.executar(saga2,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});repo.registrarOrcamentoEsperado(saga2,os2,200,1);
            String recusa=evento(UUID.randomUUID(),saga2,os2,200).replace("OrcamentoAprovado","OrcamentoRecusado");enviar(canal,recusa);enviar(canal,recusa);
            assertTrue(consumidor.consumirUm());assertTrue(consumidor.consumirUm());
            try(var con=ds.getConnection();var q=con.prepareStatement("SELECT etapa,(SELECT count(*) FROM os_outbox WHERE saga_id=?),(SELECT count(*) FROM os_historico WHERE saga_id=? AND acao='ORCAMENTO_RECUSADO') FROM os_sagas WHERE id=?")){
                q.setObject(1,saga2);q.setObject(2,saga2);q.setObject(3,saga2);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("DECISAO_OPERACIONAL",r.getString(1));assertEquals(0,r.getInt(2));assertEquals(1,r.getInt(3));}
            }
        }
    }
    private static String evento(UUID msg,UUID saga,UUID os,int orcamento){return """
        {"messageId":"%s","type":"OrcamentoAprovado","version":2,"occurredAt":"2026-01-01T00:00:00Z",
         "correlationId":"teste","sagaId":"%s","osId":"%s","payload":{"orcamentoId":%d,"orcamentoVersao":1,"itens":[{"pecaId":1,"quantidade":2}]}}
        """.formatted(msg,saga,os,orcamento);}
    private static void enviar(com.rabbitmq.client.Channel c,String s)throws Exception{c.basicPublish(ConsumidorBillingRabbit.EXCHANGE,ConsumidorBillingRabbit.ROTA,null,s.getBytes(StandardCharsets.UTF_8));c.waitForConfirmsOrDie(5000);}
}
