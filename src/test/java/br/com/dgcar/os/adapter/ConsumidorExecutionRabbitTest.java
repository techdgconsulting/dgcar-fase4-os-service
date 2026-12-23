package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.application.IniciarDiagnosticoService;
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
class ConsumidorExecutionRabbitTest {
    @Container static final PostgreSQLContainer<?> db=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
    @Test void guardaDiagnosticoSemInventarPrecoEReconciliacaoAntiga()throws Exception{
        var ds=new PGSimpleDataSource();ds.setURL(db.getJdbcUrl());ds.setUser(db.getUsername());ds.setPassword(db.getPassword());MigracoesOs.aplicar(ds);
        UUID saga=UUID.randomUUID(),os=UUID.randomUUID();var repo=new PostgresSagaRepository(ds);repo.criar(os,saga,Duration.ofDays(7), 1);new IniciarDiagnosticoService(repo).iniciar(UUID.randomUUID(),saga,os,"c");
        UUID causa,operacao;try(var c=ds.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid FROM os_outbox WHERE tipo='SolicitarDiagnostico' AND saga_id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());causa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);}}
        var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");
        var consumidor=new ConsumidorExecutionRabbit(factory,new RecebimentoDiagnosticoRepository(ds),5000);
        try(var c=factory.newConnection();var canal=c.createChannel()){
            ConsumidorExecutionRabbit.declarar(canal);String evento=evento(UUID.randomUUID(),saga,os,causa,operacao);
            enviar(canal,evento);enviar(canal,evento);assertTrue(consumidor.consumirUm());assertTrue(consumidor.consumirUm());
            enviar(canal,evento(UUID.randomUUID(),saga,os,UUID.randomUUID(),operacao));assertTrue(consumidor.consumirUm());
            try(var dbconn=ds.getConnection();var q=dbconn.prepareStatement("SELECT (SELECT count(*) FROM os_diagnosticos_recebidos WHERE resultado='AGUARDANDO_PRECOS' AND saga_id=?),(SELECT count(*) FROM os_diagnosticos_recebidos WHERE resultado='RECONCILIAR' AND saga_id=?),(SELECT count(*) FROM os_outbox WHERE tipo='SolicitarOrcamento' AND saga_id=?),etapa FROM os_sagas WHERE id=?")){q.setObject(1,saga);q.setObject(2,saga);q.setObject(3,saga);q.setObject(4,saga);try(var r=q.executeQuery()){
                assertTrue(r.next());assertEquals(1,r.getInt(1));assertEquals(1,r.getInt(2));assertEquals(0,r.getInt(3));assertEquals("DIAGNOSTICO",r.getString(4));
            }}
        }
    }
    @Test void recebeDiagnosticoSemNovosItensPeloRabbit()throws Exception{
        var ds=new PGSimpleDataSource();ds.setURL(db.getJdbcUrl());ds.setUser(db.getUsername());ds.setPassword(db.getPassword());MigracoesOs.aplicar(ds);
        var abertura=new br.com.dgcar.os.application.AberturaOsService(ds,Duration.ofDays(7),(cliente,veiculo,auth)->true);
        var resultado=abertura.abrir(UUID.randomUUID(),1,2,null,null,null,java.util.List.of(new br.com.dgcar.os.application.AberturaOsService.ItemInicial("PECA",8,3)));abertura.iniciarDiagnostico(UUID.randomUUID(),resultado.osId(),UUID.randomUUID());
        UUID causa,operacao;
        try(var c=ds.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid FROM os_outbox WHERE saga_id=? AND tipo='SolicitarDiagnostico'")){q.setObject(1,resultado.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());causa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);}}
        var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");
        var consumidor=new ConsumidorExecutionRabbit(factory,new RecebimentoDiagnosticoRepository(ds),5000);
        String mensagem=evento(UUID.randomUUID(),resultado.sagaId(),resultado.osId(),causa,operacao).replace("[{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":2}]","[]");
        try(var c=factory.newConnection();var canal=c.createChannel()){ConsumidorExecutionRabbit.declarar(canal);enviar(canal,mensagem);assertTrue(consumidor.consumirUm());}
        try(var c=ds.getConnection();var q=c.prepareStatement("SELECT d.resultado,(SELECT payload->'itens' FROM os_outbox WHERE saga_id=d.saga_id AND tipo='ConsultarPrecos') FROM os_diagnosticos_recebidos d WHERE saga_id=?")){q.setObject(1,resultado.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("AGUARDANDO_PRECOS",r.getString(1));var itens=new com.fasterxml.jackson.databind.ObjectMapper().readTree(r.getString(2));assertEquals(8,itens.get(0).path("referenciaId").asLong());assertEquals(3,itens.get(0).path("quantidade").asInt());}}
    }
    private static String evento(UUID mensagem,UUID saga,UUID os,UUID causa,UUID operacao){return """
        {"messageId":"%s","type":"DiagnosticoRegistrado","version":2,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","causationId":"%s","sagaId":"%s","osId":"%s","payload":{"operationId":"%s","diagnosticoId":"%s","itens":[{"tipo":"PECA","referenciaId":1,"quantidade":2}]}}
        """.formatted(mensagem,causa,saga,os,operacao,UUID.randomUUID());}
    private static void enviar(com.rabbitmq.client.Channel c,String corpo)throws Exception{c.basicPublish(ConsumidorExecutionRabbit.EXCHANGE,ConsumidorExecutionRabbit.ROTA,null,corpo.getBytes(StandardCharsets.UTF_8));}
}
