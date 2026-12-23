package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.application.IniciarDiagnosticoService;
import br.com.dgcar.os.application.RetentarPrecosService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class RetentarPrecosServiceTest {
    @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
    private static final ObjectMapper JSON=new ObjectMapper();
    private record Cenario(UUID saga,UUID os,UUID consulta,UUID operacao,UUID diagnostico){}
    private PGSimpleDataSource banco(){var d=new PGSimpleDataSource();d.setURL(postgres.getJdbcUrl());d.setUser(postgres.getUsername());d.setPassword(postgres.getPassword());MigracoesOs.aplicar(d);return d;}
    @Test void novaConsultaMantemHistoricoEIgnoraRespostaAntiga()throws Exception{
        var db=banco();var cenario=preparar(db);var resposta=new RespostaPrecosRepository(db);
        var antiga=evento(cenario,UUID.randomUUID(),false);resposta.receber(antiga);
        var service=new RetentarPrecosService(db);UUID pedido=UUID.randomUUID();
        UUID nova=service.solicitar(pedido,cenario.saga(),cenario.os(),"mecanico-42","Preço cadastrado");
        assertEquals(nova,service.solicitar(pedido,cenario.saga(),cenario.os(),"mecanico-42","Preço cadastrado"));
        assertThrows(IllegalArgumentException.class,()->service.solicitar(pedido,cenario.saga(),cenario.os(),"outro","Preço cadastrado"));
        assertThrows(IllegalStateException.class,()->service.solicitar(UUID.randomUUID(),cenario.saga(),cenario.os(),"mecanico-42","Duplicada"));
        var tardia=evento(cenario,UUID.randomUUID(),true);resposta.receber(tardia);
        Cenario novo=consulta(db,cenario.saga(),cenario.os(),nova,cenario.diagnostico());
        assertNotEquals(cenario.operacao(),novo.operacao());assertNotEquals(cenario.consulta(),novo.consulta());
        resposta.receber(evento(novo,UUID.randomUUID(),true));
        assertEquals(nova,service.solicitar(pedido,cenario.saga(),cenario.os(),"mecanico-42","Preço cadastrado"));
        try(var c=db.getConnection();var q=c.prepareStatement("""
            SELECT s.etapa,d.resultado,
                (SELECT count(*) FROM os_outbox WHERE saga_id=s.id AND tipo='ConsultarPrecos'),
                (SELECT count(*) FROM os_outbox WHERE saga_id=s.id AND tipo='SolicitarOrcamento'),
                (SELECT count(*) FROM os_precos_recebidos p WHERE p.conteudo->>'sagaId'=s.id::text AND p.resultado='RECONCILIAR'),
                (SELECT count(*) FROM os_retentativas_precos WHERE saga_id=s.id AND responsavel='mecanico-42' AND motivo='Preço cadastrado'),
                (SELECT count(*) FROM os_historico WHERE saga_id=s.id AND acao='RETENTAR_PRECOS')
              FROM os_sagas s JOIN os_diagnosticos_recebidos d ON d.saga_id=s.id WHERE s.id=?
            """)){q.setObject(1,cenario.saga());try(var r=q.executeQuery()){
                assertTrue(r.next());assertEquals("APROVACAO",r.getString(1));assertEquals("ORCAMENTO_SOLICITADO",r.getString(2));
                assertEquals(2,r.getInt(3));assertEquals(1,r.getInt(4));assertEquals(1,r.getInt(5));assertEquals(1,r.getInt(6));assertEquals(1,r.getInt(7));
            }}
    }
    @Test void solicitacoesConcorrentesGeramUmaUnicaRetentativa()throws Exception{
        var db=banco();var cenario=preparar(db);new RespostaPrecosRepository(db).receber(evento(cenario,UUID.randomUUID(),false));
        var inicio=new CountDownLatch(1);var pool=Executors.newFixedThreadPool(2);var service=new RetentarPrecosService(db);
        try{
            var a=pool.submit(()->{inicio.await();try{service.solicitar(UUID.randomUUID(),cenario.saga(),cenario.os(),"a","Repetir");return true;}catch(IllegalStateException e){return false;}});
            var b=pool.submit(()->{inicio.await();try{service.solicitar(UUID.randomUUID(),cenario.saga(),cenario.os(),"b","Repetir");return true;}catch(IllegalStateException e){return false;}});
            inicio.countDown();assertNotEquals(a.get(),b.get());
        }finally{pool.shutdownNow();}
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*) FROM os_retentativas_precos WHERE saga_id=?")){q.setObject(1,cenario.saga());try(var r=q.executeQuery()){r.next();assertEquals(1,r.getInt(1));}}
    }
    private Cenario preparar(PGSimpleDataSource db)throws Exception{
        UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),msg=UUID.randomUUID(),diag=UUID.randomUUID();var sagas=new PostgresSagaRepository(db);sagas.criar(os,saga,Duration.ofDays(7), 1);new IniciarDiagnosticoService(sagas).iniciar(UUID.randomUUID(),saga,os,"teste");
        UUID causa,operacao;
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid FROM os_outbox WHERE saga_id=? AND tipo='SolicitarDiagnostico'")){q.setObject(1,saga);try(var r=q.executeQuery()){r.next();causa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);}}
        String json="""
            {"messageId":"%s","type":"DiagnosticoRegistrado","version":2,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"teste","causationId":"%s","sagaId":"%s","osId":"%s","payload":{"operationId":"%s","diagnosticoId":"%s","itens":[{"tipo":"PECA","referenciaId":1,"quantidade":2}]}}
            """.formatted(msg,causa,saga,os,operacao,diag);
        new RecebimentoDiagnosticoRepository(db).registrar(msg,saga,os,causa,operacao,json);
        UUID consulta;
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT solicitacao_precos_id FROM os_sagas WHERE id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){r.next();consulta=r.getObject(1,UUID.class);}}
        return consulta(db,saga,os,consulta,diag);
    }
    private Cenario consulta(PGSimpleDataSource db,UUID saga,UUID os,UUID consulta,UUID diagnostico)throws Exception{
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT (payload->>'operationId')::uuid FROM os_outbox WHERE id=?")){q.setObject(1,consulta);try(var r=q.executeQuery()){assertTrue(r.next());return new Cenario(saga,os,consulta,r.getObject(1,UUID.class),diagnostico);}}
    }
    private ObjectNode evento(Cenario c,UUID mensagem,boolean completo){
        var n=JSON.createObjectNode().put("messageId",mensagem.toString()).put("type","PrecosConsultados").put("version",2).put("occurredAt","2026-01-01T00:00:00Z").put("correlationId","teste").put("causationId",c.consulta().toString()).put("sagaId",c.saga().toString()).put("osId",c.os().toString());
        var p=n.putObject("payload").put("operationId",c.operacao().toString()).put("diagnosticoId",c.diagnostico().toString()).put("completo",completo);
        var disponiveis=p.putArray("itens");var faltantes=p.putArray("indisponiveis");var item=(completo?disponiveis:faltantes).addObject().put("tipo","PECA").put("referenciaId",1).put("quantidade",2);
        if(completo)item.put("descricao","Filtro").put("precoUnitario",20).put("versaoCatalogo",1);return n;
    }
}
