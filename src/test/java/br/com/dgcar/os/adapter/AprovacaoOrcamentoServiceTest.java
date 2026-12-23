package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.application.AprovacaoOrcamentoService;
import br.com.dgcar.os.application.SolicitacaoOrcamentoService;
import br.com.dgcar.os.application.IniciarDiagnosticoService;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class AprovacaoOrcamentoServiceTest {
    @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
    @BeforeEach void limpar() throws Exception {
        var ds=new PGSimpleDataSource(); ds.setURL(postgres.getJdbcUrl()); ds.setUser(postgres.getUsername()); ds.setPassword(postgres.getPassword());
        try(var c=ds.getConnection();var s=c.createStatement()) { s.execute("DROP SCHEMA public CASCADE");s.execute("CREATE SCHEMA public"); }
    }
    @Test void aprovaUmaVezEReverteFalha() throws Exception {
        var ds=new PGSimpleDataSource(); ds.setURL(postgres.getJdbcUrl()); ds.setUser(postgres.getUsername()); ds.setPassword(postgres.getPassword()); MigracoesOs.aplicar(ds);
        var repo=new PostgresSagaRepository(ds); var service=new AprovacaoOrcamentoService(repo);
        var os=UUID.randomUUID(); var saga=UUID.randomUUID(); var mensagem=UUID.randomUUID();
        repo.criar(os,saga,Duration.ofDays(7), 1);
        repo.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
        repo.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});
        repo.registrarOrcamentoEsperado(saga,os,100,1);
        var antigo=new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),saga,os,99,1,"correlacao",List.of());
        assertThrows(IllegalStateException.class,()->service.aprovar(antigo));
        var a=new AprovacaoOrcamentoService.Aprovacao(mensagem,saga,os,100,1,"correlacao",List.of(new AprovacaoOrcamentoService.Item(1,2)));
        try(var c=ds.getConnection(); var q=c.createStatement()) { q.execute("ALTER TABLE os_outbox ADD CONSTRAINT falha CHECK (tipo <> 'SolicitarReservaPecas')"); }
        assertThrows(java.sql.SQLException.class,()->service.aprovar(a));
        try(var c=ds.getConnection(); var q=c.createStatement(); var r=q.executeQuery("SELECT (SELECT count(*) FROM os_inbox_aprovacoes),etapa FROM os_sagas")) { assertTrue(r.next()); assertEquals(0,r.getInt(1)); assertEquals("APROVACAO",r.getString(2)); }
        try(var c=ds.getConnection(); var q=c.createStatement()) { q.execute("ALTER TABLE os_outbox DROP CONSTRAINT falha"); }
        assertTrue(service.aprovar(a)); assertFalse(service.aprovar(a));
        try(var c=ds.getConnection();var q=c.prepareStatement("SELECT orcamento_id,orcamento_versao,mensagem_id,itens->0->>'quantidade' FROM os_orcamentos_aprovados WHERE saga_id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(100,r.getLong(1));assertEquals(1,r.getInt(2));assertEquals(mensagem,r.getObject(3,UUID.class));assertEquals("2",r.getString(4));assertFalse(r.next());}}
        var conflito=new AprovacaoOrcamentoService.Aprovacao(mensagem,saga,os,101,1,"correlacao",a.itens());
        assertThrows(IllegalArgumentException.class,()->service.aprovar(conflito));
        try(var c=ds.getConnection(); var q=c.createStatement(); var r=q.executeQuery("SELECT s.etapa,s.tentativa_reserva,b.payload->>'operationId',b.payload->'itens'->0->>'quantidade',b.causation_id FROM os_sagas s JOIN os_outbox b ON b.saga_id=s.id")) {
            assertTrue(r.next()); assertEquals("RESERVA",r.getString(1)); assertEquals(r.getObject(2).toString(),r.getString(3)); assertEquals("2",r.getString(4)); assertEquals(mensagem,r.getObject(5,UUID.class)); assertFalse(r.next());
        }
    }
    @Test void semPecasPreparaExecucao() throws Exception {
        var ds=new PGSimpleDataSource(); ds.setURL(postgres.getJdbcUrl()); ds.setUser(postgres.getUsername()); ds.setPassword(postgres.getPassword()); MigracoesOs.aplicar(ds);
        var repo=new PostgresSagaRepository(ds); var os=UUID.randomUUID(); var saga=UUID.randomUUID(); repo.criar(os,saga,Duration.ofDays(7), 1);
        repo.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
        repo.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});
        repo.registrarOrcamentoEsperado(saga,os,5,1);
        assertTrue(new AprovacaoOrcamentoService(repo).aprovar(new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),saga,os,5,1,"c",List.of())));
        try(var c=ds.getConnection();var q=c.prepareStatement("SELECT s.etapa,b.tipo FROM os_sagas s JOIN os_outbox b ON b.saga_id=s.id WHERE s.id=?")) {
            q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("ACEITE_EXECUCAO",r.getString(1));assertEquals("SolicitarExecucao",r.getString(2));}
        }
    }
    @Test void preservaOrcamentoInicialEComplementarSeparadamente()throws Exception{
        var ds=new PGSimpleDataSource();ds.setURL(postgres.getJdbcUrl());ds.setUser(postgres.getUsername());ds.setPassword(postgres.getPassword());MigracoesOs.aplicar(ds);
        var repo=new PostgresSagaRepository(ds);var service=new AprovacaoOrcamentoService(repo);var os=UUID.randomUUID();var saga=UUID.randomUUID();repo.criar(os,saga,Duration.ofDays(7), 1);
        repo.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
        repo.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});repo.registrarOrcamentoEsperado(saga,os,10,1);
        service.aprovar(new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),saga,os,10,1,"c",List.of()));
        UUID operacao;try(var c=ds.getConnection();var q=c.prepareStatement("SELECT solicitacao_execucao FROM os_sagas WHERE id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());operacao=r.getObject(1,UUID.class);}}
        repo.executar(saga,"ACEITE",s->new PostgresSagaRepository.Resultado(s.execucaoAceita(operacao),null));
        repo.executar(saga,"COMPLEMENTO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});repo.registrarOrcamentoEsperado(saga,os,11,2);
        service.aprovar(new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),saga,os,11,2,"c",List.of(new AprovacaoOrcamentoService.Item(9,2))));
        try(var c=ds.getConnection();var q=c.prepareStatement("SELECT orcamento_id,orcamento_versao,jsonb_array_length(itens) FROM os_orcamentos_aprovados WHERE saga_id=? ORDER BY orcamento_versao")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(10,r.getLong(1));assertEquals(0,r.getInt(3));assertTrue(r.next());assertEquals(11,r.getLong(1));assertEquals(2,r.getInt(2));assertEquals(1,r.getInt(3));assertFalse(r.next());}}
    }
    @Test void recusaInicialRegistraDecisaoSemReservarNemRetomar()throws Exception{
        var ds=new PGSimpleDataSource();ds.setURL(postgres.getJdbcUrl());ds.setUser(postgres.getUsername());ds.setPassword(postgres.getPassword());MigracoesOs.aplicar(ds);
        var repo=new PostgresSagaRepository(ds);var os=UUID.randomUUID();var saga=UUID.randomUUID();repo.criar(os,saga,Duration.ofDays(7), 1);
        repo.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
        repo.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});repo.registrarOrcamentoEsperado(saga,os,100,1);
        var service=new AprovacaoOrcamentoService(repo);var mensagem=UUID.randomUUID();var recusa=new AprovacaoOrcamentoService.Aprovacao(mensagem,saga,os,100,1,"c",List.of());
        assertThrows(IllegalStateException.class,()->service.recusar(new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),saga,os,101,1,"c",List.of())));
        assertTrue(service.recusar(recusa));assertFalse(service.recusar(recusa));assertThrows(IllegalArgumentException.class,()->service.aprovar(recusa));
        try(var c=ds.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT count(*) FROM os_orcamentos_aprovados")){assertTrue(r.next());assertEquals(0,r.getInt(1));}
        assertThrows(IllegalStateException.class,()->repo.executar(saga,"RETOMAR",s->{s.autorizarRetomada(UUID.randomUUID());return new PostgresSagaRepository.Resultado(true,null);}));
        try(var c=ds.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT s.etapa,o.status,(SELECT count(*) FROM os_outbox),(SELECT count(*) FROM os_historico WHERE acao='ORCAMENTO_RECUSADO') FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id")){
            assertTrue(r.next());assertEquals("DECISAO_OPERACIONAL",r.getString(1));assertEquals("AGUARDANDO_APROVACAO",r.getString(2));assertEquals(0,r.getInt(3));assertEquals(1,r.getInt(4));
        }
    }
    @Test void diagnosticoSolicitaOrcamentoUmaVezERejeitaConflito() throws Exception {
        var ds=new PGSimpleDataSource();ds.setURL(postgres.getJdbcUrl());ds.setUser(postgres.getUsername());ds.setPassword(postgres.getPassword());MigracoesOs.aplicar(ds);
        var repo=new PostgresSagaRepository(ds);var os=UUID.randomUUID();var saga=UUID.randomUUID();repo.criar(os,saga,Duration.ofDays(7), 1);
        repo.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
        var service=new SolicitacaoOrcamentoService(repo);var msg=UUID.randomUUID();var diagnostico=UUID.randomUUID();
        var dado=new SolicitacaoOrcamentoService.Diagnostico(msg,saga,os,diagnostico,1,"teste",List.of(new SolicitacaoOrcamentoService.Item(SolicitacaoOrcamentoService.Tipo.PECA,1,"Filtro",2,new BigDecimal("20.00"))));
        assertTrue(service.solicitar(dado));assertFalse(service.solicitar(dado));
        var conflito=new SolicitacaoOrcamentoService.Diagnostico(msg,saga,os,diagnostico,2,"teste",dado.itens());assertThrows(IllegalArgumentException.class,()->service.solicitar(conflito));
        try(var c=ds.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT etapa,(SELECT count(*) FROM os_inbox_diagnosticos),(SELECT count(*) FROM os_outbox WHERE tipo='SolicitarOrcamento') FROM os_sagas")){
            assertTrue(r.next());assertEquals("APROVACAO",r.getString(1));assertEquals(1,r.getInt(2));assertEquals(1,r.getInt(3));
        }
    }
    @Test void aberturaSolicitaDiagnosticoComIdempotencia()throws Exception{
        var ds=new PGSimpleDataSource();ds.setURL(postgres.getJdbcUrl());ds.setUser(postgres.getUsername());ds.setPassword(postgres.getPassword());MigracoesOs.aplicar(ds);
        var repo=new PostgresSagaRepository(ds);var os=UUID.randomUUID();var saga=UUID.randomUUID();var msg=UUID.randomUUID();repo.criar(os,saga,Duration.ofDays(7), 1);
        var service=new IniciarDiagnosticoService(repo);assertTrue(service.iniciar(msg,saga,os,"c"));assertFalse(service.iniciar(msg,saga,os,"c"));
        assertThrows(IllegalArgumentException.class,()->service.iniciar(msg,saga,os,"outra"));
        try(var c=ds.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT etapa,(SELECT count(*) FROM os_outbox WHERE tipo='SolicitarDiagnostico') FROM os_sagas")){assertTrue(r.next());assertEquals("DIAGNOSTICO",r.getString(1));assertEquals(1,r.getInt(2));}
    }
}
