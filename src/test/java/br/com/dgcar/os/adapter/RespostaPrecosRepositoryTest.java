package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.application.IniciarDiagnosticoService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class RespostaPrecosRepositoryTest {
    @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
    @Test void inclusaoDuranteDiagnosticoAguardaResultadoEIntegraPrecos()throws Exception{
        var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
        var service=new br.com.dgcar.os.application.AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,auth)->true);var ordem=service.abrir(UUID.randomUUID(),1,2,null,null,null,java.util.List.of());service.iniciarDiagnostico(UUID.randomUUID(),ordem.osId(),UUID.randomUUID());UUID chave=UUID.randomUUID(),causa,operacao;
        var itens=java.util.List.of(new br.com.dgcar.os.application.AberturaOsService.ItemInicial("PECA",8,3));assertTrue(service.adicionarItensDiagnostico(chave,ordem.osId(),itens,RespostaPrecosRepositoryTest::precos));assertFalse(service.adicionarItensDiagnostico(chave,ordem.osId(),itens,l->{throw new AssertionError();}));
        assertTrue(service.adicionarItensDiagnostico(UUID.randomUUID(),ordem.osId(),itens,l->l.stream().map(i->new br.com.dgcar.os.application.AberturaOsService.PrecoInicial(i.tipo(),i.referenciaId(),i.quantidade(),"Fotografia",new java.math.BigDecimal("15.00"),2)).toList()));
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid,(SELECT count(*) FROM os_outbox WHERE saga_id=? AND tipo='ConsultarPrecos') FROM os_outbox WHERE saga_id=? AND tipo='SolicitarDiagnostico'")){q.setObject(1,ordem.sagaId());q.setObject(2,ordem.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());causa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);assertEquals(0,r.getInt(3));}}
        UUID msg=UUID.randomUUID(),diag=UUID.randomUUID();String evento="{\"correlationId\":\"c\",\"payload\":{\"operationId\":\""+operacao+"\",\"diagnosticoId\":\""+diag+"\",\"itens\":[{\"tipo\":\"PECA\",\"referenciaId\":8,\"quantidade\":7}]}}";new RecebimentoDiagnosticoRepository(db).registrar(msg,ordem.sagaId(),ordem.osId(),causa,operacao,evento);
        UUID consulta,consultaOp;try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid,payload->'itens' FROM os_outbox WHERE saga_id=? AND tipo='ConsultarPrecos'")){q.setObject(1,ordem.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());consulta=r.getObject(1,UUID.class);consultaOp=r.getObject(2,UUID.class);assertEquals(7,new ObjectMapper().readTree(r.getString(3)).get(0).path("quantidade").asInt());}}
        String resposta="""
          {"messageId":"%s","sagaId":"%s","osId":"%s","causationId":"%s","correlationId":"c","payload":{"operationId":"%s","diagnosticoId":"%s","completo":true,"itens":[{"tipo":"PECA","referenciaId":8,"quantidade":7,"descricao":"Outro","precoUnitario":99,"versaoCatalogo":2}],"indisponiveis":[]}}
          """.formatted(UUID.randomUUID(),ordem.sagaId(),ordem.osId(),consulta,consultaOp,diag);new RespostaPrecosRepository(db).receber(new ObjectMapper().readTree(resposta));
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT payload->'itens' FROM os_outbox WHERE saga_id=? AND tipo='SolicitarOrcamento'")){q.setObject(1,ordem.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());var linhas=new ObjectMapper().readTree(r.getString(1));assertEquals(3,linhas.size());assertEquals(3,linhas.get(0).path("quantidade").asInt());assertEquals(12,linhas.get(0).path("precoUnitario").asInt());assertEquals(3,linhas.get(1).path("quantidade").asInt());assertEquals(15,linhas.get(1).path("precoUnitario").asInt());assertEquals(1,linhas.get(2).path("quantidade").asInt());assertEquals(99,linhas.get(2).path("precoUnitario").asInt());}}
    }
    @Test void concorrenciaDeInclusoesProduzUmaUnicaConsulta()throws Exception{
        var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
        var service=new br.com.dgcar.os.application.AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,auth)->true);var ordem=service.abrir(UUID.randomUUID(),1,2,null,null,null,java.util.List.of());service.iniciarDiagnostico(UUID.randomUUID(),ordem.osId(),UUID.randomUUID());UUID causa,operacao;
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid FROM os_outbox WHERE saga_id=? AND tipo='SolicitarDiagnostico'")){q.setObject(1,ordem.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());causa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);}}
        UUID msg=UUID.randomUUID();String evento="{\"correlationId\":\"c\",\"payload\":{\"operationId\":\""+operacao+"\",\"diagnosticoId\":\""+UUID.randomUUID()+"\",\"itens\":[]}}";new RecebimentoDiagnosticoRepository(db).registrar(msg,ordem.sagaId(),ordem.osId(),causa,operacao,evento);
        var itens=java.util.List.of(new br.com.dgcar.os.application.AberturaOsService.ItemInicial("PECA",8,3));var inicio=new java.util.concurrent.CountDownLatch(1);var pool=java.util.concurrent.Executors.newFixedThreadPool(2);
        try{java.util.concurrent.Callable<Boolean> tarefa=()->{inicio.await();try{return service.adicionarItensDiagnostico(UUID.randomUUID(),ordem.osId(),itens,RespostaPrecosRepositoryTest::precos);}catch(IllegalStateException ex){return false;}};var a=pool.submit(tarefa);var b=pool.submit(tarefa);inicio.countDown();assertNotEquals(a.get(),b.get());}finally{pool.shutdownNow();}
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*) FROM os_outbox WHERE saga_id=? AND tipo='ConsultarPrecos'")){q.setObject(1,ordem.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(1,r.getInt(1));}}
    }
    @Test void inclusaoAposDiagnosticoVazioRetomaConsultaDePrecos()throws Exception{
        var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
        var abertura=new br.com.dgcar.os.application.AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,auth)->true);
        var resultado=abertura.abrir(UUID.randomUUID(),1,2,null,null,null,java.util.List.of());abertura.iniciarDiagnostico(UUID.randomUUID(),resultado.osId(),UUID.randomUUID());UUID causa,operacao;
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid FROM os_outbox WHERE saga_id=? AND tipo='SolicitarDiagnostico'")){q.setObject(1,resultado.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());causa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);}}
        UUID mensagem=UUID.randomUUID(),diagnostico=UUID.randomUUID();String json="{\"messageId\":\""+mensagem+"\",\"correlationId\":\"c\",\"payload\":{\"operationId\":\""+operacao+"\",\"diagnosticoId\":\""+diagnostico+"\",\"itens\":[]}}";
        new RecebimentoDiagnosticoRepository(db).registrar(mensagem,resultado.sagaId(),resultado.osId(),causa,operacao,json);
        UUID chave=UUID.randomUUID();var itens=java.util.List.of(new br.com.dgcar.os.application.AberturaOsService.ItemInicial("PECA",8,3));
        assertThrows(IllegalStateException.class,()->abertura.adicionarItensDiagnostico(UUID.randomUUID(),resultado.osId(),itens,l->{throw new IllegalStateException("Catalog indisponível");}));
        assertTrue(abertura.adicionarItensDiagnostico(chave,resultado.osId(),itens,RespostaPrecosRepositoryTest::precos));assertFalse(abertura.adicionarItensDiagnostico(chave,resultado.osId(),itens,l->{throw new AssertionError("Repetição consultou Catalog");}));
        var registrados=abertura.consultarItensRegistrados(resultado.osId(),1L);assertEquals(1,registrados.itens().size());assertEquals(0,new java.math.BigDecimal("36.00").compareTo(registrados.valorTotal()));
        assertThrows(IllegalArgumentException.class,()->abertura.adicionarItensDiagnostico(chave,resultado.osId(),java.util.List.of(new br.com.dgcar.os.application.AberturaOsService.ItemInicial("PECA",8,4)),RespostaPrecosRepositoryTest::precos));
        assertThrows(IllegalStateException.class,()->abertura.adicionarItensDiagnostico(UUID.randomUUID(),resultado.osId(),itens,RespostaPrecosRepositoryTest::precos));
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT d.resultado,b.payload->'itens',b.causation_id,(SELECT count(*) FROM os_itens_diagnostico_pendente WHERE ordem_id=d.os_id) FROM os_diagnosticos_recebidos d JOIN os_outbox b ON b.causation_id=d.mensagem_id AND b.tipo='ConsultarPrecos' WHERE d.mensagem_id=?")){q.setObject(1,mensagem);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("AGUARDANDO_PRECOS",r.getString(1));var array=new ObjectMapper().readTree(r.getString(2));assertEquals(8,array.get(0).path("referenciaId").asLong());assertEquals(3,array.get(0).path("quantidade").asInt());assertEquals(mensagem,r.getObject(3,UUID.class));assertEquals(1,r.getInt(4));assertFalse(r.next());}}
        UUID consulta,consultaOperacao;try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid FROM os_outbox WHERE saga_id=? AND tipo='ConsultarPrecos'")){q.setObject(1,resultado.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());consulta=r.getObject(1,UUID.class);consultaOperacao=r.getObject(2,UUID.class);}}
        String resposta="""
            {"messageId":"%s","sagaId":"%s","osId":"%s","causationId":"%s","correlationId":"c","payload":{"operationId":"%s","diagnosticoId":"%s","completo":true,"itens":[{"tipo":"PECA","referenciaId":8,"quantidade":3,"descricao":"Filtro","precoUnitario":20.00,"versaoCatalogo":1}],"indisponiveis":[]}}
            """.formatted(UUID.randomUUID(),resultado.sagaId(),resultado.osId(),consulta,consultaOperacao,diagnostico);
        new RespostaPrecosRepository(db).receber(new ObjectMapper().readTree(resposta));
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT payload->'itens' FROM os_outbox WHERE saga_id=? AND tipo='SolicitarOrcamento'")){q.setObject(1,resultado.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());var array=new ObjectMapper().readTree(r.getString(1));assertEquals(3,array.get(0).path("quantidade").asInt());assertEquals(12,array.get(0).path("precoUnitario").asInt());assertFalse(r.next());}}
    }
    private static java.util.List<br.com.dgcar.os.application.AberturaOsService.PrecoInicial> precos(java.util.List<br.com.dgcar.os.application.AberturaOsService.ItemInicial> itens){return itens.stream().map(i->new br.com.dgcar.os.application.AberturaOsService.PrecoInicial(i.tipo(),i.referenciaId(),i.quantidade(),"Fotografia",new java.math.BigDecimal("12.00"),1)).toList();}
    @Test void diagnosticoSemNovosItensUsaItensDaAbertura()throws Exception{
        var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);var abertura=new br.com.dgcar.os.application.AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,auth)->true);
        for(boolean possui:java.util.List.of(true,false)){
            var itens=possui?java.util.List.of(new br.com.dgcar.os.application.AberturaOsService.ItemInicial("PECA",8,3)):java.util.List.<br.com.dgcar.os.application.AberturaOsService.ItemInicial>of();var resultado=abertura.abrir(UUID.randomUUID(),1,2,null,null,null,itens);abertura.iniciarDiagnostico(UUID.randomUUID(),resultado.osId(),UUID.randomUUID());UUID causa,operacao;
            try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid,(payload->>'permiteSemItens')::boolean FROM os_outbox WHERE saga_id=? AND tipo='SolicitarDiagnostico'")){q.setObject(1,resultado.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());causa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);assertTrue(r.getBoolean(3));}}
            UUID mensagem=UUID.randomUUID(),diagnostico=UUID.randomUUID();String json="{\"messageId\":\""+mensagem+"\",\"correlationId\":\"c\",\"payload\":{\"operationId\":\""+operacao+"\",\"diagnosticoId\":\""+diagnostico+"\",\"itens\":[]}}";
            new RecebimentoDiagnosticoRepository(db).registrar(mensagem,resultado.sagaId(),resultado.osId(),causa,operacao,json);
            try(var c=db.getConnection();var q=c.prepareStatement("SELECT d.resultado,(SELECT payload->'itens' FROM os_outbox WHERE saga_id=d.saga_id AND tipo='ConsultarPrecos') FROM os_diagnosticos_recebidos d WHERE mensagem_id=?")){q.setObject(1,mensagem);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(possui?"AGUARDANDO_PRECOS":"AGUARDANDO_ITENS",r.getString(1));if(possui){var combinado=new ObjectMapper().readTree(r.getString(2));assertEquals(8,combinado.get(0).path("referenciaId").asLong());assertEquals(3,combinado.get(0).path("quantidade").asInt());}else assertNull(r.getString(2));}}
        }
    }
    @Test void aberturaEDiagnosticoCompoemPrimeiroOrcamento()throws Exception{
        var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
        var abertura=new br.com.dgcar.os.application.AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,auth)->true);
        var itens=java.util.List.of(new br.com.dgcar.os.application.AberturaOsService.ItemInicial("PECA",1,2),new br.com.dgcar.os.application.AberturaOsService.ItemInicial("PECA",1,3),new br.com.dgcar.os.application.AberturaOsService.ItemInicial("SERVICO",2,1));
        var coordenador=new CoordenadorAberturaCompleta(abertura,(lista,auth)->lista.stream().map(i->new br.com.dgcar.os.application.AberturaOsService.PrecoInicial(i.tipo(),i.referenciaId(),i.quantidade(),"Inicial",new java.math.BigDecimal("10.00"),1)).toList(),(cliente,veiculo,auth)->new LocalizadorCadastroCustomer.Identificadores(1,2));
        var cliente=new LocalizadorCadastroCustomer.Cliente("52998224725","Cliente",null,"c@example.invalid",null,null,null,null,null);var veiculo=new LocalizadorCadastroCustomer.Veiculo("ABC1234","Marca","Modelo",2020);
        var resultado=coordenador.abrir(UUID.randomUUID(),new CoordenadorAberturaCompleta.Requisicao(cliente,veiculo,itens),"Bearer teste",UUID.randomUUID(),"operador");abertura.iniciarDiagnostico(UUID.randomUUID(),resultado.osId(),UUID.randomUUID());UUID os=resultado.osId(),saga=resultado.sagaId(),msg=UUID.randomUUID(),diag=UUID.randomUUID(),causa,operacao;
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid FROM os_outbox WHERE saga_id=? AND tipo='SolicitarDiagnostico'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());causa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);}}
        String diagnostico="""
          {"messageId":"%s","type":"DiagnosticoRegistrado","version":2,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","causationId":"%s","sagaId":"%s","osId":"%s","payload":{"operationId":"%s","diagnosticoId":"%s","itens":[{"tipo":"PECA","referenciaId":1,"quantidade":4},{"tipo":"SERVICO","referenciaId":3,"quantidade":2}]}}
          """.formatted(msg,causa,saga,os,operacao,diag);
        var repo=new RecebimentoDiagnosticoRepository(db);repo.registrar(msg,saga,os,causa,operacao,diagnostico);repo.registrar(msg,saga,os,causa,operacao,diagnostico);
        UUID consulta,op;com.fasterxml.jackson.databind.JsonNode requisicao;
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid,payload::text FROM os_outbox WHERE saga_id=? AND tipo='ConsultarPrecos'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());consulta=r.getObject(1,UUID.class);op=r.getObject(2,UUID.class);requisicao=new ObjectMapper().readTree(r.getString(3));assertFalse(r.next());}}
        var solicitados=requisicao.path("itens");assertEquals(3,solicitados.size());assertEquals(4,solicitados.get(0).path("quantidade").asInt());assertEquals(2,solicitados.get(1).path("referenciaId").asInt());assertEquals(3,solicitados.get(2).path("referenciaId").asInt());
        var mapper=new ObjectMapper();var evento=mapper.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",consulta.toString()).put("correlationId","c");var payload=evento.putObject("payload").put("operationId",op.toString()).put("diagnosticoId",diag.toString()).put("completo",false);var precificados=payload.putArray("itens");var indisponiveis=payload.putArray("indisponiveis");
        for(var i:solicitados){var destino=i.path("referenciaId").asLong()==1?indisponiveis:precificados;var n=destino.addObject().put("tipo",i.path("tipo").asText()).put("referenciaId",i.path("referenciaId").asLong()).put("quantidade",i.path("quantidade").asInt());if(destino==precificados)n.put("descricao","Atual").put("precoUnitario",99).put("versaoCatalogo",2);}
        new RespostaPrecosRepository(db).receber(evento);
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT payload->'itens' FROM os_outbox WHERE saga_id=? AND tipo='SolicitarOrcamento'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());var enviados=mapper.readTree(r.getString(1));assertEquals(3,enviados.size());assertEquals(4,enviados.get(0).path("quantidade").asInt());assertEquals(10,enviados.get(0).path("precoUnitario").asInt());assertEquals("Inicial",enviados.get(1).path("descricao").asText());assertEquals(10,enviados.get(1).path("precoUnitario").asInt());assertEquals(99,enviados.get(2).path("precoUnitario").asInt());}}
    }
    @Test void consultaAtivaAvancaUmaVezEIncompletaPermaneceNaSaga()throws Exception{
        var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
        testar(db,true);testar(db,false);
    }
    private void testar(PGSimpleDataSource db,boolean completo)throws Exception{
        UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),msg=UUID.randomUUID(),diag=UUID.randomUUID();var sagas=new PostgresSagaRepository(db);sagas.criar(os,saga,Duration.ofDays(7), 1);
        new IniciarDiagnosticoService(sagas).iniciar(UUID.randomUUID(),saga,os,"c");
        UUID causa,operacao;
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid FROM os_outbox WHERE saga_id=? AND tipo='SolicitarDiagnostico'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());causa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);}}
        String diagnostico="""
          {"messageId":"%s","type":"DiagnosticoRegistrado","version":2,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","causationId":"%s","sagaId":"%s","osId":"%s","payload":{"operationId":"%s","diagnosticoId":"%s","itens":[{"tipo":"PECA","referenciaId":1,"quantidade":2}]}}
          """.formatted(msg,causa,saga,os,operacao,diag);
        new RecebimentoDiagnosticoRepository(db).registrar(msg,saga,os,causa,operacao,diagnostico);
        UUID consulta,consultaOp;
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid FROM os_outbox WHERE saga_id=? AND tipo='ConsultarPrecos'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());consulta=r.getObject(1,UUID.class);consultaOp=r.getObject(2,UUID.class);}}
        String item="{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":2"+(completo?",\"descricao\":\"Filtro\",\"precoUnitario\":20.00,\"versaoCatalogo\":1":"")+"}";
        String resposta="""
          {"messageId":"%s","type":"PrecosConsultados","version":2,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","causationId":"%s","sagaId":"%s","osId":"%s","payload":{"operationId":"%s","diagnosticoId":"%s","completo":%s,"itens":[%s],"indisponiveis":[%s]}}
          """.formatted(UUID.randomUUID(),consulta,saga,os,consultaOp,diag,completo,completo?item:"",completo?"":item);
        var evento=new ObjectMapper().readTree(resposta);var repo=new RespostaPrecosRepository(db);repo.receber(evento);repo.receber(evento);
        if(!completo){
            var outra=((com.fasterxml.jackson.databind.node.ObjectNode)evento).deepCopy();outra.put("messageId",UUID.randomUUID().toString());
            var p=(com.fasterxml.jackson.databind.node.ObjectNode)outra.path("payload");p.put("completo",true);
            p.putArray("indisponiveis");p.putArray("itens").addObject().put("tipo","PECA").put("referenciaId",1).put("quantidade",2).put("descricao","Filtro").put("precoUnitario",20).put("versaoCatalogo",1);
            repo.receber(outra);
        }
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT s.etapa,(SELECT count(*) FROM os_outbox WHERE saga_id=s.id AND tipo='SolicitarOrcamento'),d.resultado FROM os_sagas s JOIN os_diagnosticos_recebidos d ON d.saga_id=s.id WHERE s.id=?")){
            q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(completo?"APROVACAO":"DIAGNOSTICO",r.getString(1));assertEquals(completo?1:0,r.getInt(2));assertEquals(completo?"ORCAMENTO_SOLICITADO":"PRECO_INDISPONIVEL",r.getString(3));}
        }
    }
}
