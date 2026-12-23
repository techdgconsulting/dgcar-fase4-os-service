package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.SQLException;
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
class ApiLocalOsTest {
    private static final CredenciaisTeste credenciais;
    private static final String token;
    static {try{credenciais=new CredenciaisTeste();token=credenciais.token("ATENDENTE",java.time.Instant.now());}catch(Exception e){throw new ExceptionInInitializerError(e);}}
    @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
    private static PGSimpleDataSource banco(){var d=new PGSimpleDataSource();d.setURL(postgres.getJdbcUrl());d.setUser(postgres.getUsername());d.setPassword(postgres.getPassword());MigracoesOs.aplicar(d);return d;}
    @Test void tentativasConcorrentesUsamMesmaFotografiaPreparada()throws Exception{
        var db=banco();var service=new AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,autorizacao)->true);var consultas=new java.util.concurrent.atomic.AtomicInteger();var encontro=new CountDownLatch(2);
        var coordenador=new CoordenadorAberturaCompleta(service,(itens,auth)->{int versao=consultas.incrementAndGet();encontro.countDown();try{if(!encontro.await(15,java.util.concurrent.TimeUnit.SECONDS))throw new IllegalStateException("Consultas não iniciaram");}catch(InterruptedException ex){Thread.currentThread().interrupt();throw new IllegalStateException(ex);}return itens.stream().map(i->new AberturaOsService.PrecoInicial(i.tipo(),i.referenciaId(),i.quantidade(),"Item",new java.math.BigDecimal(versao+".00"),versao)).toList();},(cliente,veiculo,auth)->new LocalizadorCadastroCustomer.Identificadores(1,2));
        var cliente=new LocalizadorCadastroCustomer.Cliente("52998224725","Cliente",null,"c@example.invalid",null,null,null,null,null);var veiculo=new LocalizadorCadastroCustomer.Veiculo("ABC1234","Marca","Modelo",2020);var pedido=new CoordenadorAberturaCompleta.Requisicao(cliente,veiculo,java.util.List.of(new AberturaOsService.ItemInicial("PECA",4,2)));UUID chave=UUID.randomUUID(),operador=UUID.randomUUID();var pool=Executors.newFixedThreadPool(2);var inicio=new CountDownLatch(1);
        try{var a=pool.submit(()->{inicio.await();return coordenador.abrir(chave,pedido,"Bearer teste",operador,"operador");});var b=pool.submit(()->{inicio.await();return coordenador.abrir(chave,pedido,"Bearer teste",operador,"operador");});inicio.countDown();var x=a.get();var y=b.get();assertEquals(x.osId(),y.osId());assertNotEquals(x.criada(),y.criada());assertEquals(2,consultas.get());
            try(var c=db.getConnection();var q=c.prepareStatement("SELECT a.precos_iniciais=k.precos_preparados FROM os_aberturas a JOIN os_chaves_abertura_completa k USING (requisicao_id) WHERE a.requisicao_id=?")){q.setObject(1,chave);try(var r=q.executeQuery()){assertTrue(r.next());assertTrue(r.getBoolean(1));}}
        }finally{pool.shutdownNow();}
    }
    @Test void retomaAberturaComPrecosPreparadosAposFalhaDoCustomer()throws Exception{
        var db=banco();var service=new AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,autorizacao)->true);var chamadas=new java.util.concurrent.atomic.AtomicInteger();var tentativas=new java.util.concurrent.atomic.AtomicInteger();
        var coordenador=new CoordenadorAberturaCompleta(service,(itens,auth)->{if(chamadas.incrementAndGet()>1)throw new IllegalStateException("Catalog indisponível");return itens.stream().map(i->new AberturaOsService.PrecoInicial(i.tipo(),i.referenciaId(),i.quantidade(),"Item original",new java.math.BigDecimal("12.50"),1)).toList();},(cliente,veiculo,auth)->{if(tentativas.incrementAndGet()==1)throw new LocalizadorCadastroCustomer.Indisponivel(new java.io.IOException("Falha após cadastro"));return new LocalizadorCadastroCustomer.Identificadores(1,2);});
        var cliente=new LocalizadorCadastroCustomer.Cliente("52998224725","Cliente",null,"c@example.invalid",null,null,null,null,null);var veiculo=new LocalizadorCadastroCustomer.Veiculo("ABC1234","Marca","Modelo",2020);var itens=java.util.List.of(new AberturaOsService.ItemInicial("PECA",4,2));var pedido=new CoordenadorAberturaCompleta.Requisicao(cliente,veiculo,itens);UUID chave=UUID.randomUUID(),operador=UUID.randomUUID();
        assertThrows(LocalizadorCadastroCustomer.Indisponivel.class,()->coordenador.abrir(chave,pedido,"Bearer teste",operador,"operador"));
        var resultado=coordenador.abrir(chave,pedido,"Bearer teste",operador,"operador");assertTrue(resultado.criada());assertEquals(1,chamadas.get());assertEquals(2,tentativas.get());
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT precos_iniciais FROM os_aberturas WHERE requisicao_id=?")){q.setObject(1,chave);try(var r=q.executeQuery()){assertTrue(r.next());var preco=new ObjectMapper().readTree(r.getString(1)).get(0);assertEquals("Item original",preco.path("descricao").asText());assertEquals(0,new java.math.BigDecimal("12.50").compareTo(preco.path("valorUnitario").decimalValue()));}}
    }
    @Test void aberturaCompletaConcorrenteNaoMisturaConteudos()throws Exception{
        var service=new AberturaOsService(banco(),Duration.ofDays(7),(cliente,veiculo,autorizacao)->true);var coordenador=new CoordenadorAberturaCompleta(service,(itens,auth)->itens.stream().map(i->new AberturaOsService.PrecoInicial(i.tipo(),i.referenciaId(),i.quantidade(),"Item",new java.math.BigDecimal("10.00"),1)).toList(),(cliente,veiculo,auth)->new LocalizadorCadastroCustomer.Identificadores(1,2));
        var cliente=new LocalizadorCadastroCustomer.Cliente("52998224725","Cliente",null,"c@example.invalid",null,null,null,null,null);var veiculo=new LocalizadorCadastroCustomer.Veiculo("ABC1234","Marca","Modelo",2020);
        var primeira=new CoordenadorAberturaCompleta.Requisicao(cliente,veiculo,java.util.List.of(new AberturaOsService.ItemInicial("PECA",4,2)));var segunda=new CoordenadorAberturaCompleta.Requisicao(cliente,veiculo,java.util.List.of(new AberturaOsService.ItemInicial("PECA",4,3)));UUID chave=UUID.randomUUID(),operador=UUID.randomUUID();
        var inicio=new CountDownLatch(1);var pool=Executors.newFixedThreadPool(2);
        try{
            java.util.concurrent.Callable<Boolean> a=()->{inicio.await();try{coordenador.abrir(chave,primeira,"Bearer teste",operador,"operador");return true;}catch(IllegalStateException ex){return false;}};
            java.util.concurrent.Callable<Boolean> b=()->{inicio.await();try{coordenador.abrir(chave,segunda,"Bearer teste",operador,"operador");return true;}catch(IllegalStateException ex){return false;}};
            var x=pool.submit(a);var y=pool.submit(b);inicio.countDown();assertNotEquals(x.get(),y.get());
            try(var c=banco().getConnection();var q=c.prepareStatement("SELECT count(*) FROM os_aberturas WHERE requisicao_id=?")){q.setObject(1,chave);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(1,r.getInt(1));}}
        }finally{pool.shutdownNow();}
    }
    @Test void coordenaAberturaCompletaComIdempotenciaAntesDasChamadasExternas()throws Exception{
        var db=banco();var service=new AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,autorizacao)->true);var catalog=new java.util.concurrent.atomic.AtomicInteger();var customer=new java.util.concurrent.atomic.AtomicInteger();var falha=new java.util.concurrent.atomic.AtomicBoolean(true);
        var coordenador=new CoordenadorAberturaCompleta(service,(itens,auth)->{catalog.incrementAndGet();if(falha.get())throw new IllegalStateException("Catalog indisponível");return itens.stream().map(i->new AberturaOsService.PrecoInicial(i.tipo(),i.referenciaId(),i.quantidade(),"Item",new java.math.BigDecimal("10.00"),1)).toList();},(cliente,veiculo,auth)->{customer.incrementAndGet();return new LocalizadorCadastroCustomer.Identificadores(1,2);});
        var cliente=new LocalizadorCadastroCustomer.Cliente("52998224725","Cliente",null,"c@example.invalid",null,null,null,null,null);var veiculo=new LocalizadorCadastroCustomer.Veiculo("ABC1234","Marca","Modelo",2020);var itens=java.util.List.of(new AberturaOsService.ItemInicial("PECA",4,2));var dados=new CoordenadorAberturaCompleta.Requisicao(cliente,veiculo,itens);UUID chave=UUID.randomUUID(),operador=UUID.randomUUID();
        assertThrows(IllegalStateException.class,()->coordenador.abrir(chave,dados,"Bearer teste",operador,"operador"));assertEquals(0,customer.get());
        var outros=new CoordenadorAberturaCompleta.Requisicao(cliente,veiculo,java.util.List.of(new AberturaOsService.ItemInicial("PECA",4,3)));assertThrows(IllegalStateException.class,()->coordenador.abrir(chave,outros,"Bearer teste",operador,"operador"));assertEquals(1,catalog.get());
        assertThrows(IllegalStateException.class,()->service.abrir(chave,1,2));falha.set(false);var criada=coordenador.abrir(chave,dados,"Bearer teste",operador,"operador");assertTrue(criada.criada());assertEquals(1,customer.get());assertEquals(2,catalog.get());
        falha.set(true);var repetida=coordenador.abrir(chave,dados,"Bearer teste",operador,"operador");assertFalse(repetida.criada());assertEquals(criada.osId(),repetida.osId());assertEquals(2,catalog.get());assertEquals(1,customer.get());
        assertThrows(IllegalStateException.class,()->service.abrir(chave,1,2));UUID simples=UUID.randomUUID();service.abrir(simples,1,2);assertThrows(IllegalStateException.class,()->coordenador.abrir(simples,dados,"Bearer teste",operador,"operador"));
    }
    @Test void consultaRetornaItensIniciaisSomenteAoTitularOuOperador()throws Exception{
        var db=banco();var service=new AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,autorizacao)->true);
        var itens=java.util.List.of(new AberturaOsService.ItemInicial("SERVICO",10,2),new AberturaOsService.ItemInicial("PECA",20,1));
        var titular=service.abrir(UUID.randomUUID(),1,12,null,null,null,itens);var outro=service.abrir(UUID.randomUUID(),2,13,null,null,null,itens);var semItens=service.abrir(UUID.randomUUID(),1,14);
        try(var api=ApiLocalOs.iniciar(service,0,credenciais.autorizador())){
            var http=HttpClient.newHttpClient();String base="http://127.0.0.1:"+api.porta()+"/v1/ordens/";String tokenCliente=credenciais.token("CLIENTE",java.time.Instant.now());
            var consulta=HttpRequest.newBuilder(URI.create(base+titular.osId())).header("Authorization",tokenCliente).GET().build();var resposta=http.send(consulta,HttpResponse.BodyHandlers.ofString());assertEquals(200,resposta.statusCode());var json=new ObjectMapper().readTree(resposta.body());assertEquals(2,json.path("itensIniciais").size());assertEquals(10,json.path("itensIniciais").get(0).path("referenciaId").asLong());
            var naoTitular=HttpRequest.newBuilder(URI.create(base+outro.osId())).header("Authorization",tokenCliente).GET().build();assertEquals(404,http.send(naoTitular,HttpResponse.BodyHandlers.discarding()).statusCode());
            var operador=HttpRequest.newBuilder(URI.create(base+outro.osId())).header("Authorization",token).GET().build();assertEquals(2,new ObjectMapper().readTree(http.send(operador,HttpResponse.BodyHandlers.ofString()).body()).path("itensIniciais").size());
            var vazio=HttpRequest.newBuilder(URI.create(base+semItens.osId())).header("Authorization",tokenCliente).GET().build();assertTrue(new ObjectMapper().readTree(http.send(vazio,HttpResponse.BodyHandlers.ofString()).body()).path("itensIniciais").isEmpty());
        }
    }
    @Test void itensIniciaisSaoAtomicosERepeticaoVerificaConteudo()throws Exception{
        var db=banco();var service=new AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,autorizacao)->true);UUID chave=UUID.randomUUID();
        var itens=java.util.List.of(new AberturaOsService.ItemInicial("SERVICO",10,2),new AberturaOsService.ItemInicial("PECA",20,1),new AberturaOsService.ItemInicial("PECA",20,3));
        var criada=service.abrir(chave,11,12,null,null,null,itens);assertTrue(criada.criada());var repetida=service.abrir(chave,11,12,null,null,null,itens);assertFalse(repetida.criada());assertEquals(criada.osId(),repetida.osId());
        assertThrows(IllegalStateException.class,()->service.abrir(chave,11,12,null,null,null,java.util.List.of(new AberturaOsService.ItemInicial("PECA",20,1))));
        UUID concorrente=UUID.randomUUID();var inicio=new CountDownLatch(1);var pool=Executors.newFixedThreadPool(2);
        try{var a=pool.submit(()->{inicio.await();return service.abrir(concorrente,11,12,null,null,null,itens);});var b=pool.submit(()->{inicio.await();return service.abrir(concorrente,11,12,null,null,null,itens);});inicio.countDown();var x=a.get();var y=b.get();assertEquals(x.osId(),y.osId());assertNotEquals(x.criada(),y.criada());}finally{pool.shutdownNow();}
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT itens_iniciais FROM os_aberturas WHERE requisicao_id=?")){q.setObject(1,chave);try(var r=q.executeQuery()){assertTrue(r.next());var json=new ObjectMapper().readTree(r.getString(1));assertEquals(3,json.size());assertEquals(2,json.get(0).path("quantidade").asInt());assertEquals(3,json.get(2).path("quantidade").asInt());}}
        UUID falha=UUID.randomUUID();try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_ordens ADD CONSTRAINT falha_itens_teste CHECK (cliente_id <> 99998)");}
        try{assertThrows(SQLException.class,()->service.abrir(falha,99998,12,null,null,null,itens));try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*) FROM os_aberturas WHERE requisicao_id=?")){q.setObject(1,falha);try(var r=q.executeQuery()){r.next();assertEquals(0,r.getInt(1));}}}finally{try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_ordens DROP CONSTRAINT falha_itens_teste");}}
        assertThrows(IllegalArgumentException.class,()->new AberturaOsService.ItemInicial("PECA",20,10000));
    }
    @Test void escutaConfiguravelMantemAutorizacao() throws Exception {
        var service=new AberturaOsService(banco(),Duration.ofDays(7),(c,v,a)->true);
        assertThrows(IllegalArgumentException.class,()->ApiLocalOs.iniciar(service,0,credenciais.autorizador(),null,null,null,"http://billing:8084","http://catalog:8086","localhost"));
        try(var api=ApiLocalOs.iniciar(service,0,credenciais.autorizador(),null,null,null,"http://billing:8084","http://catalog:8086","0.0.0.0")){
            var uri=URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens");
            var req=HttpRequest.newBuilder(uri).POST(HttpRequest.BodyPublishers.noBody()).build();
            assertEquals(401,HttpClient.newHttpClient().send(req,HttpResponse.BodyHandlers.discarding()).statusCode());
        }
    }
    @Test void abreUmaVezValidaCorpoEPreservaComandoDiagnostico()throws Exception{
        var db=banco();var service=new AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,autorizacao)->true);var client=HttpClient.newHttpClient();String id=UUID.randomUUID().toString();
        try(var api=ApiLocalOs.iniciar(service,0,credenciais.autorizador())){
            var primeira=post(client,api,id,"{\"clienteId\":1,\"veiculoId\":2}");
            assertEquals(201,primeira.statusCode());var json=new ObjectMapper().readTree(primeira.body());UUID os=UUID.fromString(json.path("osId").asText()),saga=UUID.fromString(json.path("sagaId").asText());
            var repetida=post(client,api,id,"{\"veiculoId\":2,\"clienteId\":1}");assertEquals(200,repetida.statusCode());assertEquals(json,new ObjectMapper().readTree(repetida.body()));
            assertEquals(409,post(client,api,id,"{\"clienteId\":1,\"veiculoId\":3}").statusCode());
            assertEquals(400,post(client,api,UUID.randomUUID().toString(),"{\"clienteId\":1,\"clienteId\":2,\"veiculoId\":3}").statusCode());
            assertEquals(400,post(client,api,"chave-invalida","{\"clienteId\":1,\"veiculoId\":2}").statusCode());
            assertEquals(400,post(client,api,UUID.randomUUID().toString(),"{\"clienteId\":0,\"veiculoId\":2}").statusCode());
            try(var c=db.getConnection();var q=c.prepareStatement("""
                SELECT o.status,o.cliente_id,o.veiculo_id,s.etapa,s.prazo_estoque,
                  (SELECT count(*) FROM os_historico WHERE saga_id=s.id),
                  (SELECT count(*) FROM os_outbox WHERE saga_id=s.id AND id=s.solicitacao_diagnostico_id AND tipo='SolicitarDiagnostico')
                FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id WHERE o.id=? AND s.id=?
                """)){q.setObject(1,os);q.setObject(2,saga);try(var r=q.executeQuery()){
                    assertTrue(r.next());assertEquals("RECEBIDA",r.getString(1));assertEquals(1,r.getLong(2));assertEquals(2,r.getLong(3));
                    assertEquals("RECEBIDA",r.getString(4));assertEquals("PT168H",r.getString(5));assertEquals(1,r.getInt(6));assertEquals(0,r.getInt(7));
                }}
        }
    }
    @Test void requisicoesConcorrentesGeramUmaUnicaOrdem()throws Exception{
        var db=banco();var service=new AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,autorizacao)->true);UUID chave=UUID.randomUUID();var inicio=new CountDownLatch(1);var pool=Executors.newFixedThreadPool(2);
        try{
            var a=pool.submit(()->{inicio.await();return service.abrir(chave,12,13);});var b=pool.submit(()->{inicio.await();return service.abrir(chave,12,13);});inicio.countDown();
            var x=a.get();var y=b.get();assertEquals(x.osId(),y.osId());assertEquals(x.sagaId(),y.sagaId());assertNotEquals(x.criada(),y.criada());
        }finally{pool.shutdownNow();}
    }
    @Test void pagamentoLocalExigeAtendenteEGaranteIdempotencia()throws Exception{
        var db=banco();UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),charge=UUID.randomUUID(),event=UUID.randomUUID(),key=UUID.randomUUID();new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7), 1);
        try(var c=db.getConnection()){
            try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='PAGAMENTO' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
            try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_PAGAMENTO' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
            try(var q=c.prepareStatement("INSERT INTO os_inbox_resultado_cobranca(mensagem_id,conteudo,resultado) VALUES (?,'{}','APLICADA')")){q.setObject(1,event);q.executeUpdate();}
            try(var q=c.prepareStatement("INSERT INTO os_controle_pagamento(saga_id,os_id,cobranca_id,evento_cobranca_id,correlation_id,valor) VALUES (?,?,?,?,'corr',42.50)")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,charge);q.setObject(4,event);q.executeUpdate();}
        }
        var service=new AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,auth)->true);var client=HttpClient.newHttpClient();
        try(var api=ApiLocalOs.iniciar(service,0,credenciais.autorizador(),new PagamentoSagaRepository(db))){
            var uri=URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os+"/pagamentos");String body="{\"resultadoSimulado\":\"approved\",\"metodoPagamento\":\"pix\"}";
            var forbidden=HttpRequest.newBuilder(uri).header("Authorization",credenciais.token("MECANICO",java.time.Instant.now())).header("Idempotency-Key",key.toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build();assertEquals(403,client.send(forbidden,HttpResponse.BodyHandlers.discarding()).statusCode());
            var allowed=HttpRequest.newBuilder(uri).header("Authorization",token).header("Idempotency-Key",key.toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build();assertEquals(202,client.send(allowed,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(200,client.send(allowed,HttpResponse.BodyHandlers.discarding()).statusCode());
            var ausente=HttpRequest.newBuilder(uri).header("Authorization",token).header("Idempotency-Key",UUID.randomUUID().toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString("{\"resultadoSimulado\":\"approved\"}")).build();assertEquals(400,client.send(ausente,HttpResponse.BodyHandlers.discarding()).statusCode());
            var invalido=HttpRequest.newBuilder(uri).header("Authorization",token).header("Idempotency-Key",UUID.randomUUID().toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body.replace("pix","invalid"))).build();assertEquals(400,client.send(invalido,HttpResponse.BodyHandlers.discarding()).statusCode());
            var divergente=HttpRequest.newBuilder(uri).header("Authorization",token).header("Idempotency-Key",key.toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body.replace("pix","boleto"))).build();assertEquals(409,client.send(divergente,HttpResponse.BodyHandlers.discarding()).statusCode());
        }
    }
    @Test void falhaAoGravarOrdemReverteAberturaEPermiteNovaTentativa()throws Exception{
        var db=banco();var service=new AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,autorizacao)->true);UUID chave=UUID.randomUUID();
        try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_ordens ADD CONSTRAINT falha_teste CHECK (cliente_id <> 99999)");}
        try{
            assertThrows(SQLException.class,()->service.abrir(chave,99999,1));
            try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*) FROM os_aberturas WHERE requisicao_id=?")){q.setObject(1,chave);try(var r=q.executeQuery()){r.next();assertEquals(0,r.getInt(1));}}
        }finally{try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_ordens DROP CONSTRAINT falha_teste");}}
        assertTrue(service.abrir(chave,99999,1).criada());
    }
    @Test void entregaAutorizadaEIdempotenteRegistraResponsavelEReverteFalha()throws Exception{
        var db=banco();UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),op=UUID.randomUUID();new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7),1);
        var repo=new EntregaOsRepository(db);var service=new AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,auth)->true);var client=HttpClient.newHttpClient();
        try(var api=ApiLocalOs.iniciar(service,0,credenciais.autorizador(),null,repo)){
            var uri=URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os+"/entrega");
            var allowed=HttpRequest.newBuilder(uri).header("Authorization",token).header("Idempotency-Key",op.toString()).POST(HttpRequest.BodyPublishers.noBody()).build();
            var forbidden=HttpRequest.newBuilder(uri).header("Authorization",credenciais.token("MECANICO",java.time.Instant.now())).header("Idempotency-Key",op.toString()).POST(HttpRequest.BodyPublishers.noBody()).build();
            assertEquals(403,client.send(forbidden,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(409,client.send(allowed,HttpResponse.BodyHandlers.discarding()).statusCode());
            try(var c=db.getConnection()){
                try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='AGUARDANDO_RETIRADA' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
                try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_RETIRADA' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
                try(var s=c.createStatement()){s.execute("ALTER TABLE os_outbox ADD CONSTRAINT falha_entrega CHECK (payload->>'assunto' IS DISTINCT FROM 'Atualização da OS: ENTREGUE') NOT VALID");}
            }
            try{assertEquals(503,client.send(allowed,HttpResponse.BodyHandlers.discarding()).statusCode());
                try(var c=db.getConnection();var q=c.prepareStatement("SELECT o.status,s.etapa,(SELECT count(*) FROM os_entregas WHERE os_id=o.id) FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id WHERE o.id=?")){q.setObject(1,os);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("AGUARDANDO_RETIRADA",r.getString(1));assertEquals("AGUARDANDO_RETIRADA",r.getString(2));assertEquals(0,r.getInt(3));}}
            }finally{try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox DROP CONSTRAINT falha_entrega");}}
            assertEquals(201,client.send(allowed,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(200,client.send(allowed,HttpResponse.BodyHandlers.discarding()).statusCode());
            var consulta=HttpRequest.newBuilder(uri).header("Authorization",token).GET().build();var resposta=client.send(consulta,HttpResponse.BodyHandlers.ofString());assertEquals(200,resposta.statusCode());var entrega=new ObjectMapper().readTree(resposta.body());assertEquals("ENCERRADA",entrega.path("statusEncerramento").asText());var entregueEm=java.time.Instant.parse(entrega.path("entregueEm").asText());var encerradoEm=java.time.Instant.parse(entrega.path("encerradoEm").asText());assertFalse(encerradoEm.isBefore(entregueEm));assertEquals(encerradoEm,repo.consultar(os).encerradoEm());
            var outra=HttpRequest.newBuilder(uri).header("Authorization",token).header("Idempotency-Key",UUID.randomUUID().toString()).POST(HttpRequest.BodyPublishers.noBody()).build();assertEquals(409,client.send(outra,HttpResponse.BodyHandlers.discarding()).statusCode());
            try(var c=db.getConnection();var q=c.prepareStatement("SELECT o.status,s.etapa,e.responsavel_id,(SELECT count(*) FROM os_historico WHERE saga_id=s.id AND acao='VEICULO_ENTREGUE'),b.payload->>'assunto',b.causation_id FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id JOIN os_entregas e ON e.os_id=o.id JOIN os_outbox b ON b.saga_id=s.id AND b.tipo='SolicitarNotificacao' WHERE o.id=?")){q.setObject(1,os);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("ENTREGUE",r.getString(1));assertEquals("ENTREGUE",r.getString(2));assertEquals(credenciais.autorizador().operadorId(java.util.List.of(token)),r.getObject(3,UUID.class));assertEquals(1,r.getInt(4));assertTrue(r.getString(5).contains("ENTREGUE"));assertEquals(op,r.getObject(6,UUID.class));assertFalse(r.next());}}
        }
    }
    @Test void entregasConcorrentesComMesmaChaveRegistramUmaVez()throws Exception{
        var db=banco();UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),op=UUID.randomUUID(),responsavel=UUID.randomUUID();new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7),1);
        try(var c=db.getConnection()){
            try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='AGUARDANDO_RETIRADA' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
            try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_RETIRADA' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
        }
        var repo=new EntregaOsRepository(db);var inicio=new CountDownLatch(1);var pool=Executors.newFixedThreadPool(2);
        try{var a=pool.submit(()->{inicio.await();return repo.entregar(os,op,responsavel);});var b=pool.submit(()->{inicio.await();return repo.entregar(os,op,responsavel);});inicio.countDown();assertNotEquals(a.get(),b.get());
            assertThrows(IllegalStateException.class,()->repo.entregar(os,op,UUID.randomUUID()));
            try(var c=db.getConnection();var q=c.prepareStatement("SELECT (SELECT count(*) FROM os_entregas WHERE saga_id=?),(SELECT count(*) FROM os_outbox WHERE saga_id=? AND tipo='SolicitarNotificacao')")){q.setObject(1,saga);q.setObject(2,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(1,r.getInt(1));assertEquals(1,r.getInt(2));}}
        }finally{pool.shutdownNow();}
    }
    private static HttpResponse<String> post(HttpClient client,ApiLocalOs api,String chave,String body)throws Exception{
        var req=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens")).header("Authorization",token).header("Content-Type","application/json").header("Idempotency-Key",chave).POST(HttpRequest.BodyPublishers.ofString(body)).build();
        return client.send(req,HttpResponse.BodyHandlers.ofString());
    }
}
