package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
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

@Testcontainers class DiagnosticoComplementarTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void complementoVazioRecebeItensSomenteParaDiagnosticoAtivo()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);var service=new AberturaOsService(db,Duration.ofDays(7),(a,b,c)->true);var ordem=service.abrir(UUID.randomUUID(),1,2,null,null,null,java.util.List.of());UUID comando=UUID.randomUUID(),op=UUID.randomUUID(),antigo=UUID.randomUUID();
  service.iniciarDiagnostico(UUID.randomUUID(),ordem.osId(),UUID.randomUUID());
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,correlation_id) VALUES (?,?,'SolicitarDiagnostico',jsonb_build_object('operationId',?::text),'c')")){q.setObject(1,comando);q.setObject(2,ordem.sagaId());q.setString(3,op.toString());q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_sagas SET solicitacao_diagnostico_id=?,diagnostico_orcamento_versao=2 WHERE id=?")){q.setObject(1,comando);q.setObject(2,ordem.sagaId());q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_diagnosticos_recebidos(mensagem_id,saga_id,os_id,conteudo,resultado) VALUES (?,?,?,jsonb_build_object('payload',jsonb_build_object('operationId',?::text)),'AGUARDANDO_ITENS')")){q.setObject(1,antigo);q.setObject(2,ordem.sagaId());q.setObject(3,ordem.osId());q.setString(4,UUID.randomUUID().toString());q.executeUpdate();}
  }
  UUID msg=UUID.randomUUID();String corpo="{\"correlationId\":\"c\",\"payload\":{\"operationId\":\""+op+"\",\"diagnosticoId\":\""+UUID.randomUUID()+"\",\"itens\":[]}}";new RecebimentoDiagnosticoRepository(db).registrar(msg,ordem.sagaId(),ordem.osId(),comando,op,corpo);
  assertTrue(service.adicionarItensDiagnostico(UUID.randomUUID(),ordem.osId(),java.util.List.of(new AberturaOsService.ItemInicial("PECA",8,1)),l->fotografias(l,"12")));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT causation_id FROM os_outbox WHERE saga_id=? AND tipo='ConsultarPrecos'")){q.setObject(1,ordem.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(msg,r.getObject(1,UUID.class));assertFalse(r.next());}}
 }
 @Test void itensNaExecucaoSaoAplicadosApenasAoOrcamentoComplementar()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var service=new AberturaOsService(db,Duration.ofDays(7),(a,b,c)->true);var ordem=service.abrir(UUID.randomUUID(),1,2,null,null,null,java.util.List.of());
  var inicial=java.util.List.of(new AberturaOsService.ItemInicial("PECA",9,1));assertTrue(service.adicionarItensDiagnostico(UUID.randomUUID(),ordem.osId(),inicial,l->fotografias(l,"8")));
  UUID execucao=UUID.randomUUID(),aceite=UUID.randomUUID();try(var c=db.getConnection()){
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='EM_EXECUCAO' WHERE id=?")){q.setObject(1,ordem.osId());q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='EXECUCAO' WHERE id=?")){q.setObject(1,ordem.sagaId());q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload) VALUES (?,?,'SolicitarOrcamento','{\"orcamentoVersao\":1}')")){q.setObject(1,UUID.randomUUID());q.setObject(2,ordem.sagaId());q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload) VALUES (?,?,'SolicitarExecucao',jsonb_build_object('operationId',?::text))")){q.setObject(1,aceite);q.setObject(2,ordem.sagaId());q.setString(3,execucao.toString());q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aceite_execucao(mensagem_id,conteudo,resultado) VALUES (?,jsonb_build_object('causationId',?::text),'APLICADA')")){q.setObject(1,UUID.randomUUID());q.setString(2,aceite.toString());q.executeUpdate();}
  }
  UUID chave=UUID.randomUUID();var complemento=java.util.List.of(new AberturaOsService.ItemInicial("PECA",8,2));assertTrue(service.adicionarItensDiagnostico(chave,ordem.osId(),complemento,l->fotografias(l,"12")));assertFalse(service.adicionarItensDiagnostico(chave,ordem.osId(),complemento,l->{throw new AssertionError();}));
  UUID op=UUID.randomUUID();assertTrue(new DiagnosticoComplementarRepository(db).solicitar(ordem.osId(),op,UUID.randomUUID(),"Nova necessidade"));assertThrows(IllegalStateException.class,()->service.adicionarItensDiagnostico(UUID.randomUUID(),ordem.osId(),complemento,l->fotografias(l,"12")));
  UUID pausa,comando,diagnosticoOp;try(var c=db.getConnection();var q=c.prepareStatement("SELECT p.comando_id,b.id,(b.payload->>'operationId')::uuid,(b.payload->>'permiteSemItens')::boolean FROM os_complemento_pausas p JOIN os_diagnosticos_complementares d ON d.operacao_id=p.complemento_id JOIN os_outbox b ON b.id=d.comando_id WHERE p.complemento_id=?")){q.setObject(1,op);try(var r=q.executeQuery()){assertTrue(r.next());pausa=r.getObject(1,UUID.class);comando=r.getObject(2,UUID.class);diagnosticoOp=r.getObject(3,UUID.class);assertTrue(r.getBoolean(4));}}
  var json=new com.fasterxml.jackson.databind.ObjectMapper();var evento=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","ExecucaoPausada").put("sagaId",ordem.sagaId().toString()).put("osId",ordem.osId().toString()).put("causationId",pausa.toString()).put("correlationId",op.toString());evento.putObject("payload").put("executionOperationId",execucao.toString());new PausaComplementoRepository(db).receber(evento);
  assertTrue(service.adicionarItensDiagnostico(UUID.randomUUID(),ordem.osId(),java.util.List.of(new AberturaOsService.ItemInicial("SERVICO",3,1)),l->fotografias(l,"20")));
  UUID mensagem=UUID.randomUUID(),diag=UUID.randomUUID();String resposta="{\"correlationId\":\""+op+"\",\"payload\":{\"operationId\":\""+diagnosticoOp+"\",\"diagnosticoId\":\""+diag+"\",\"itens\":[]}}";new RecebimentoDiagnosticoRepository(db).registrar(mensagem,ordem.sagaId(),ordem.osId(),comando,diagnosticoOp,resposta);
  UUID consulta,consultaOp;try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid,payload->'itens' FROM os_outbox WHERE saga_id=? AND tipo='ConsultarPrecos'")){q.setObject(1,ordem.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());consulta=r.getObject(1,UUID.class);consultaOp=r.getObject(2,UUID.class);var itens=json.readTree(r.getString(3));assertEquals(2,itens.size());assertEquals(8,itens.get(0).path("referenciaId").asInt());assertEquals(3,itens.get(1).path("referenciaId").asInt());}}
  String preco="""
   {"messageId":"%s","sagaId":"%s","osId":"%s","causationId":"%s","correlationId":"%s","payload":{"operationId":"%s","diagnosticoId":"%s","completo":true,"itens":[{"tipo":"PECA","referenciaId":8,"quantidade":2,"descricao":"Atual","precoUnitario":99,"versaoCatalogo":2},{"tipo":"SERVICO","referenciaId":3,"quantidade":1,"descricao":"Atual","precoUnitario":90,"versaoCatalogo":2}],"indisponiveis":[]}}
   """.formatted(UUID.randomUUID(),ordem.sagaId(),ordem.osId(),consulta,op,consultaOp,diag);new RespostaPrecosRepository(db).receber(json.readTree(preco));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT payload FROM os_outbox WHERE saga_id=? AND tipo='SolicitarOrcamento' AND payload->>'orcamentoVersao'='2'")){q.setObject(1,ordem.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());var itens=json.readTree(r.getString(1)).path("itens");assertEquals(2,itens.size());assertEquals(8,itens.get(0).path("referenciaId").asInt());assertEquals(12,itens.get(0).path("precoUnitario").asInt());assertEquals(3,itens.get(1).path("referenciaId").asInt());assertEquals(20,itens.get(1).path("precoUnitario").asInt());}}
 }
 private static java.util.List<AberturaOsService.PrecoInicial> fotografias(java.util.List<AberturaOsService.ItemInicial> itens,String preco){return itens.stream().map(i->new AberturaOsService.PrecoInicial(i.tipo(),i.referenciaId(),i.quantidade(),"Peça",new java.math.BigDecimal(preco),1)).toList();}
 @Test void solicitaUmaVezEProtegeContraEstadoOuConclusaoIncompativeis()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),execucao=UUID.randomUUID(),aceite=UUID.randomUUID();new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7),1);
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='EM_EXECUCAO' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='EXECUCAO' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload) VALUES (?,?,'SolicitarOrcamento','{\"orcamentoVersao\":3}')")){q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload) VALUES (?,?,'SolicitarExecucao',jsonb_build_object('operationId',?::text))")){q.setObject(1,aceite);q.setObject(2,saga);q.setString(3,execucao.toString());q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aceite_execucao(mensagem_id,conteudo,resultado) VALUES (?,jsonb_build_object('causationId',?::text),'APLICADA')")){q.setObject(1,UUID.randomUUID());q.setString(2,aceite.toString());q.executeUpdate();}
  }
  var cred=new CredenciaisTeste();String token=cred.token("ATENDENTE",Instant.now());var abertura=new AberturaOsService(db,Duration.ofDays(7),(a,b,c)->true);
  try(var api=ApiLocalOs.iniciar(abertura,0,cred.autorizador(),null,null,new CancelamentoOsRepository(db))){
   var http=HttpClient.newHttpClient();var uri=URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os+"/diagnostico-complementar");UUID op=UUID.randomUUID();
   var req=post(uri,token,op,"{\"motivo\":\"Nova necessidade\"}");var pool=java.util.concurrent.Executors.newFixedThreadPool(2);try{var inicio=new java.util.concurrent.CountDownLatch(1);var a=pool.submit(()->{inicio.await();return http.send(req,HttpResponse.BodyHandlers.discarding()).statusCode();});var b=pool.submit(()->{inicio.await();return http.send(req,HttpResponse.BodyHandlers.discarding()).statusCode();});inicio.countDown();assertEquals(java.util.Set.of(200,202),java.util.Set.of(a.get(),b.get()));}finally{pool.shutdownNow();}
   assertEquals(409,http.send(post(uri,token,op,"{\"motivo\":\"Outro motivo\"}"),HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(409,http.send(post(uri,token,UUID.randomUUID(),"{\"motivo\":\"Duplicado\"}"),HttpResponse.BodyHandlers.discarding()).statusCode());
   assertEquals(401,http.send(post(uri,null,UUID.randomUUID(),"{\"motivo\":\"Teste\"}"),HttpResponse.BodyHandlers.discarding()).statusCode());
  }
  UUID pausa,operacao;try(var c=db.getConnection();var q=c.prepareStatement("SELECT p.comando_id,p.complemento_id FROM os_complemento_pausas p JOIN os_diagnosticos_complementares d ON d.operacao_id=p.complemento_id JOIN os_sagas s ON s.id=d.saga_id JOIN os_outbox b ON b.id=d.comando_id WHERE s.id=? AND s.etapa='PAUSANDO_COMPLEMENTO' AND b.liberado=false")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());pausa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);}}
  var evento=new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","ExecucaoPausada").put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",pausa.toString()).put("correlationId",operacao.toString());evento.putObject("payload").put("executionOperationId",execucao.toString());new PausaComplementoRepository(db).receber(evento);
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT s.etapa,o.status,s.complemento,s.diagnostico_orcamento_versao,(SELECT count(*) FROM os_diagnosticos_complementares WHERE saga_id=s.id),(SELECT count(*) FROM os_outbox WHERE saga_id=s.id AND tipo='SolicitarDiagnostico' AND liberado),(SELECT count(*) FROM os_outbox WHERE saga_id=s.id AND tipo='SolicitarNotificacao') FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("DIAGNOSTICO",r.getString(1));assertEquals("EM_DIAGNOSTICO",r.getString(2));assertTrue(r.getBoolean(3));assertEquals(4,r.getInt(4));assertEquals(1,r.getInt(5));assertEquals(1,r.getInt(6));assertEquals(1,r.getInt(7));}}
  UUID novaExecucao=UUID.randomUUID(),novoComando=UUID.randomUUID();
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_APROVACAO' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='ACEITE_EXECUCAO',solicitacao_execucao=? WHERE id=?")){q.setObject(1,novaExecucao);q.setObject(2,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,correlation_id) VALUES (?,?,'SolicitarExecucao',jsonb_build_object('operationId',?::text,'orcamentoId',3,'orcamentoVersao',4),'teste')")){q.setObject(1,novoComando);q.setObject(2,saga);q.setString(3,novaExecucao.toString());q.executeUpdate();}
  }
  var aceiteNovo=new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","ExecucaoAceita").put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",novoComando.toString()).put("correlationId","teste");aceiteNovo.putObject("payload").put("operationId",novaExecucao.toString()).put("orcamentoId",3).put("orcamentoVersao",4);new AceiteExecucaoRepository(db).receber(aceiteNovo);
  UUID comandoRetomada;try(var c=db.getConnection();var q=c.prepareStatement("SELECT p.retomada_comando_id FROM os_complemento_pausas p JOIN os_sagas s ON s.id=? WHERE p.complemento_id=? AND s.etapa='RETOMANDO_COMPLEMENTO' AND p.estado='RETOMADA_PENDENTE'")){q.setObject(1,saga);q.setObject(2,operacao);try(var r=q.executeQuery()){assertTrue(r.next());comandoRetomada=r.getObject(1,UUID.class);}}
  var confirmacao=evento.deepCopy();confirmacao.put("messageId",UUID.randomUUID().toString()).put("type","ExecucaoRetomada").put("causationId",comandoRetomada.toString());confirmacao.with("payload").put("pauseCommandId",pausa.toString());new PausaComplementoRepository(db).receber(confirmacao);
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT s.etapa,o.status FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("EXECUCAO",r.getString(1));assertEquals("EM_EXECUCAO",r.getString(2));}}
  UUID outra=UUID.randomUUID(),outraSaga=UUID.randomUUID();new PostgresSagaRepository(db).criar(outra,outraSaga,Duration.ofDays(7),1);
  try(var c=db.getConnection()){try(var q=c.prepareStatement("UPDATE os_ordens SET status='EM_EXECUCAO' WHERE id=?")){q.setObject(1,outra);q.executeUpdate();}try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='EXECUCAO' WHERE id=?")){q.setObject(1,outraSaga);q.executeUpdate();}try(var q=c.prepareStatement("INSERT INTO os_inbox_fechamento(mensagem_id,conteudo,resultado) VALUES (?,jsonb_build_object('sagaId',?::text,'type','ExecucaoConcluida'),'RECONCILIAR')")){q.setObject(1,UUID.randomUUID());q.setString(2,outraSaga.toString());q.executeUpdate();}}
  assertThrows(IllegalStateException.class,()->new DiagnosticoComplementarRepository(db).solicitar(outra,UUID.randomUUID(),UUID.randomUUID(),"Conclusão pendente"));
 }
 private static HttpRequest post(URI uri,String token,UUID op,String body){var b=HttpRequest.newBuilder(uri).header("Content-Type","application/json").header("Idempotency-Key",op.toString());if(token!=null)b.header("Authorization",token);return b.POST(HttpRequest.BodyPublishers.ofString(body)).build();}
 @Test void recusaDeUmaPausaCompensaAsDemaisSemLiberarDiagnostico()throws Exception {
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),operacao=UUID.randomUUID();new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7),1);
  UUID[] execucoes={UUID.randomUUID(),UUID.randomUUID()};
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='EM_EXECUCAO' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='EXECUCAO' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload) VALUES (?,?,'SolicitarOrcamento','{\"orcamentoVersao\":1}')")){q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.executeUpdate();}
   for(UUID exec:execucoes){UUID cmd=UUID.randomUUID();try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload) VALUES (?,?,'SolicitarExecucao',jsonb_build_object('operationId',?::text))")){q.setObject(1,cmd);q.setObject(2,saga);q.setString(3,exec.toString());q.executeUpdate();}try(var q=c.prepareStatement("INSERT INTO os_inbox_aceite_execucao(mensagem_id,conteudo,resultado) VALUES (?,jsonb_build_object('causationId',?::text),'APLICADA')")){q.setObject(1,UUID.randomUUID());q.setString(2,cmd.toString());q.executeUpdate();}}
  }
  assertTrue(new DiagnosticoComplementarRepository(db).solicitar(os,operacao,UUID.randomUUID(),"Necessidade adicional"));
  var repo=new PausaComplementoRepository(db);var json=new com.fasterxml.jackson.databind.ObjectMapper();
  for(int i=0;i<2;i++){
   UUID comando;try(var c=db.getConnection();var q=c.prepareStatement("SELECT comando_id FROM os_complemento_pausas WHERE complemento_id=? AND execucao_id=?")){q.setObject(1,operacao);q.setObject(2,execucoes[i]);try(var r=q.executeQuery()){assertTrue(r.next());comando=r.getObject(1,UUID.class);}}
   var evento=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type",i==0?"ExecucaoPausada":"PausaRecusada").put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",comando.toString()).put("correlationId",operacao.toString());evento.putObject("payload").put("executionOperationId",execucoes[i].toString());repo.receber(evento);
   if(i==0)try(var c=db.getConnection();var q=c.prepareStatement("SELECT etapa FROM os_sagas WHERE id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){r.next();assertEquals("PAUSANDO_COMPLEMENTO",r.getString(1));}}
  }
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT s.etapa,o.status,(SELECT count(*) FROM os_outbox b WHERE b.saga_id=s.id AND b.tipo='SolicitarRetomada'),(SELECT count(*) FROM os_outbox b WHERE b.saga_id=s.id AND b.tipo='SolicitarDiagnostico' AND b.liberado) FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){r.next();assertEquals("REVISAO_PAUSA_COMPLEMENTO",r.getString(1));assertEquals("AGUARDANDO_CONCILIACAO",r.getString(2));assertEquals(1,r.getInt(3));assertEquals(0,r.getInt(4));}}
  UUID conclusao=UUID.randomUUID();try(var c=db.getConnection();var q=c.prepareStatement("INSERT INTO os_inbox_fechamento(mensagem_id,conteudo,resultado) VALUES (?,jsonb_build_object('messageId',?::text,'type','ExecucaoConcluida','sagaId',?::text,'osId',?::text),'RECONCILIAR')")){q.setObject(1,conclusao);q.setString(2,conclusao.toString());q.setString(3,saga.toString());q.setString(4,os.toString());q.executeUpdate();}
  var cred=new CredenciaisTeste();var abertura=new AberturaOsService(db,Duration.ofDays(7),(a,b,c)->true);
  try(var api=ApiLocalOs.iniciar(abertura,0,cred.autorizador(),null,null,new CancelamentoOsRepository(db))){
   var http=HttpClient.newHttpClient();var uri=URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os+"/diagnostico-complementar/pausas");
   assertEquals(401,http.send(HttpRequest.newBuilder(uri).GET().build(),HttpResponse.BodyHandlers.discarding()).statusCode());
   var response=http.send(HttpRequest.newBuilder(uri).header("Authorization",cred.token("ATENDENTE",Instant.now())).GET().build(),HttpResponse.BodyHandlers.ofString());assertEquals(200,response.statusCode());var dados=json.readTree(response.body());assertEquals("REVISAO_PAUSA_COMPLEMENTO",dados.path("etapa").asText());assertEquals(operacao.toString(),dados.path("complementoId").asText());assertFalse(dados.path("diagnosticoLiberado").asBoolean());assertEquals(2,dados.path("execucoes").size());assertEquals(conclusao.toString(),dados.path("conclusoes").get(0).path("mensagemId").asText());assertEquals("RECONCILIAR",dados.path("conclusoes").get(0).path("resultado").asText());
  }
 }
}
