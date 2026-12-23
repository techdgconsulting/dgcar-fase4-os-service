package br.com.dgcar.os.adapter;

import br.com.dgcar.os.domain.DistribuicaoPecas;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class EvidenciaCancelamentoTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void exigeReservaConhecidaItensAprovadosEInterrupcoesResolvidas()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),cancelamento=UUID.randomUUID(),reserva=UUID.fromString("00000000-0000-0000-0000-000000000001"),reserva2=UUID.fromString("00000000-0000-0000-0000-000000000002"),aprovacao=UUID.randomUUID(),evento=UUID.randomUUID(),execucao=UUID.randomUUID(),comando=UUID.randomUUID(),operador=UUID.randomUUID(),op=UUID.randomUUID();new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7),1);
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_PECAS' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='INTERRUPCAO_CANCELAMENTO' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_cancelamentos(operacao_id,os_id,saga_id,responsavel_id,motivo,estado,cancelado_em) VALUES (?,?,?,?,'teste','REVISAO_OPERACIONAL',NULL)")){q.setObject(1,cancelamento);q.setObject(2,os);q.setObject(3,saga);q.setObject(4,operador);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload) VALUES (?,?,'SolicitarInterrupcao','{}')")){q.setObject(1,comando);q.setObject(2,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_cancelamento_interrupcoes(cancelamento_id,execucao_id,comando_id,estado) VALUES (?,?,?,'RECUSADA')")){q.setObject(1,cancelamento);q.setObject(2,execucao);q.setObject(3,comando);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aprovacoes(mensagem_id,saga_id,os_id,conteudo) VALUES (?,?,?,'{}')")){q.setObject(1,aprovacao);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_orcamentos_aprovados(saga_id,os_id,orcamento_id,orcamento_versao,mensagem_id,itens) VALUES (?,?,1,1,?,'[{\"pecaId\":10,\"quantidade\":2}]')")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,aprovacao);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_catalog(mensagem_id,saga_id,os_id,tipo,conteudo,resultado) VALUES (?,?,?,'PecasReservadas','{}','APLICADA')")){q.setObject(1,evento);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_reservas_confirmadas(saga_id,os_id,orcamento_id,orcamento_versao,reserva_id,operacao_id,mensagem_id) VALUES (?,?,1,1,?,?,?)")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,reserva);q.setObject(4,UUID.randomUUID());q.setObject(5,evento);q.executeUpdate();}
   UUID aprovacao2=UUID.randomUUID(),evento2=UUID.randomUUID();
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aprovacoes(mensagem_id,saga_id,os_id,conteudo) VALUES (?,?,?,'{}')")){q.setObject(1,aprovacao2);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_orcamentos_aprovados(saga_id,os_id,orcamento_id,orcamento_versao,mensagem_id,itens) VALUES (?,?,2,1,?,'[{\"pecaId\":20,\"quantidade\":1}]')")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,aprovacao2);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_catalog(mensagem_id,saga_id,os_id,tipo,conteudo,resultado) VALUES (?,?,?,'PecasReservadas','{}','APLICADA')")){q.setObject(1,evento2);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_reservas_confirmadas(saga_id,os_id,orcamento_id,orcamento_versao,reserva_id,operacao_id,mensagem_id) VALUES (?,?,2,1,?,?,?)")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,reserva2);q.setObject(4,UUID.randomUUID());q.setObject(5,evento2);q.executeUpdate();}
  }
  var repo=new EvidenciaCancelamentoRepository(db);var valido=List.of(new DistribuicaoPecas.Uso(reserva,List.of(new DistribuicaoPecas.Item(10,1))),new DistribuicaoPecas.Uso(reserva2,List.of()));
  assertThrows(IllegalArgumentException.class,()->repo.registrar(os,op,operador,"teste",List.of()));
  assertThrows(IllegalArgumentException.class,()->repo.registrar(os,op,operador,"teste",List.of(new DistribuicaoPecas.Uso(reserva,List.of(new DistribuicaoPecas.Item(10,3))))));
  assertThrows(IllegalArgumentException.class,()->repo.registrar(os,op,operador,"teste",List.of(new DistribuicaoPecas.Uso(UUID.randomUUID(),List.of()))));
  assertTrue(repo.registrar(os,op,operador,"teste",valido));assertFalse(repo.registrar(os,op,operador,"teste",valido));
  assertThrows(IllegalStateException.class,()->repo.registrar(os,op,operador,"outro",valido));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT estado,(SELECT count(*) FROM os_outbox WHERE saga_id=? AND tipo IN ('RegistrarUsoPecas','LiberarReserva')) FROM os_cancelamentos WHERE operacao_id=?")){q.setObject(1,saga);q.setObject(2,cancelamento);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("REVISAO_OPERACIONAL",r.getString(1));assertEquals(0,r.getInt(2));}}
  var revisao=new ConciliacaoRevisaoCancelamentoRepository(db);UUID inicio=UUID.randomUUID();assertTrue(revisao.iniciar(os,inicio,operador,"conciliar"));assertFalse(revisao.iniciar(os,inicio,operador,"conciliar"));assertThrows(IllegalStateException.class,()->revisao.iniciar(os,inicio,operador,"outro"));
  var baixa=evento(db,saga,os,cancelamento,"PecasBaixadas");var divergente=baixa.deepCopy().put("messageId",UUID.randomUUID().toString());
  divergente.withObject("payload").putArray("itens").addObject().put("pecaId",10).put("quantidade",2);revisao.receber(divergente);assertEquals("BAIXANDO",estado(db,cancelamento));
  revisao.receber(baixa);revisao.receber(baixa);assertEquals("LIBERANDO",estado(db,cancelamento));var liberado=evento(db,saga,os,cancelamento,"ReservaLiberada");revisao.receber(liberado);revisao.receber(liberado);assertEquals("LIBERANDO",estado(db,cancelamento));var ultima=evento(db,saga,os,cancelamento,"ReservaLiberada");
  try(var c=db.getConnection();var q=c.createStatement()){q.execute("ALTER TABLE os_historico ADD CONSTRAINT falha_revisao CHECK (acao <> 'CONCILIACAO_CANCELAMENTO_CONCLUIDA') NOT VALID");}
  try{assertThrows(java.sql.SQLException.class,()->revisao.receber(ultima));assertEquals("LIBERANDO",estado(db,cancelamento));}finally{try(var c=db.getConnection();var q=c.createStatement()){q.execute("ALTER TABLE os_historico DROP CONSTRAINT falha_revisao");}}
  revisao.receber(ultima);revisao.receber(ultima);assertEquals("LIBERADA",estado(db,cancelamento));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT estado,(SELECT etapa FROM os_sagas WHERE id=?),(SELECT count(*) FROM os_outbox WHERE saga_id=? AND tipo='SolicitarCobranca') FROM os_cancelamentos WHERE operacao_id=?")){q.setObject(1,saga);q.setObject(2,saga);q.setObject(3,cancelamento);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("AGUARDANDO_DECISAO_FINANCEIRA",r.getString(1));assertEquals("DECISAO_FINANCEIRA_CANCELAMENTO",r.getString(2));assertEquals(0,r.getInt(3));}}
  var decisao=new DecisaoFinanceiraCancelamentoRepository(db);UUID outra=UUID.randomUUID();assertTrue(decisao.registrar(os,outra,operador,"OUTRO","Análise do acordo",null));assertFalse(decisao.registrar(os,outra,operador,"OUTRO","Análise do acordo",null));assertThrows(IllegalStateException.class,()->decisao.registrar(os,outra,operador,"OUTRO","Outro motivo",null));
  UUID dispensa=UUID.randomUUID();try(var c=db.getConnection();var q=c.createStatement()){q.execute("ALTER TABLE os_outbox ADD CONSTRAINT falha_notificacao_dispensa CHECK (payload->>'assunto' IS DISTINCT FROM 'Atualização da OS: CANCELADA') NOT VALID");}
  try{assertThrows(java.sql.SQLException.class,()->decisao.registrar(os,dispensa,operador,"DISPENSAR","Dispensa aprovada",null));}finally{try(var c=db.getConnection();var q=c.createStatement()){q.execute("ALTER TABLE os_outbox DROP CONSTRAINT falha_notificacao_dispensa");}}
  assertTrue(decisao.registrar(os,dispensa,operador,"DISPENSAR","Dispensa aprovada",null));assertFalse(decisao.registrar(os,dispensa,operador,"DISPENSAR","Dispensa aprovada",null));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT estado,cancelado_em IS NOT NULL,(SELECT count(*) FROM os_cancelamento_decisoes_financeiras WHERE cancelamento_id=?),(SELECT count(*) FROM os_outbox WHERE saga_id=? AND tipo='SolicitarNotificacao') FROM os_cancelamentos WHERE operacao_id=?")){q.setObject(1,cancelamento);q.setObject(2,saga);q.setObject(3,cancelamento);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("CONCLUIDA",r.getString(1));assertTrue(r.getBoolean(2));assertEquals(2,r.getInt(3));assertEquals(1,r.getInt(4));}}
 }
 private static String estado(PGSimpleDataSource db,UUID cancelamento)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT estado FROM os_revisao_reservas WHERE cancelamento_id=? ORDER BY CASE WHEN estado='LIBERADA' THEN 1 ELSE 0 END,reserva_id LIMIT 1")){q.setObject(1,cancelamento);try(var r=q.executeQuery()){assertTrue(r.next());return r.getString(1);}}}
 private static com.fasterxml.jackson.databind.node.ObjectNode evento(PGSimpleDataSource db,UUID saga,UUID os,UUID cancelamento,String tipo)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT b.id,b.payload FROM os_revisao_reservas r JOIN os_outbox b ON b.id=r.comando_ativo WHERE r.cancelamento_id=?")){q.setObject(1,cancelamento);try(var r=q.executeQuery()){assertTrue(r.next());var json=new com.fasterxml.jackson.databind.ObjectMapper();var p=(com.fasterxml.jackson.databind.node.ObjectNode)json.readTree(r.getString(2));if(!p.has("itens"))p.putArray("itens");var n=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type",tipo).put("version",2).put("occurredAt","2026-01-01T00:00:00Z").put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",r.getObject(1,UUID.class).toString()).put("correlationId",cancelamento.toString());n.set("payload",p);return n;}}}
}
