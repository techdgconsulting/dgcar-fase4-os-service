package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class RecuperacaoPagamentoMigracaoTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 record Caso(UUID os,UUID saga,UUID charge,UUID event){}
 @Test void recuperaSomenteEvidenciasUnicasComCorrelacaoEComando()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());
  Flyway.configure().dataSource(db).target("18").load().migrate();
  var individual=criar(db,"valido",false,null);var consolidada=criar(db,"valido",true,null);
  var semEvento=criar(db,"sem_evento",false,null);var repetido=criar(db,"duplicado",false,null);
  var operacao=criar(db,"operacao",false,null);var correlacao=criar(db,"correlacao",true,null);
  var invalido=criar(db,"uuid_invalido",false,null);var valor=criar(db,"valor_invalido",false,null);
  var historia=criar(db,"sem_historico",false,null);var duplo=criar(db,"dois_fechamentos",true,null);
  UUID compartilhada=UUID.randomUUID();var primeiro=criar(db,"valido",false,compartilhada);var segundo=criar(db,"valido",true,compartilhada);
  var preexistente=criar(db,"preexistente",false,null);var reconciliar=criar(db,"reconciliar",false,null);var conflitoPendente=criar(db,"conflito_pendente",false,null);
  MigracoesOs.aplicar(db);MigracoesOs.aplicar(db);
  assertTrue(recuperada(db,individual));assertTrue(recuperada(db,consolidada));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT valor FROM os_controle_pagamento WHERE saga_id=?")){q.setObject(1,preexistente.saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(0,new java.math.BigDecimal("77.77").compareTo(r.getBigDecimal(1)));}}
  for(var caso:new Caso[]{semEvento,repetido,operacao,correlacao,invalido,valor,historia,duplo,primeiro,segundo,reconciliar,conflitoPendente})assertFalse(recuperada(db,caso),"Recuperação indevida para "+caso);
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT motivo FROM os_recuperacao_pagamento_pendente WHERE saga_id=?")){
   q.setObject(1,semEvento.saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("SEM_EVENTO_APLICADO",r.getString(1));}
   q.setObject(1,repetido.saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("EVENTOS_APLICADOS_MULTIPLOS",r.getString(1));}
   q.setObject(1,operacao.saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("EVIDENCIA_INSUFICIENTE_OU_CONFLITANTE",r.getString(1));}
  }
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT o.status,s.etapa,(SELECT count(*) FROM os_tentativas_pagamento WHERE saga_id=s.id),(SELECT count(*) FROM os_outbox WHERE saga_id=s.id AND tipo='SolicitarPagamento') FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=?")){
   q.setObject(1,individual.saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("AGUARDANDO_PAGAMENTO",r.getString(1));assertEquals("PAGAMENTO",r.getString(2));assertEquals(0,r.getInt(3));assertEquals(0,r.getInt(4));}
  }
  assertTrue(new PagamentoSagaRepository(db).solicitar(individual.os,UUID.randomUUID(),"approved"));
 }
 private static boolean recuperada(PGSimpleDataSource db,Caso caso)throws Exception{
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT os_id,cobranca_id,evento_cobranca_id,correlation_id,valor,operacao_ativa,comando_ativo FROM os_controle_pagamento WHERE saga_id=?")){q.setObject(1,caso.saga);try(var r=q.executeQuery()){if(!r.next())return false;assertEquals(caso.os,r.getObject(1,UUID.class));assertEquals(caso.charge,r.getObject(2,UUID.class));assertEquals(caso.event,r.getObject(3,UUID.class));assertEquals("corr",r.getString(4));assertEquals(0,new java.math.BigDecimal("42.50").compareTo(r.getBigDecimal(5)));assertNull(r.getObject(6));assertNull(r.getObject(7));return true;}}
 }
 private static Caso criar(PGSimpleDataSource db,String variant,boolean multiplo,UUID override)throws Exception{
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),charge=override==null?UUID.randomUUID():override,event=UUID.randomUUID(),command=UUID.randomUUID(),operation=UUID.randomUUID(),conclusion=UUID.randomUUID();new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7), 1);var mapper=new ObjectMapper();
  var n=mapper.createObjectNode().put("messageId",event.toString()).put("type","CobrancaApurada").put("version",1).put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",command.toString()).put("correlationId","correlacao".equals(variant)?"errada":"corr");var payload=n.putObject("payload").put("operationId",("operacao".equals(variant)?UUID.randomUUID():operation).toString()).put("cobrancaId","uuid_invalido".equals(variant)?"inválido":charge.toString());if("valor_invalido".equals(variant))payload.put("valor","não numérico");else payload.put("valor",new java.math.BigDecimal("42.50"));
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='PAGAMENTO',versao=1 WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_PAGAMENTO' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
   if(!"sem_historico".equals(variant))try(var q=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,1,'CobrancaApurada','AGUARDANDO_PAGAMENTO','PAGAMENTO')")){q.setObject(1,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_fechamento(mensagem_id,conteudo,resultado) VALUES (?,'{}','APLICADA')")){q.setObject(1,conclusion);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,versao) VALUES (?,?,'SolicitarCobranca',jsonb_build_object('operationId',?::text),'dgcar.comandos.v1',?,'corr',?)")){q.setObject(1,command);q.setObject(2,saga);q.setString(3,operation.toString());q.setString(4,multiplo?"billing.cobranca.solicitar.v3":"billing.cobranca.solicitar.v2");q.setInt(5,multiplo?3:2);q.executeUpdate();}
   String table=multiplo?"INSERT INTO os_fechamentos_multiplos(saga_id,os_id,conclusao_id,correlation_id,etapa) VALUES (?,?,?,'corr','PAGAMENTO')":"INSERT INTO os_fechamentos(saga_id,os_id,conclusao_id,orcamento_id,orcamento_versao,correlation_id,etapa) VALUES (?,?,?,1,1,'corr','PAGAMENTO')";
   try(var q=c.prepareStatement(table)){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,conclusion);q.executeUpdate();}
   if("dois_fechamentos".equals(variant))try(var q=c.prepareStatement("INSERT INTO os_fechamentos(saga_id,os_id,conclusao_id,orcamento_id,orcamento_versao,correlation_id,etapa) VALUES (?,?,?,1,1,'corr','PAGAMENTO')")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,UUID.randomUUID());q.executeUpdate();}
   if(!"sem_evento".equals(variant))try(var q=c.prepareStatement("INSERT INTO os_inbox_resultado_cobranca(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),?)")){q.setObject(1,event);q.setString(2,n.toString());q.setString(3,"reconciliar".equals(variant)?"RECONCILIAR":"APLICADA");q.executeUpdate();}
   if("duplicado".equals(variant)){UUID other=UUID.randomUUID();n.put("messageId",other.toString());try(var q=c.prepareStatement("INSERT INTO os_inbox_resultado_cobranca(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'APLICADA')")){q.setObject(1,other);q.setString(2,n.toString());q.executeUpdate();}}
   if("conflito_pendente".equals(variant)){UUID other=UUID.randomUUID();n.put("messageId",other.toString());try(var q=c.prepareStatement("INSERT INTO os_inbox_resultado_cobranca(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR')")){q.setObject(1,other);q.setString(2,n.toString());q.executeUpdate();}}
   if("preexistente".equals(variant))try(var q=c.prepareStatement("INSERT INTO os_controle_pagamento(saga_id,os_id,cobranca_id,evento_cobranca_id,correlation_id,valor) VALUES (?,?,?,?,'corr',77.77)")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,charge);q.setObject(4,event);q.executeUpdate();}
  }
  return new Caso(os,saga,charge,event);
 }
}
