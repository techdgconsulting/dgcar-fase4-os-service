package br.com.dgcar.os.adapter;
import com.fasterxml.jackson.databind.*;
import com.rabbitmq.client.*;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConsumidorAceiteExecucaoRabbit {
 public static final String EXCHANGE="dgcar.eventos.v1",ROTA="execution.execucao.v2",FILA="os.execution.aceites.v2",FALHAS="os.execution.aceites.falhas.v2";
 private static final ObjectMapper JSON=new ObjectMapper();private final ConnectionFactory rabbit;private final AceiteExecucaoRepository repo;private final long timeout;
 public ConsumidorAceiteExecucaoRabbit(ConnectionFactory rabbit,AceiteExecucaoRepository repo,long timeout){this.rabbit=Objects.requireNonNull(rabbit);this.repo=Objects.requireNonNull(repo);if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
 public static void declarar(Channel c)throws IOException{c.exchangeDeclare(EXCHANGE,"topic",true);c.queueDeclare(FILA,true,false,false,null);c.queueDeclare(FALHAS,true,false,false,null);c.queueBind(FILA,EXCHANGE,ROTA);}
 public boolean consumirUm()throws IOException,TimeoutException,InterruptedException,SQLException{
  try(var c=rabbit.newConnection();var canal=c.createChannel()){
   var entrega=canal.basicGet(FILA,false);if(entrega==null)return false;
   try{processar(entrega.getBody());canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
   catch(IllegalArgumentException ex){canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,exchange,key,props,body)->devolvida.set(true));canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2).build(),entrega.getBody());canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}return true;
  }
 }
 private void processar(byte[] corpo)throws SQLException{
  if(corpo.length>65536)throw new IllegalArgumentException("Evento excede limite");
  try{var n=JSON.readTree(corpo);if(n==null||!"ExecucaoAceita".equals(texto(n,"type"))||!n.path("version").isIntegralNumber()||n.path("version").intValue()!=2)throw new IllegalArgumentException("Evento inválido");
   UUID.fromString(texto(n,"messageId"));UUID.fromString(texto(n,"sagaId"));UUID.fromString(texto(n,"osId"));UUID.fromString(texto(n,"causationId"));Instant.parse(texto(n,"occurredAt"));String correlacao=texto(n,"correlationId");if(correlacao.length()>128)throw new IllegalArgumentException("Correlação inválida");
   var p=n.path("payload");UUID.fromString(texto(p,"operationId"));numero(p,"orcamentoId");long versao=numero(p,"orcamentoVersao");if(versao>Integer.MAX_VALUE)throw new IllegalArgumentException("Versão inválida");if(p.hasNonNull("reservaId"))UUID.fromString(texto(p,"reservaId"));repo.receber(n);
  }catch(SQLException e){throw e;}catch(IllegalArgumentException e){throw e;}catch(IOException|java.time.DateTimeException e){throw new IllegalArgumentException("Evento inválido",e);}
 }
 private static String texto(JsonNode n,String c){if(!n.path(c).isTextual()||n.path(c).asText().isBlank())throw new IllegalArgumentException("Campo inválido");return n.path(c).asText();}
 private static long numero(JsonNode n,String c){var v=n.path(c);if(!v.isIntegralNumber()||!v.canConvertToLong()||v.longValue()<=0)throw new IllegalArgumentException("Número inválido");return v.longValue();}
}
