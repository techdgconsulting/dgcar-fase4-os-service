package br.com.dgcar.os.adapter;
import com.fasterxml.jackson.databind.*;
import com.rabbitmq.client.*;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConsumidorInterrupcaoRabbit {
 public static final String EXCHANGE="dgcar.eventos.v1",ROTA="execution.interrupcao.v1",FILA="os.execution.interrupcoes.v1",FALHAS="os.execution.interrupcoes.falhas.v1";
 private static final ObjectMapper JSON=new ObjectMapper();private final ConnectionFactory rabbit;private final InterrupcaoCancelamentoRepository repo;private final long timeout;
 public ConsumidorInterrupcaoRabbit(ConnectionFactory rabbit,InterrupcaoCancelamentoRepository repo,long timeout){this.rabbit=Objects.requireNonNull(rabbit);this.repo=Objects.requireNonNull(repo);if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
 public static void declarar(Channel c)throws IOException{c.exchangeDeclare(EXCHANGE,"topic",true);c.queueDeclare(FILA,true,false,false,null);c.queueDeclare(FALHAS,true,false,false,null);c.queueBind(FILA,EXCHANGE,ROTA);}
 public boolean consumirUm()throws IOException,TimeoutException,InterruptedException,SQLException{
  try(var c=rabbit.newConnection();var canal=c.createChannel()){var entrega=canal.basicGet(FILA,false);if(entrega==null)return false;
   try{processar(entrega.getBody());canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
   catch(IllegalArgumentException e){canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,exchange,key,props,body)->devolvida.set(true));canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2).build(),entrega.getBody());canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}return true;
  }
 }
 private void processar(byte[] corpo)throws SQLException{
  if(corpo.length>65536)throw new IllegalArgumentException("Evento excede limite");
  try{var n=JSON.readTree(corpo);if(n==null||!("ExecucaoInterrompida".equals(texto(n,"type"))||"InterrupcaoRecusada".equals(texto(n,"type")))||!n.path("version").isIntegralNumber()||n.path("version").intValue()!=1)throw new IllegalArgumentException("Evento inválido");
   if("InterrupcaoRecusada".equals(n.path("type").asText())&&!"EXECUCAO_CONCLUIDA".equals(texto(n.path("payload"),"motivo")))throw new IllegalArgumentException("Motivo inválido");
   UUID.fromString(texto(n,"messageId"));UUID.fromString(texto(n,"sagaId"));UUID.fromString(texto(n,"osId"));UUID.fromString(texto(n,"causationId"));UUID.fromString(texto(n.path("payload"),"executionOperationId"));Instant.parse(texto(n,"occurredAt"));if(texto(n,"correlationId").length()>128)throw new IllegalArgumentException("Correlação inválida");repo.receber(n);
  }catch(SQLException|IllegalArgumentException e){throw e;}catch(IOException|java.time.DateTimeException e){throw new IllegalArgumentException("Evento inválido",e);}
 }
 private static String texto(JsonNode n,String campo){if(!n.path(campo).isTextual()||n.path(campo).asText().isBlank())throw new IllegalArgumentException("Campo inválido");return n.path(campo).asText();}
}
