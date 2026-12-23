package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.*;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/** Recebe os resultados da coordenação e preserva eventos ainda não correlacionados. */
public final class ConsumidorPausaRabbit {
 public static final String EXCHANGE="dgcar.eventos.v1",ROTA="execution.pausa.v1",FILA="os.execution.pausas.v1",FALHAS="os.execution.pausas.falhas.v1";
 private static final ObjectMapper JSON=new ObjectMapper();
 private final ConnectionFactory rabbit;private final PausaComplementoRepository repo;private final long timeout;
 public ConsumidorPausaRabbit(ConnectionFactory rabbit,PausaComplementoRepository repo,long timeout){this.rabbit=Objects.requireNonNull(rabbit);this.repo=Objects.requireNonNull(repo);if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
 public static void declarar(Channel canal)throws IOException {canal.exchangeDeclare(EXCHANGE,"topic",true);canal.queueDeclare(FILA,true,false,false,null);canal.queueDeclare(FALHAS,true,false,false,null);canal.queueBind(FILA,EXCHANGE,ROTA);}
 public boolean consumirUm()throws IOException,TimeoutException,InterruptedException,SQLException {
  try(var conexao=rabbit.newConnection();var canal=conexao.createChannel()) {
   var entrega=canal.basicGet(FILA,false);if(entrega==null)return false;
   try{processar(entrega.getBody());canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
   catch(IllegalArgumentException ex){canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,exchange,key,props,body)->devolvida.set(true));canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2).build(),entrega.getBody());canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
   return true;
  }
 }
 private void processar(byte[] corpo)throws SQLException {
  if(corpo.length>65536)throw new IllegalArgumentException("Evento excede limite");
  try {var n=JSON.readTree(corpo);if(n==null||!n.path("version").isIntegralNumber()||n.path("version").intValue()!=1)throw new IllegalArgumentException("Versão inválida");
   String tipo=texto(n,"type");if(!java.util.Set.of("ExecucaoPausada","PausaRecusada","ExecucaoRetomada","RetomadaRecusada").contains(tipo))throw new IllegalArgumentException("Tipo inválido");
   UUID.fromString(texto(n,"messageId"));UUID.fromString(texto(n,"sagaId"));UUID.fromString(texto(n,"osId"));UUID.fromString(texto(n,"causationId"));UUID.fromString(texto(n.path("payload"),"executionOperationId"));Instant.parse(texto(n,"occurredAt"));if(texto(n,"correlationId").length()>128)throw new IllegalArgumentException("Correlação inválida");
   if(tipo.endsWith("Recusada")&&!java.util.Set.of("EXECUCAO_CONCLUIDA","EXECUCAO_INTERROMPIDA").contains(texto(n.path("payload"),"motivo")))throw new IllegalArgumentException("Motivo inválido");
   if(tipo.startsWith("Retomada")||"ExecucaoRetomada".equals(tipo))UUID.fromString(texto(n.path("payload"),"pauseCommandId"));
   repo.receber(n);
  }catch(SQLException|IllegalArgumentException ex){throw ex;}catch(IOException|java.time.DateTimeException ex){throw new IllegalArgumentException("Evento inválido",ex);}
 }
 private static String texto(JsonNode n,String campo){if(!n.path(campo).isTextual()||n.path(campo).asText().isBlank())throw new IllegalArgumentException("Campo inválido: "+campo);return n.path(campo).asText();}
}
