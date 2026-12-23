package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConsumidorReposicaoRabbit {
 public static final String EXCHANGE="dgcar.eventos.v1",ROTA="catalog.reposicao.v1",FILA="os.catalog.reposicao.v1",FALHAS="os.catalog.reposicao.falhas.v1";
 private static final ObjectMapper JSON=new ObjectMapper();private final ConnectionFactory rabbit;private final ReposicaoSagaRepository repo;private final long timeout;
 public ConsumidorReposicaoRabbit(ConnectionFactory rabbit,ReposicaoSagaRepository repo,long timeout){this.rabbit=Objects.requireNonNull(rabbit);this.repo=Objects.requireNonNull(repo);if(timeout<=0)throw new IllegalArgumentException("Timeout inválido");this.timeout=timeout;}
 public static void declarar(Channel c)throws IOException{c.exchangeDeclare(EXCHANGE,"topic",true);c.queueDeclare(FILA,true,false,false,null);c.queueDeclare(FALHAS,true,false,false,null);c.queueBind(FILA,EXCHANGE,ROTA);}
 public boolean consumirUm()throws IOException,SQLException,TimeoutException,InterruptedException{
  try(var conexao=rabbit.newConnection();var canal=conexao.createChannel()){
   var entrega=canal.basicGet(FILA,false);if(entrega==null)return false;
   try{
    byte[] corpo=entrega.getBody();if(corpo.length>65536)throw new IllegalArgumentException("Mensagem excede limite");
    com.fasterxml.jackson.databind.JsonNode n;try{n=JSON.readTree(corpo);}catch(IOException ex){throw new IllegalArgumentException("JSON inválido",ex);}
    if(n==null||!"EstoqueReposto".equals(n.path("type").asText())||!n.path("version").isIntegralNumber()||n.path("version").intValue()!=1)throw new IllegalArgumentException("Evento inválido");
    var p=n.path("payload");if(!p.path("pecaId").isIntegralNumber()||!p.path("pecaId").canConvertToLong()||p.path("pecaId").longValue()<=0)throw new IllegalArgumentException("Peça inválida");
    UUID mensagem=UUID.fromString(n.path("messageId").asText()),operacao=UUID.fromString(p.path("operationId").asText());
    try{Instant.parse(n.path("occurredAt").asText());}catch(java.time.DateTimeException ex){throw new IllegalArgumentException("Instante inválido",ex);}
    repo.receber(mensagem,operacao,p.path("pecaId").longValue(),new String(corpo,StandardCharsets.UTF_8));
    canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);
   }catch(IllegalArgumentException ex){
    canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,exchange,key,props,body)->devolvida.set(true));
    canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").build(),entrega.getBody());canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);
   }
   return true;
  }
 }
}
