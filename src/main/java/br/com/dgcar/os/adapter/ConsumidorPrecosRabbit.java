package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConsumidorPrecosRabbit {
    public static final String EXCHANGE="dgcar.eventos.v1",ROTA="catalog.precos.v2",FILA="os.catalog.precos.v2",FALHAS="os.catalog.precos.falhas.v2";
    private static final ObjectMapper JSON=new ObjectMapper();
    private final ConnectionFactory rabbit;private final RespostaPrecosRepository repo;private final long timeout;
    public ConsumidorPrecosRabbit(ConnectionFactory rabbit,RespostaPrecosRepository repo,long timeout){this.rabbit=java.util.Objects.requireNonNull(rabbit);this.repo=java.util.Objects.requireNonNull(repo);if(timeout<=0)throw new IllegalArgumentException("Timeout inválido");this.timeout=timeout;}
    public static void declarar(Channel c)throws IOException{c.exchangeDeclare(EXCHANGE,"topic",true);c.queueDeclare(FILA,true,false,false,null);c.queueDeclare(FALHAS,true,false,false,null);c.queueBind(FILA,EXCHANGE,ROTA);}
    public boolean consumirUm()throws IOException,SQLException,TimeoutException,InterruptedException{
        try(var conn=rabbit.newConnection();var c=conn.createChannel()){
            var entrega=c.basicGet(FILA,false);if(entrega==null)return false;
            try{
                if(entrega.getBody().length>1048576)throw new IllegalArgumentException("Evento excede limite");
                JsonNode n;
                try { n=JSON.readTree(entrega.getBody()); }
                catch (IOException e) { throw new IllegalArgumentException("JSON inválido",e); }
                if(!"PrecosConsultados".equals(texto(n,"type"))||!n.path("version").isIntegralNumber()||n.path("version").intValue()!=2)throw new IllegalArgumentException("Tipo inválido");
                for(String campo:new String[]{"messageId","sagaId","osId","causationId"})UUID.fromString(texto(n,campo));
                Instant.parse(texto(n,"occurredAt"));texto(n,"correlationId");
                repo.receber(n);c.basicAck(entrega.getEnvelope().getDeliveryTag(),false);
            }catch(IllegalArgumentException|java.time.DateTimeException e){
                c.confirmSelect();var devolvida=new AtomicBoolean();c.addReturnListener((code,text,ex,key,props,body)->devolvida.set(true));
                c.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").build(),entrega.getBody());
                c.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Fila de falhas indisponível");c.basicAck(entrega.getEnvelope().getDeliveryTag(),false);
            }
            return true;
        }
    }
    private static String texto(JsonNode n,String campo){if(n==null||!n.path(campo).isTextual()||n.path(campo).textValue().isBlank())throw new IllegalArgumentException("Campo inválido: "+campo);return n.path(campo).textValue();}
}
