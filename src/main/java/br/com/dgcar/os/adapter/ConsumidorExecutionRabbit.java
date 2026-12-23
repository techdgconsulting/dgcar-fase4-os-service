package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Instant;
import java.util.HashSet;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConsumidorExecutionRabbit {
    public static final String EXCHANGE="dgcar.eventos.v1",ROTA="execution.diagnostico.v2",FILA="os.execution.diagnostico.v2",FALHAS="os.execution.falhas.v2";
    private static final ObjectMapper JSON=new ObjectMapper();
    private final ConnectionFactory rabbit;private final RecebimentoDiagnosticoRepository repo;private final long timeout;
    public ConsumidorExecutionRabbit(ConnectionFactory rabbit,RecebimentoDiagnosticoRepository repo,long timeout){this.rabbit=Objects.requireNonNull(rabbit);this.repo=Objects.requireNonNull(repo);if(timeout<=0)throw new IllegalArgumentException("Timeout inválido");this.timeout=timeout;}
    public static void declarar(Channel c)throws IOException{c.exchangeDeclare(EXCHANGE,"topic",true);c.queueDeclare(FILA,true,false,false,null);c.queueDeclare(FALHAS,true,false,false,null);c.queueBind(FILA,EXCHANGE,ROTA);}
    public boolean consumirUm()throws IOException,TimeoutException,InterruptedException,SQLException{
        try(var c=rabbit.newConnection();var canal=c.createChannel()){
            var entrega=canal.basicGet(FILA,false);if(entrega==null)return false;
            try{processar(entrega.getBody());canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
            catch(IllegalArgumentException e){canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,ex,key,props,body)->devolvida.set(true));
                canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").build(),entrega.getBody());canal.waitForConfirmsOrDie(timeout);
                if(devolvida.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
            return true;
        }
    }
    private void processar(byte[] corpo)throws SQLException{
        if(corpo.length>65536)throw new IllegalArgumentException("Evento excede limite");
        try {
            JsonNode n=JSON.readTree(corpo);if(n==null||!"DiagnosticoRegistrado".equals(texto(n,"type"))||!n.path("version").isIntegralNumber()||n.path("version").intValue()!=2)throw new IllegalArgumentException("Tipo ou versão inválidos");
            UUID mensagem=UUID.fromString(texto(n,"messageId")),saga=UUID.fromString(texto(n,"sagaId")),os=UUID.fromString(texto(n,"osId")),causa=UUID.fromString(texto(n,"causationId"));
            Instant.parse(texto(n,"occurredAt"));texto(n,"correlationId");JsonNode p=n.path("payload");UUID operacao=UUID.fromString(texto(p,"operationId"));UUID.fromString(texto(p,"diagnosticoId"));
            JsonNode itens=p.path("itens");if(!itens.isArray()||itens.size()>1000)throw new IllegalArgumentException("Itens inválidos");var unicos=new HashSet<String>();
            for(JsonNode i:itens){String tipo=texto(i,"tipo");if(!"PECA".equals(tipo)&&!"SERVICO".equals(tipo))throw new IllegalArgumentException("Tipo inválido");long id=numero(i,"referenciaId"),quantidade=numero(i,"quantidade");if(quantidade>Integer.MAX_VALUE||!unicos.add(tipo+":"+id))throw new IllegalArgumentException("Item inválido");}
            repo.registrar(mensagem,saga,os,causa,operacao,new String(corpo,StandardCharsets.UTF_8));
        }catch(SQLException e){throw e;}catch(IllegalArgumentException e){throw e;}catch(IOException|java.time.DateTimeException e){throw new IllegalArgumentException("Evento inválido",e);}
    }
    private static String texto(JsonNode n,String campo){if(n==null||!n.path(campo).isTextual()||n.path(campo).textValue().isBlank())throw new IllegalArgumentException("Campo inválido: "+campo);return n.path(campo).textValue();}
    private static long numero(JsonNode n,String campo){var v=n.path(campo);if(!v.isIntegralNumber()||!v.canConvertToLong()||v.longValue()<=0)throw new IllegalArgumentException("Campo inválido: "+campo);return v.longValue();}
}
