package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConsumidorCatalogRabbit {
    public static final String EXCHANGE="dgcar.eventos.v1", ROTA="catalog.estoque.v2", FILA="os.catalog.respostas.v2", FALHAS="os.catalog.falhas.v2";
    private static final ObjectMapper JSON=new ObjectMapper();
    private final ConnectionFactory rabbit;
    private final RespostaCatalogRepository repo;
    private final Clock clock;
    private final long timeout;
    public ConsumidorCatalogRabbit(ConnectionFactory rabbit, RespostaCatalogRepository repo, Clock clock, long timeout) {
        this.rabbit=java.util.Objects.requireNonNull(rabbit); this.repo=java.util.Objects.requireNonNull(repo); this.clock=java.util.Objects.requireNonNull(clock);
        if(timeout<=0) throw new IllegalArgumentException("Timeout inválido"); this.timeout=timeout;
    }
    public static void declarar(Channel canal) throws IOException {
        canal.exchangeDeclare(EXCHANGE,"topic",true); canal.queueDeclare(FILA,true,false,false,null); canal.queueDeclare(FALHAS,true,false,false,null);
        canal.queueBind(FILA,EXCHANGE,ROTA);
    }
    public boolean consumirUm() throws IOException, TimeoutException, SQLException, InterruptedException {
        try (var conexao=rabbit.newConnection(); var canal=conexao.createChannel()) {
            var entrega=canal.basicGet(FILA,false); if(entrega==null) return false;
            try {
                byte[] corpo=entrega.getBody();
                if(corpo.length>65536) throw new IllegalArgumentException("Mensagem excede o limite");
                JsonNode raiz;
                try { raiz=JSON.readTree(corpo); } catch (IOException ex) { throw new IllegalArgumentException("JSON inválido",ex); }
                String tipo=texto(raiz,"type");
                if ("PecasReservadas".equals(tipo) || "EstoqueInsuficiente".equals(tipo)) repo.processar(decodificar(raiz,corpo,tipo));
                else if (!"PecasBaixadas".equals(tipo) && !"ReservaLiberada".equals(tipo)) throw new IllegalArgumentException("Tipo não suportado");
                canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);
            } catch (IllegalArgumentException ex) {
                canal.confirmSelect(); var devolvida=new AtomicBoolean();
                canal.addReturnListener((code,text,exchange,key,props,body)->devolvida.set(true));
                canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").build(),entrega.getBody());
                canal.waitForConfirmsOrDie(timeout); if(devolvida.get()) throw new IOException("Fila de falhas indisponível");
                canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);
            }
            return true;
        }
    }
    private RespostaCatalogRepository.Resposta decodificar(JsonNode n, byte[] corpo, String tipo) {
        try {
            if (!n.path("version").isIntegralNumber() || n.path("version").intValue()!=2) throw new IllegalArgumentException("Versão inválida");
            UUID mensagem=UUID.fromString(texto(n,"messageId")), saga=UUID.fromString(texto(n,"sagaId")), os=UUID.fromString(texto(n,"osId"));
            Instant.parse(texto(n,"occurredAt")); String correlacao=texto(n,"correlationId"); JsonNode p=n.path("payload");
            UUID operacao=UUID.fromString(texto(p,"operationId")); UUID reserva="PecasReservadas".equals(tipo)?UUID.fromString(texto(p,"reservaId")):null;
            if(!p.path("orcamentoId").isIntegralNumber() || !p.path("orcamentoId").canConvertToLong() || p.path("orcamentoId").longValue()<=0
               || !p.path("orcamentoVersao").isIntegralNumber() || !p.path("orcamentoVersao").canConvertToInt() || p.path("orcamentoVersao").intValue()<=0)
                throw new IllegalArgumentException("Orçamento inválido");
            return new RespostaCatalogRepository.Resposta(mensagem,saga,os,tipo,operacao,reserva,p.path("orcamentoId").longValue(),p.path("orcamentoVersao").intValue(),correlacao,clock.instant(),new String(corpo,StandardCharsets.UTF_8));
        } catch (java.time.DateTimeException ex) { throw new IllegalArgumentException("Instante inválido",ex); }
    }
    private static String texto(JsonNode n,String campo) {
        if(n==null || !n.path(campo).isTextual() || n.path(campo).textValue().isBlank()) throw new IllegalArgumentException("Campo inválido: "+campo);
        return n.path(campo).textValue();
    }
}
