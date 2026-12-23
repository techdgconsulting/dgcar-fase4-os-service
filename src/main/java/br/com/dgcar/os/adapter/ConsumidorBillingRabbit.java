package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AprovacaoOrcamentoService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConsumidorBillingRabbit {
    public static final String EXCHANGE="dgcar.eventos.v1", ROTA="billing.orcamento.v2", FILA="os.billing.aprovacoes.v2", FALHAS="os.billing.falhas.v2";
    private static final ObjectMapper JSON=new ObjectMapper();
    private final ConnectionFactory rabbit;private final AprovacaoOrcamentoService service;private final PostgresSagaRepository repo;private final long timeout;
    public ConsumidorBillingRabbit(ConnectionFactory rabbit,AprovacaoOrcamentoService service,PostgresSagaRepository repo,long timeout){this.rabbit=Objects.requireNonNull(rabbit);this.service=Objects.requireNonNull(service);this.repo=Objects.requireNonNull(repo);if(timeout<=0)throw new IllegalArgumentException("Timeout inválido");this.timeout=timeout;}
    public static void declarar(Channel c)throws IOException{c.exchangeDeclare(EXCHANGE,"topic",true);c.queueDeclare(FILA,true,false,false,null);c.queueDeclare(FALHAS,true,false,false,null);c.queueBind(FILA,EXCHANGE,ROTA);}
    public boolean consumirUm() throws IOException,TimeoutException,SQLException,InterruptedException {
        try(var conn=rabbit.newConnection();var canal=conn.createChannel()) {
            var entrega=canal.basicGet(FILA,false);if(entrega==null)return false;
            try {
                processar(entrega.getBody());
                canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);
            }
            catch(IllegalArgumentException|IllegalStateException e){
                canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,exchange,key,props,body)->devolvida.set(true));
                canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").build(),entrega.getBody());
                canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);
            }return true;
        }
    }
    public boolean processar(byte[] corpo)throws SQLException{
        return processarEvento(corpo,service,repo);
    }
    public static boolean processarEvento(byte[] corpo,AprovacaoOrcamentoService service,PostgresSagaRepository repo)throws SQLException{
        Objects.requireNonNull(service);Objects.requireNonNull(repo);
        var evento=decodificar(corpo);
        if("OrcamentoGerado".equals(evento.tipo())){
            boolean resultado=repo.registrarOrcamentoGerado(evento.aprovacao(),evento.causa(),evento.conteudo());
            for(String pendente:repo.vencimentosPendentes(evento.aprovacao().mensagemId())){var dados=pendente.getBytes(java.nio.charset.StandardCharsets.UTF_8);var anterior=decodificar(dados);try{processarEvento(dados,service,repo);}catch(IllegalArgumentException|IllegalStateException ex){repo.divergirVencimentoPendente(anterior.aprovacao().mensagemId());}}
            return resultado;
        }
        if("OrcamentoVencido".equals(evento.tipo())){
            boolean resultado;
            try{resultado=repo.registrarVencimento(evento.aprovacao(),evento.causa(),evento.conteudo());}
            catch(PostgresSagaRepository.AguardandoGeracao ex){
                repo.guardarVencimentoPendente(evento.aprovacao().mensagemId(),evento.causa(),evento.conteudo());
                try{resultado=repo.registrarVencimento(evento.aprovacao(),evento.causa(),evento.conteudo());}catch(PostgresSagaRepository.AguardandoGeracao aindaPendente){return false;}catch(IllegalArgumentException|IllegalStateException divergente){repo.divergirVencimentoPendente(evento.aprovacao().mensagemId());return false;}
            }
            repo.removerVencimentoPendente(evento.aprovacao().mensagemId());return resultado;
        }
        if("OrcamentoRecusado".equals(evento.tipo()))return service.recusar(evento.aprovacao());
        return service.aprovar(evento.aprovacao());
    }
    private record Evento(String tipo,AprovacaoOrcamentoService.Aprovacao aprovacao,UUID causa,String conteudo) { }
    private static Evento decodificar(byte[] corpo){
        if(corpo.length>65536)throw new IllegalArgumentException("Mensagem excede limite");
        try {
            JsonNode n=JSON.readTree(corpo);String tipo=texto(n,"type");if((!"OrcamentoAprovado".equals(tipo)&&!"OrcamentoGerado".equals(tipo)&&!"OrcamentoRecusado".equals(tipo)&&!"OrcamentoVencido".equals(tipo))||!n.path("version").isIntegralNumber()||n.path("version").intValue()!=2)throw new IllegalArgumentException("Tipo ou versão inválidos");
            UUID mensagem=UUID.fromString(texto(n,"messageId")),saga=UUID.fromString(texto(n,"sagaId")),os=UUID.fromString(texto(n,"osId"));
            Instant.parse(texto(n,"occurredAt"));String correlacao=texto(n,"correlationId");JsonNode p=n.path("payload");
            long orcamento=numero(p,"orcamentoId"),versao=numero(p,"orcamentoVersao");if(versao>Integer.MAX_VALUE)throw new IllegalArgumentException("Versão inválida");
            JsonNode array=p.path("itens");if(!array.isArray()||array.size()>1000)throw new IllegalArgumentException("Itens inválidos");
            var itens=new ArrayList<AprovacaoOrcamentoService.Item>();for(var i:array){long quantidade=numero(i,"quantidade");if(quantidade>Integer.MAX_VALUE)throw new IllegalArgumentException("Quantidade inválida");itens.add(new AprovacaoOrcamentoService.Item(numero(i,"pecaId"),(int)quantidade));}
            UUID causa=("OrcamentoGerado".equals(tipo)||"OrcamentoVencido".equals(tipo))?UUID.fromString(texto(n,"causationId")):null;
            return new Evento(tipo,new AprovacaoOrcamentoService.Aprovacao(mensagem,saga,os,orcamento,(int)versao,correlacao,itens),causa,n.toString());
        }catch(IllegalArgumentException e){throw e;}catch(Exception e){throw new IllegalArgumentException("Mensagem inválida",e);}
    }
    private static String texto(JsonNode n,String campo){if(n==null||!n.path(campo).isTextual()||n.path(campo).textValue().isBlank())throw new IllegalArgumentException("Campo inválido: "+campo);return n.path(campo).textValue();}
    private static long numero(JsonNode n,String campo){var v=n.path(campo);if(!v.isIntegralNumber()||!v.canConvertToLong()||v.longValue()<=0)throw new IllegalArgumentException("Campo inválido: "+campo);return v.longValue();}
}
