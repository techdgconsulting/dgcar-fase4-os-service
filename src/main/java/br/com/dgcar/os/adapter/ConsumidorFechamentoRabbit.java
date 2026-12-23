package br.com.dgcar.os.adapter;
import com.fasterxml.jackson.databind.*;
import com.rabbitmq.client.*;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConsumidorFechamentoRabbit {
 public static final String EXCHANGE="dgcar.eventos.v1",FILA="os.fechamento.v1",FALHAS="os.fechamento.falhas.v1";
 private static final ObjectMapper JSON=new ObjectMapper().enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);private final ConnectionFactory rabbit;private final FechamentoRepository repo;private final FechamentoMultiplasRepository multiplas;private final ResultadoCobrancaRepository cobranca;private final PagamentoSagaRepository pagamento;private final LiberacaoCancelamentoRepository cancelamento;private final ConciliacaoRevisaoCancelamentoRepository revisao;private final long timeout;
 public ConsumidorFechamentoRabbit(ConnectionFactory rabbit,FechamentoRepository repo,long timeout){this.rabbit=Objects.requireNonNull(rabbit);this.repo=Objects.requireNonNull(repo);this.multiplas=new FechamentoMultiplasRepository(repo.dataSource());this.cobranca=new ResultadoCobrancaRepository(repo.dataSource());this.pagamento=new PagamentoSagaRepository(repo.dataSource());this.cancelamento=new LiberacaoCancelamentoRepository(repo.dataSource());this.revisao=new ConciliacaoRevisaoCancelamentoRepository(repo.dataSource());if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
 public static void declarar(Channel c)throws IOException{c.exchangeDeclare(EXCHANGE,"topic",true);c.queueDeclare(FILA,true,false,false,null);c.queueDeclare(FALHAS,true,false,false,null);c.queueBind(FILA,EXCHANGE,"execution.conclusao.v1");c.queueBind(FILA,EXCHANGE,"execution.conclusao.v2");c.queueBind(FILA,EXCHANGE,"catalog.estoque.v2");c.queueBind(FILA,EXCHANGE,"billing.cobranca.apuracao.v1");c.queueBind(FILA,EXCHANGE,"billing.pagamento.resultado.v1");}
 public boolean consumirUm()throws IOException,TimeoutException,InterruptedException,SQLException{
  try(var c=rabbit.newConnection();var canal=c.createChannel()){var entrega=canal.basicGet(FILA,false);if(entrega==null)return false;
   try{processar(entrega.getBody());canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
   catch(IllegalArgumentException ex){canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,exch,key,props,body)->devolvida.set(true));canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2).build(),entrega.getBody());canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}return true;
  }
 }
 private void processar(byte[] corpo)throws SQLException{
  if(corpo.length>65536)throw new IllegalArgumentException("Evento excede limite");
  try{
   var n=JSON.readTree(corpo);if(n==null||!n.isObject())throw new IllegalArgumentException("Evento inválido");String tipo=texto(n,"type");
   if("PecasReservadas".equals(tipo)||"EstoqueInsuficiente".equals(tipo))return;
   if("PagamentoAprovado".equals(tipo)||"PagamentoRecusado".equals(tipo)){
    if(!n.path("version").isIntegralNumber()||n.path("version").intValue()!=1)throw new IllegalArgumentException();UUID.fromString(texto(n,"messageId"));UUID.fromString(texto(n,"sagaId"));UUID.fromString(texto(n,"osId"));UUID.fromString(texto(n,"causationId"));Instant.parse(texto(n,"occurredAt"));if(texto(n,"correlationId").length()>128)throw new IllegalArgumentException();var p=n.path("payload");UUID.fromString(texto(p,"operationId"));UUID.fromString(texto(p,"cobrancaId"));UUID.fromString(texto(p,"provedorId"));if(!p.path("valor").isNumber()||p.path("valor").decimalValue().signum()<=0)throw new IllegalArgumentException();pagamento.receber(n);return;
   }
   if("CobrancaApurada".equals(tipo)||"CobrancaDivergente".equals(tipo)){
    if(!n.path("version").isIntegralNumber()||n.path("version").intValue()!=1)throw new IllegalArgumentException();UUID.fromString(texto(n,"messageId"));UUID.fromString(texto(n,"sagaId"));UUID.fromString(texto(n,"osId"));UUID.fromString(texto(n,"causationId"));Instant.parse(texto(n,"occurredAt"));if(texto(n,"correlationId").length()>128)throw new IllegalArgumentException();var p=n.path("payload");UUID.fromString(texto(p,"operationId"));UUID.fromString(texto(p,"cobrancaId"));
    if("CobrancaApurada".equals(tipo)){if(!p.path("valor").isNumber()||p.path("valor").decimalValue().signum()<0)throw new IllegalArgumentException();}else if(!p.path("valor").isNull())throw new IllegalArgumentException();cobranca.receber(n);return;
   }
   boolean conclusao="ExecucaoConcluida".equals(tipo);if(!conclusao&&!"PecasBaixadas".equals(tipo)&&!"ReservaLiberada".equals(tipo))throw new IllegalArgumentException("Tipo inválido");
   if(!n.path("version").isIntegralNumber()||(conclusao?(n.path("version").intValue()!=1&&n.path("version").intValue()!=2):n.path("version").intValue()!=2))throw new IllegalArgumentException("Versão inválida");
   UUID.fromString(texto(n,"messageId"));UUID.fromString(texto(n,"sagaId"));UUID.fromString(texto(n,"osId"));UUID.fromString(texto(n,"causationId"));Instant.parse(texto(n,"occurredAt"));if(texto(n,"correlationId").length()>128)throw new IllegalArgumentException();
   var p=n.path("payload");UUID.fromString(texto(p,"operationId"));
   if(conclusao){
    UUID.fromString(texto(p,"responsavelId"));numero(p,"orcamentoId");long versao=numero(p,"orcamentoVersao");if(versao>Integer.MAX_VALUE)throw new IllegalArgumentException();if(p.hasNonNull("reservaId"))UUID.fromString(texto(p,"reservaId"));
    if(n.path("version").intValue()==1){itens(p.path("pecasUtilizadas"),500);repo.conclusao(n);}
    else{var reservas=p.path("reservas");if(!reservas.isArray()||reservas.size()>500)throw new IllegalArgumentException();var ids=new HashSet<UUID>();int total=0;for(var reserva:reservas){if(!ids.add(UUID.fromString(texto(reserva,"reservaId"))))throw new IllegalArgumentException();itens(reserva.path("pecas"),500);total+=reserva.path("pecas").size();if(total>500)throw new IllegalArgumentException();}multiplas.conclusao(n);}
   }else{UUID.fromString(texto(p,"reservaId"));itens(p.path("itens"),1000);UUID causa=UUID.fromString(texto(n,"causationId"));if(revisao.pertence(causa))revisao.receber(n);else if("ReservaLiberada".equals(tipo)&&cancelamento.comandoDoCancelamento(causa))cancelamento.receber(n);else if(multiplas.pertence(UUID.fromString(texto(n,"sagaId"))))multiplas.movimento(n);else repo.movimento(n);}
  }catch(SQLException ex){throw ex;}catch(IllegalArgumentException ex){throw ex;}catch(IOException|java.time.DateTimeException ex){throw new IllegalArgumentException("Evento inválido",ex);}
 }
 private static void itens(JsonNode array,int limite){
  if(!array.isArray()||array.size()>limite)throw new IllegalArgumentException();var ids=new HashSet<Long>();
  for(var i:array){long id=numero(i,"pecaId"),q=numero(i,"quantidade");if(q>Integer.MAX_VALUE||!ids.add(id))throw new IllegalArgumentException();}
 }
 private static String texto(JsonNode n,String c){if(!n.path(c).isTextual()||n.path(c).asText().isBlank())throw new IllegalArgumentException();return n.path(c).asText();}
 private static long numero(JsonNode n,String c){var v=n.path(c);if(!v.isIntegralNumber()||!v.canConvertToLong()||v.longValue()<=0)throw new IllegalArgumentException();return v.longValue();}
}
