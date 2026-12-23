package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;

/** Cliente preparatório; não altera o fluxo de abertura até a integração transacional. */
public final class ClienteReservaCustomer {
 public record Reserva(UUID osConfirmada){}
 public static final class ConflitoReserva extends IllegalStateException { public ConflitoReserva(){super("Reserva divergente no Customer");} }
 private static final ObjectMapper JSON=new ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
 private final URI base;
 private final String token;
 private final String tokenCancelamento;
 private final HttpClient http;
 public ClienteReservaCustomer(String endereco,String token){
  this(endereco,token,null);
 }
 public ClienteReservaCustomer(String endereco,String token,String tokenCancelamento){
  URI uri=URI.create(endereco);
  if(!("http".equals(uri.getScheme())||"https".equals(uri.getScheme()))||uri.getHost()==null||uri.getPort()==0||uri.getPort()>65535||uri.getRawUserInfo()!=null||uri.getRawQuery()!=null||uri.getRawFragment()!=null||!(uri.getRawPath().isEmpty()||"/".equals(uri.getRawPath())))throw new IllegalArgumentException("Endereço Customer inválido");
  if(token==null||!token.matches("[A-Za-z0-9_-]{32,256}"))throw new IllegalArgumentException("Credencial Customer inválida");
  if(tokenCancelamento!=null&&(!tokenCancelamento.matches("[A-Za-z0-9_-]{32,256}")||tokenCancelamento.equals(token)))throw new IllegalArgumentException("Credencial de cancelamento inválida");
  this.base=uri;this.token=token;this.tokenCancelamento=tokenCancelamento;this.http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).followRedirects(HttpClient.Redirect.NEVER).build();
 }
 public Reserva reservar(UUID requisicao,long cliente,long veiculo){
  if(requisicao==null||cliente<=0||veiculo<=0)throw new IllegalArgumentException("Identificadores inválidos");
  return enviar(requisicao,"PUT","{\"clienteId\":"+cliente+",\"veiculoId\":"+veiculo+"}",cliente,veiculo,null,false);
 }
 public void confirmar(UUID requisicao,UUID os,long cliente,long veiculo){
  if(requisicao==null||os==null||cliente<=0||veiculo<=0)throw new IllegalArgumentException("Identificadores inválidos");
  enviar(requisicao,"POST","{\"osId\":\""+os+"\"}",cliente,veiculo,os,false);
 }
 public void cancelar(UUID requisicao,long cliente,long veiculo){
  if(requisicao==null||cliente<=0||veiculo<=0||tokenCancelamento==null)throw new IllegalArgumentException("Cancelamento não configurado ou dados inválidos");
  enviar(requisicao,"POST","{\"clienteId\":"+cliente+",\"veiculoId\":"+veiculo+"}",cliente,veiculo,null,true);
 }
 public boolean pendente(UUID requisicao,long cliente,long veiculo){
  if(requisicao==null||cliente<=0||veiculo<=0)throw new IllegalArgumentException("Identificadores inválidos");
  return enviar(requisicao,"GET","",cliente,veiculo,null,false).osConfirmada()==null;
 }
 private Reserva enviar(UUID requisicao,String metodo,String corpo,long cliente,long veiculo,UUID os,boolean cancelamento){
  try{
   URI destino=base.resolve("/interno/v1/reservas-abertura/"+requisicao+(cancelamento?"/cancelamento":os==null?"":"/confirmacao"));
   var req=HttpRequest.newBuilder(destino).timeout(Duration.ofSeconds(3)).header("X-DGCar-Service-Token",cancelamento?tokenCancelamento:token).header("Content-Type","application/json").method(metodo,"GET".equals(metodo)?HttpRequest.BodyPublishers.noBody():HttpRequest.BodyPublishers.ofString(corpo)).build();
   var resp=http.send(req,HttpResponse.BodyHandlers.ofInputStream());
   try(var fluxo=resp.body()){
    if(resp.statusCode()==422&&os==null&&!cancelamento)throw new AberturaOsService.ClienteInvalido();
    if(resp.statusCode()==409||(os!=null&&resp.statusCode()==404))throw new ConflitoReserva();
    if(resp.statusCode()!=200)throw new IllegalArgumentException("Resposta Customer inválida");
    byte[] bytes=fluxo.readNBytes(2049);if(bytes.length>2048)throw new IllegalArgumentException("Resposta Customer excessiva");
    var json=JSON.readTree(bytes);
    if(json==null||!json.isObject()||json.size()!=5||!requisicao.toString().equals(json.path("requisicaoId").asText())||!json.path("clienteId").isIntegralNumber()||!json.path("clienteId").canConvertToLong()||json.path("clienteId").longValue()!=cliente||!json.path("veiculoId").isIntegralNumber()||!json.path("veiculoId").canConvertToLong()||json.path("veiculoId").longValue()!=veiculo)throw new IllegalArgumentException("Reserva divergente");
    String estado=json.path("estado").asText();
    if(cancelamento){if(!"CANCELADA".equals(estado)||!json.path("osId").isNull())throw new IllegalArgumentException("Cancelamento divergente");}
    else if(os==null){if(!("PENDENTE".equals(estado)&&json.path("osId").isNull()||"CONFIRMADA".equals(estado)&&json.path("osId").isTextual()&&uuidCanonico(json.path("osId").textValue())))throw new IllegalArgumentException("Estado inválido");}
    else if(!"CONFIRMADA".equals(estado)||!os.toString().equals(json.path("osId").asText()))throw new IllegalArgumentException("Confirmação divergente");
    return new Reserva("CONFIRMADA".equals(estado)?UUID.fromString(json.path("osId").textValue()):null);
   }
  }catch(AberturaOsService.ClienteInvalido|IllegalStateException e){throw e;}
   catch(InterruptedException e){Thread.currentThread().interrupt();throw new AberturaOsService.CustomerIndisponivel(e);}
   catch(Exception e){throw new AberturaOsService.CustomerIndisponivel(e);}
 }
 private static boolean uuidCanonico(String valor){try{return UUID.fromString(valor).toString().equals(valor);}catch(IllegalArgumentException e){return false;}}
}
