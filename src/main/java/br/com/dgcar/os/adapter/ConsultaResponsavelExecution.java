package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.net.http.*;
import java.time.Duration;
import java.util.UUID;

/** Consulta autorizada ao Execution, sem acesso ao seu banco. */
public final class ConsultaResponsavelExecution implements ApiLocalOs.ConsultaResponsavel {
 private static final com.fasterxml.jackson.databind.ObjectMapper JSON=JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
 private final java.net.URI base;private final String segredo;
 private final HttpClient http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).followRedirects(HttpClient.Redirect.NEVER).build();
 public ConsultaResponsavelExecution(String endereco,String segredo){base=EnderecoServico.base(endereco);if(segredo==null||!segredo.matches("[A-Za-z0-9_-]{32,256}"))throw new IllegalArgumentException("Credencial Execution inválida");this.segredo=segredo;}
 public String consultar(UUID os)throws IOException{
  var req=HttpRequest.newBuilder(base.resolve("/interno/v1/ordens/"+os+"/responsavel")).timeout(Duration.ofSeconds(3)).header("X-DGCar-Service-Token",segredo).GET().build();
  try{var resp=http.send(req,HttpResponse.BodyHandlers.ofInputStream());try(var body=resp.body()){
    if(resp.statusCode()!=200)throw new IOException("Execution indisponível");byte[] bytes=body.readNBytes(4097);if(bytes.length>4096)throw new IOException("Resposta inválida");
    var n=JSON.readTree(bytes);if(n==null||!n.isObject()||n.size()!=1||!n.has("nome")||!(n.path("nome").isNull()||n.path("nome").isTextual()))throw new IOException("Resposta inválida");
    if(n.path("nome").isNull())return null;String nome=n.path("nome").textValue();if(nome.isBlank()||nome.length()>100||nome.chars().anyMatch(Character::isISOControl))throw new IOException("Nome inválido");return nome;
  }}catch(InterruptedException ex){Thread.currentThread().interrupt();throw new IOException("Consulta interrompida",ex);}
 }
}
