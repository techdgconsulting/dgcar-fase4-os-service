package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import br.com.dgcar.os.security.AutorizadorLocal;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** API de OS com escuta em loopback por padrão. */
public final class ApiLocalOs implements AutoCloseable {
    @FunctionalInterface public interface ConsultaResponsavel { String consultar(UUID os)throws IOException; }
    @FunctionalInterface public interface ConsultaCadastro { Cadastro consultar(long cliente,long veiculo)throws IOException; }
    public record Cadastro(String clienteNome,String clienteDocumento,String veiculoPlaca,String veiculoDescricao){}
    private static final ObjectMapper JSON=JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).build();
    private final HttpServer servidor;private final ExecutorService executor;
    private ApiLocalOs(HttpServer servidor,ExecutorService executor){this.servidor=servidor;this.executor=executor;}
    public static ApiLocalOs iniciar(AberturaOsService servico,int porta,AutorizadorLocal autorizador)throws IOException{
        return iniciar(servico,porta,autorizador,null);
    }
    public static ApiLocalOs iniciar(AberturaOsService servico,int porta,AutorizadorLocal autorizador,PagamentoSagaRepository pagamentos)throws IOException{
        return iniciar(servico,porta,autorizador,pagamentos,null);
    }
    public static ApiLocalOs iniciar(AberturaOsService servico,int porta,AutorizadorLocal autorizador,PagamentoSagaRepository pagamentos,EntregaOsRepository entregas)throws IOException{
        return iniciar(servico,porta,autorizador,pagamentos,entregas,null);
    }
    public static ApiLocalOs iniciar(AberturaOsService servico,int porta,AutorizadorLocal autorizador,PagamentoSagaRepository pagamentos,EntregaOsRepository entregas,CancelamentoOsRepository cancelamentos)throws IOException{
        return iniciar(servico,porta,autorizador,pagamentos,entregas,cancelamentos,8084);
    }
    public static ApiLocalOs iniciar(AberturaOsService servico,int porta,AutorizadorLocal autorizador,PagamentoSagaRepository pagamentos,EntregaOsRepository entregas,CancelamentoOsRepository cancelamentos,int portaBilling)throws IOException{
        return iniciar(servico,porta,autorizador,pagamentos,entregas,cancelamentos,portaBilling,8086);
    }
    public static ApiLocalOs iniciar(AberturaOsService servico,int porta,AutorizadorLocal autorizador,PagamentoSagaRepository pagamentos,EntregaOsRepository entregas,CancelamentoOsRepository cancelamentos,int portaBilling,int portaCatalog)throws IOException{
        if(portaBilling<=0||portaBilling>65535||portaCatalog<=0||portaCatalog>65535)throw new IllegalArgumentException("Porta inválida");
        return iniciar(servico,porta,autorizador,pagamentos,entregas,cancelamentos,"http://127.0.0.1:"+portaBilling,"http://127.0.0.1:"+portaCatalog,"127.0.0.1");
    }
    public static ApiLocalOs iniciar(AberturaOsService servico,int porta,AutorizadorLocal autorizador,PagamentoSagaRepository pagamentos,EntregaOsRepository entregas,CancelamentoOsRepository cancelamentos,String urlBilling,String urlCatalog,String bind)throws IOException{
        return iniciar(servico,porta,autorizador,pagamentos,entregas,cancelamentos,urlBilling,urlCatalog,bind,null);
    }
    public static ApiLocalOs iniciar(AberturaOsService servico,int porta,AutorizadorLocal autorizador,PagamentoSagaRepository pagamentos,EntregaOsRepository entregas,CancelamentoOsRepository cancelamentos,String urlBilling,String urlCatalog,String bind,ConsultaResponsavel responsavel)throws IOException{
        return iniciar(servico,porta,autorizador,pagamentos,entregas,cancelamentos,urlBilling,urlCatalog,bind,responsavel,null);
    }
    public static ApiLocalOs iniciar(AberturaOsService servico,int porta,AutorizadorLocal autorizador,PagamentoSagaRepository pagamentos,EntregaOsRepository entregas,CancelamentoOsRepository cancelamentos,String urlBilling,String urlCatalog,String bind,ConsultaResponsavel responsavel,String tokenCustomer)throws IOException{
        return iniciar(servico,porta,autorizador,pagamentos,entregas,cancelamentos,urlBilling,urlCatalog,bind,responsavel,tokenCustomer,null);
    }
    public static ApiLocalOs iniciar(AberturaOsService servico,int porta,AutorizadorLocal autorizador,PagamentoSagaRepository pagamentos,EntregaOsRepository entregas,CancelamentoOsRepository cancelamentos,String urlBilling,String urlCatalog,String bind,ConsultaResponsavel responsavel,String tokenCustomer,CoordenadorAberturaCompleta completa)throws IOException{
        return iniciar(servico,porta,autorizador,pagamentos,entregas,cancelamentos,urlBilling,urlCatalog,bind,responsavel,tokenCustomer,completa,null);
    }
    public static ApiLocalOs iniciar(AberturaOsService servico,int porta,AutorizadorLocal autorizador,PagamentoSagaRepository pagamentos,EntregaOsRepository entregas,CancelamentoOsRepository cancelamentos,String urlBilling,String urlCatalog,String bind,ConsultaResponsavel responsavel,String tokenCustomer,CoordenadorAberturaCompleta completa,ConsultaCadastro cadastro)throws IOException{
        java.util.Objects.requireNonNull(autorizador);
        if(tokenCustomer!=null&&!tokenCustomer.matches("[A-Za-z0-9_-]{32,256}"))throw new IllegalArgumentException("Credencial de Customer inválida");
        if(porta<0||porta>65535)throw new IllegalArgumentException("Porta inválida");
        if(!"127.0.0.1".equals(bind)&&!"0.0.0.0".equals(bind))throw new IllegalArgumentException("Endereço de escuta inválido");
        var portaBilling=EnderecoServico.base(urlBilling);var portaCatalog=EnderecoServico.base(urlCatalog);var catalogItens=new ConsultaItensAberturaCatalog(urlCatalog);
        var server=HttpServer.create(new InetSocketAddress(InetAddress.getByName(bind),porta),32);
        server.createContext("/interno/v1/vinculos/",e->consultarVinculos(e,servico,tokenCustomer));
        server.createContext("/interno/v1/aberturas/",e->consultarAberturaInterna(e,servico,tokenCustomer));
        var executor=Executors.newFixedThreadPool(4);server.setExecutor(executor);
        if(completa!=null)server.createContext("/v1/ordens/completa",e->ApiAberturaCompleta.tratar(e,completa,autorizador));
server.createContext("/v1/ordens",e->{if(e.getRequestURI().getRawPath().endsWith("/iniciar-diagnostico"))iniciarDiagnostico(e,servico,autorizador);else if(e.getRequestURI().getRawPath().endsWith("/itens"))ApiItensDiagnostico.tratar(e,servico,autorizador,catalogItens);else if(pagamentos!=null&&e.getRequestURI().getRawPath().endsWith("/pagamentos"))solicitarPagamento(e,pagamentos,autorizador);else if(entregas!=null&&e.getRequestURI().getRawPath().endsWith("/entrega"))entregar(e,entregas,autorizador);else if(cancelamentos!=null&&e.getRequestURI().getRawPath().endsWith("/cancelamento/evidencia-consumo"))evidenciaCancelamento(e,cancelamentos,autorizador);else if(cancelamentos!=null&&e.getRequestURI().getRawPath().endsWith("/cancelamento/conciliacao-estoque"))conciliarCancelamento(e,cancelamentos,autorizador);else if(cancelamentos!=null&&e.getRequestURI().getRawPath().endsWith("/cancelamento/decisao-financeira"))decidirCancelamento(e,cancelamentos,autorizador);else if(cancelamentos!=null&&e.getRequestURI().getRawPath().endsWith("/cancelamento/recuperacao-cobranca"))recuperarCobranca(e,cancelamentos,autorizador,portaBilling);else if(cancelamentos!=null&&e.getRequestURI().getRawPath().endsWith("/cancelamento/recuperacao-estoque"))recuperarEstoque(e,cancelamentos,autorizador,portaCatalog,"recuperacao-estoque");else if(cancelamentos!=null&&e.getRequestURI().getRawPath().endsWith("/cancelamento/retentativa-estoque"))recuperarEstoque(e,cancelamentos,autorizador,portaCatalog,"retentativa-estoque");else if(cancelamentos!=null&&e.getRequestURI().getRawPath().endsWith("/cancelamento/revisao-rejeicao-estoque"))recuperarEstoque(e,cancelamentos,autorizador,portaCatalog,"revisao-rejeicao-estoque");else if(cancelamentos!=null&&e.getRequestURI().getRawPath().endsWith("/diagnostico-complementar/recuperar-conclusao"))recuperarConclusaoPausa(e,cancelamentos,autorizador);else if(cancelamentos!=null&&e.getRequestURI().getRawPath().endsWith("/diagnostico-complementar/pausas"))consultarPausas(e,cancelamentos,autorizador);else if(cancelamentos!=null&&e.getRequestURI().getRawPath().endsWith("/diagnostico-complementar"))diagnosticoComplementar(e,cancelamentos,autorizador);else if(cancelamentos!=null&&e.getRequestURI().getRawPath().endsWith("/cancelamento"))cancelar(e,cancelamentos,autorizador);else tratar(e,servico,autorizador,responsavel,cadastro,catalogItens);});server.createContext("/interno/v1/ordens/",e->titularidade(e,servico,autorizador));server.start();return new ApiLocalOs(server,executor);
    }
    private static void iniciarDiagnostico(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        try(e){String path=e.getRequestURI().getRawPath(),prefixo="/v1/ordens/",sufixo="/iniciar-diagnostico";
            if(!path.startsWith(prefixo)||e.getRequestURI().getRawQuery()!=null){responder(e,404,"{}");return;}
            if(!"PATCH".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","PATCH");responder(e,405,"{}");return;}
            var headers=e.getRequestHeaders().get("Authorization");String perfil=auth.perfil(headers);if(perfil==null){responder(e,401,"{}");return;}UUID operador=auth.mecanicoOuGestorId(headers);if(operador==null){responder(e,403,"{}");return;}
            try{String texto=path.substring(prefixo.length(),path.length()-sufixo.length());UUID os=UUID.fromString(texto);if(!os.toString().equals(texto)||e.getRequestBody().read()!=-1)throw new IllegalArgumentException();var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID chave=UUID.fromString(keys.get(0));if(!chave.toString().equals(keys.get(0)))throw new IllegalArgumentException();responder(e,servico.iniciarDiagnostico(chave,os,operador,auth.mecanicoOuGestorLogin(headers))?202:200,"{}");}
            catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(IllegalStateException ex){responder(e,409,"{}");}catch(SQLException ex){responder(e,503,"{}");}
        }
    }
    private static void consultarVinculos(HttpExchange e,AberturaOsService servico,String segredo)throws IOException{
        try(e){if(segredo==null){responder(e,404,"{}");return;}var tokens=e.getRequestHeaders().get("X-DGCar-Service-Token");if(tokens==null||tokens.size()!=1||!java.security.MessageDigest.isEqual(segredo.getBytes(StandardCharsets.UTF_8),tokens.get(0).getBytes(StandardCharsets.UTF_8))){responder(e,401,"{}");return;}
            if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
            try{String path=e.getRequestURI().getRawPath();var m=java.util.regex.Pattern.compile("^/interno/v1/vinculos/(clientes|veiculos)/([1-9][0-9]*)/ordens$").matcher(path);if(!m.matches()||e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();long id=Long.parseLong(m.group(2));boolean existe="clientes".equals(m.group(1))?servico.existeVinculoCliente(id):servico.existeVinculoVeiculo(id);responder(e,200,JSON.createObjectNode().put("possuiOrdens",existe).toString());}
            catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
        }
    }
    private static void consultarAberturaInterna(HttpExchange e,AberturaOsService servico,String segredo)throws IOException{
        try(e){
            if(segredo==null){responder(e,404,"{}");return;}var tokens=e.getRequestHeaders().get("X-DGCar-Service-Token");if(tokens==null||tokens.size()!=1||!java.security.MessageDigest.isEqual(segredo.getBytes(StandardCharsets.UTF_8),tokens.get(0).getBytes(StandardCharsets.UTF_8))){responder(e,401,"{}");return;}
            if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
            try{String caminho=e.getRequestURI().getRawPath(),prefixo="/interno/v1/aberturas/";if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();String valor=caminho.substring(prefixo.length());UUID requisicao=UUID.fromString(valor);if(!requisicao.toString().equals(valor))throw new IllegalArgumentException();var abertura=servico.consultarAbertura(requisicao);if(abertura==null){responder(e,404,"{}");return;}var out=JSON.createObjectNode().put("requisicaoId",requisicao.toString()).put("osId",abertura.osId().toString()).put("clienteId",abertura.clienteId()).put("veiculoId",abertura.veiculoId());responder(e,200,out.toString());}
            catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
        }
    }
    private static void recuperarConclusaoPausa(HttpExchange e,CancelamentoOsRepository repo,AutorizadorLocal auth)throws IOException{
     try(e){String path=e.getRequestURI().getRawPath(),prefix="/v1/ordens/",suffix="/diagnostico-complementar/recuperar-conclusao";
      if(e.getRequestURI().getRawQuery()!=null||!path.startsWith(prefix)||!path.endsWith(suffix)){responder(e,404,"{}");return;}if(!"POST".equals(e.getRequestMethod())){responder(e,405,"{}");return;}
      var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
      try {String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
       String osTexto=path.substring(prefix.length(),path.length()-suffix.length());UUID os=UUID.fromString(osTexto);if(!os.toString().equals(osTexto))throw new IllegalArgumentException();var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID operacao=UUID.fromString(keys.get(0));if(!operacao.toString().equals(keys.get(0)))throw new IllegalArgumentException();UUID responsavel=auth.operadorId(headers);if(responsavel==null)throw new IllegalArgumentException();
       byte[] raw=e.getRequestBody().readNBytes(4097);if(raw.length>4096)throw new IllegalArgumentException();var corpo=JSON.readTree(raw);if(corpo==null||!corpo.isObject()||corpo.size()!=2||!corpo.path("motivo").isTextual()||!corpo.path("conclusaoId").isTextual())throw new IllegalArgumentException();String texto=corpo.path("conclusaoId").textValue();UUID conclusao=UUID.fromString(texto);if(!conclusao.toString().equals(texto))throw new IllegalArgumentException();boolean criada=repo.recuperarConclusaoPausa(os,operacao,responsavel,conclusao,corpo.path("motivo").textValue());responder(e,criada?202:200,"{}");
      }catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23505".equals(ex.getSQLState())?409:503,"{}");}
     }
    }
    private static void consultarPausas(HttpExchange e,CancelamentoOsRepository repo,AutorizadorLocal auth)throws IOException{
     try(e){String path=e.getRequestURI().getRawPath(),prefix="/v1/ordens/",suffix="/diagnostico-complementar/pausas";
      if(e.getRequestURI().getRawQuery()!=null||!path.startsWith(prefix)||!path.endsWith(suffix)){responder(e,404,"{}");return;}
      if(!"GET".equals(e.getRequestMethod())){responder(e,405,"{}");return;}
      var acesso=auth.autorizar(e.getRequestHeaders().get("Authorization"));if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
      try{String texto=path.substring(prefix.length(),path.length()-suffix.length());UUID os=UUID.fromString(texto);if(!os.toString().equals(texto))throw new IllegalArgumentException();String resultado=repo.consultarPausasComplemento(os);responder(e,resultado==null?404:200,resultado==null?"{}":resultado);}
      catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
     }
    }
    private static void diagnosticoComplementar(HttpExchange e,CancelamentoOsRepository repo,AutorizadorLocal auth)throws IOException{
     try(e){String path=e.getRequestURI().getRawPath(),prefix="/v1/ordens/",suffix="/diagnostico-complementar";if(e.getRequestURI().getRawQuery()!=null||!path.startsWith(prefix)||!path.endsWith(suffix)){responder(e,404,"{}");return;}if(!"POST".equals(e.getRequestMethod())){responder(e,405,"{}");return;}
      var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
      try{String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
       String texto=path.substring(prefix.length(),path.length()-suffix.length());UUID os=UUID.fromString(texto);if(!os.toString().equals(texto))throw new IllegalArgumentException();var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID op=UUID.fromString(keys.get(0));if(!op.toString().equals(keys.get(0)))throw new IllegalArgumentException();UUID responsavel=auth.operadorId(headers);if(responsavel==null)throw new IllegalArgumentException();byte[] raw=e.getRequestBody().readNBytes(4097);if(raw.length>4096)throw new IllegalArgumentException();var body=JSON.readTree(raw);if(body==null||!body.isObject()||body.size()!=1||!body.path("motivo").isTextual())throw new IllegalArgumentException();boolean criado=repo.solicitarDiagnosticoComplementar(os,op,responsavel,body.path("motivo").textValue());responder(e,criado?202:200,"{}");
      }catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23505".equals(ex.getSQLState())?409:503,"{}");}}
    }
    private static void recuperarEstoque(HttpExchange e,CancelamentoOsRepository repo,AutorizadorLocal auth,java.net.URI portaCatalog,String acao)throws IOException{
     boolean retentativa="retentativa-estoque".equals(acao),revisao="revisao-rejeicao-estoque".equals(acao);
     try(e){String path=e.getRequestURI().getRawPath(),prefix="/v1/ordens/",suffix="/cancelamento/"+acao;if(e.getRequestURI().getRawQuery()!=null||!path.startsWith(prefix)||!path.endsWith(suffix)){responder(e,404,"{}");return;}if(!"POST".equals(e.getRequestMethod())){responder(e,405,"{}");return;}var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
      try{String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}String osText=path.substring(prefix.length(),path.length()-suffix.length());UUID os=UUID.fromString(osText);if(!os.toString().equals(osText))throw new IllegalArgumentException();var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID op=UUID.fromString(keys.get(0));if(!op.toString().equals(keys.get(0)))throw new IllegalArgumentException();UUID responsavel=auth.operadorId(headers);byte[] raw=e.getRequestBody().readNBytes(4097);if(raw.length>4096)throw new IllegalArgumentException();var n=JSON.readTree(raw);if(n==null||!n.isObject()||n.size()!=(revisao?3:2)||!n.path("motivo").isTextual()||!n.path("reservaId").isTextual()||(revisao&&!n.path("decisao").isTextual()))throw new IllegalArgumentException();UUID reserva=UUID.fromString(n.path("reservaId").asText());if(!reserva.toString().equals(n.path("reservaId").asText()))throw new IllegalArgumentException();
       var client=java.net.http.HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(2)).followRedirects(java.net.http.HttpClient.Redirect.NEVER).build();var req=java.net.http.HttpRequest.newBuilder(portaCatalog.resolve("/v1/reservas/"+reserva)).timeout(java.time.Duration.ofSeconds(3)).header("Authorization",headers.get(0)).GET().build();var resp=client.send(req,java.net.http.HttpResponse.BodyHandlers.ofInputStream());try(var in=resp.body()){if(resp.statusCode()!=200){responder(e,503,"{}");return;}byte[] corpo=in.readNBytes(1048577);if(corpo.length>1048576){responder(e,503,"{}");return;}var catalog=JSON.readTree(corpo);if(catalog==null){responder(e,503,"{}");return;}boolean criada=revisao?repo.revisarRejeicaoEstoque(os,reserva,op,responsavel,n.path("decisao").textValue(),n.path("motivo").textValue(),catalog):retentativa?repo.retentarEstoque(os,reserva,op,responsavel,n.path("motivo").textValue(),catalog):repo.recuperarEstoque(os,reserva,op,responsavel,n.path("motivo").textValue(),catalog);responder(e,criada?(revisao?201:202):200,"{}");}
      }catch(InterruptedException ex){Thread.currentThread().interrupt();responder(e,503,"{}");}catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23505".equals(ex.getSQLState())?409:503,"{}");}catch(IOException ex){responder(e,503,"{}");}}
    }
    private static void recuperarCobranca(HttpExchange e,CancelamentoOsRepository repo,AutorizadorLocal auth,java.net.URI portaBilling)throws IOException{
     try(e){String path=e.getRequestURI().getRawPath(),prefix="/v1/ordens/",suffix="/cancelamento/recuperacao-cobranca";if(e.getRequestURI().getRawQuery()!=null||!path.startsWith(prefix)||!path.endsWith(suffix)){responder(e,404,"{}");return;}if(!"POST".equals(e.getRequestMethod())){responder(e,405,"{}");return;}var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
      try{String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}String osText=path.substring(prefix.length(),path.length()-suffix.length());UUID os=UUID.fromString(osText);if(!os.toString().equals(osText))throw new IllegalArgumentException();var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID op=UUID.fromString(keys.get(0));if(!op.toString().equals(keys.get(0)))throw new IllegalArgumentException();UUID responsavel=auth.operadorId(headers);byte[] raw=e.getRequestBody().readNBytes(4097);if(raw.length>4096)throw new IllegalArgumentException();var n=JSON.readTree(raw);if(n==null||!n.isObject()||n.size()!=1||!n.path("motivo").isTextual())throw new IllegalArgumentException();
       var client=java.net.http.HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(2)).followRedirects(java.net.http.HttpClient.Redirect.NEVER).build();var req=java.net.http.HttpRequest.newBuilder(portaBilling.resolve("/v1/ordens/"+os+"/cobrancas")).timeout(java.time.Duration.ofSeconds(3)).header("Authorization",headers.get(0)).GET().build();var resp=client.send(req,java.net.http.HttpResponse.BodyHandlers.ofInputStream());try(var in=resp.body()){if(resp.statusCode()!=200){responder(e,503,"{}");return;}byte[] corpo=in.readNBytes(1048577);if(corpo.length>1048576){responder(e,503,"{}");return;}var billing=JSON.readTree(corpo);if(billing==null){responder(e,503,"{}");return;}boolean criada=repo.recuperarCobranca(os,op,responsavel,n.path("motivo").textValue(),billing);responder(e,criada?201:200,"{}");}
      }catch(InterruptedException ex){Thread.currentThread().interrupt();responder(e,503,"{}");}catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23505".equals(ex.getSQLState())?409:503,"{}");}catch(IOException ex){responder(e,503,"{}");}}
    }
    private static void decidirCancelamento(HttpExchange e,CancelamentoOsRepository repo,AutorizadorLocal auth)throws IOException{
     try(e){String path=e.getRequestURI().getRawPath(),prefix="/v1/ordens/",suffix="/cancelamento/decisao-financeira";if(e.getRequestURI().getRawQuery()!=null||!path.startsWith(prefix)||!path.endsWith(suffix)){responder(e,404,"{}");return;}if(!"POST".equals(e.getRequestMethod())){responder(e,405,"{}");return;}var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
      try{String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}String osText=path.substring(prefix.length(),path.length()-suffix.length());UUID os=UUID.fromString(osText);if(!os.toString().equals(osText))throw new IllegalArgumentException();var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID op=UUID.fromString(keys.get(0));if(!op.toString().equals(keys.get(0)))throw new IllegalArgumentException();UUID responsavel=auth.operadorId(headers);if(responsavel==null)throw new IllegalArgumentException();byte[] raw=e.getRequestBody().readNBytes(4097);if(raw.length>4096)throw new IllegalArgumentException();var n=JSON.readTree(raw);if(n==null||!n.isObject()||!n.path("decisao").isTextual()||!n.path("motivo").isTextual()||(n.size()!=2&&n.size()!=3)||(n.size()==3&&!n.has("valor"))||(n.has("valor")&&!n.path("valor").isNumber()))throw new IllegalArgumentException();var valor=n.has("valor")?n.path("valor").decimalValue():null;boolean criada=repo.decidirFinanceiro(os,op,responsavel,n.path("decisao").textValue(),n.path("motivo").textValue(),valor);responder(e,criada?("DISPENSAR".equals(n.path("decisao").asText())?201:202):200,"{}");
      }catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23505".equals(ex.getSQLState())?409:503,"{}");}}
    }
    private static void conciliarCancelamento(HttpExchange e,CancelamentoOsRepository repo,AutorizadorLocal auth)throws IOException{
     try(e){String path=e.getRequestURI().getRawPath(),prefix="/v1/ordens/",suffix="/cancelamento/conciliacao-estoque";if(e.getRequestURI().getRawQuery()!=null||!path.startsWith(prefix)||!path.endsWith(suffix)){responder(e,404,"{}");return;}if(!"POST".equals(e.getRequestMethod())){responder(e,405,"{}");return;}var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
      try{String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}String osText=path.substring(prefix.length(),path.length()-suffix.length());UUID os=UUID.fromString(osText);if(!os.toString().equals(osText))throw new IllegalArgumentException();var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID op=UUID.fromString(keys.get(0));if(!op.toString().equals(keys.get(0)))throw new IllegalArgumentException();UUID responsavel=auth.operadorId(headers);if(responsavel==null)throw new IllegalArgumentException();byte[] raw=e.getRequestBody().readNBytes(4097);if(raw.length>4096)throw new IllegalArgumentException();var n=JSON.readTree(raw);if(n==null||!n.isObject()||n.size()!=1||!n.path("motivo").isTextual())throw new IllegalArgumentException();boolean criada=repo.iniciarConciliacao(os,op,responsavel,n.path("motivo").textValue());responder(e,criada?202:200,"{}");
      }catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23505".equals(ex.getSQLState())?409:503,"{}");}}
    }
    private static void evidenciaCancelamento(HttpExchange e,CancelamentoOsRepository repo,AutorizadorLocal auth)throws IOException{
      try(e){String path=e.getRequestURI().getRawPath(),prefix="/v1/ordens/",suffix="/cancelamento/evidencia-consumo";if(e.getRequestURI().getRawQuery()!=null||!path.startsWith(prefix)||!path.endsWith(suffix)){responder(e,404,"{}");return;}if(!"POST".equals(e.getRequestMethod())){responder(e,405,"{}");return;}var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
       try{String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}String osText=path.substring(prefix.length(),path.length()-suffix.length());UUID os=UUID.fromString(osText);if(!os.toString().equals(osText))throw new IllegalArgumentException();var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID op=UUID.fromString(keys.get(0));if(!op.toString().equals(keys.get(0)))throw new IllegalArgumentException();UUID responsavel=auth.operadorId(headers);if(responsavel==null)throw new IllegalArgumentException();byte[] raw=e.getRequestBody().readNBytes(65537);if(raw.length>65536)throw new IllegalArgumentException();var n=JSON.readTree(raw);if(n==null||!n.isObject()||n.size()!=2||!n.path("motivo").isTextual()||!n.path("reservas").isArray()||n.path("reservas").size()>500)throw new IllegalArgumentException();var usos=new java.util.ArrayList<br.com.dgcar.os.domain.DistribuicaoPecas.Uso>();int total=0;
        for(var reserva:n.path("reservas")){if(!reserva.isObject()||reserva.size()!=2||!reserva.path("reservaId").isTextual()||!reserva.path("pecas").isArray()||(total+=reserva.path("pecas").size())>500)throw new IllegalArgumentException();String id=reserva.path("reservaId").asText();UUID reservaId=UUID.fromString(id);if(!reservaId.toString().equals(id))throw new IllegalArgumentException();var pecas=new java.util.ArrayList<br.com.dgcar.os.domain.DistribuicaoPecas.Item>();for(var p:reserva.path("pecas")){if(!p.isObject()||p.size()!=2||!p.path("pecaId").isIntegralNumber()||!p.path("pecaId").canConvertToLong()||!p.path("quantidade").isIntegralNumber()||!p.path("quantidade").canConvertToInt())throw new IllegalArgumentException();pecas.add(new br.com.dgcar.os.domain.DistribuicaoPecas.Item(p.path("pecaId").longValue(),p.path("quantidade").intValue()));}usos.add(new br.com.dgcar.os.domain.DistribuicaoPecas.Uso(reservaId,pecas));}
        boolean criada=repo.registrarEvidencia(os,op,responsavel,n.path("motivo").textValue(),usos);responder(e,criada?201:200,"{}");
       }catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23505".equals(ex.getSQLState())?409:503,"{}");}}
    }
    private static void cancelar(HttpExchange e,CancelamentoOsRepository repo,AutorizadorLocal auth)throws IOException{
        try(e){
            String path=e.getRequestURI().getRawPath(),prefix="/v1/ordens/",suffix="/cancelamento";
            if(e.getRequestURI().getRawQuery()!=null||!path.startsWith(prefix)||!path.endsWith(suffix)){responder(e,404,"{}");return;}
            if(!"POST".equals(e.getRequestMethod())&&!"GET".equals(e.getRequestMethod())){responder(e,405,"{}");return;}
            var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);
            if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
            try{
                if("GET".equals(e.getRequestMethod())){String osText=path.substring(prefix.length(),path.length()-suffix.length());UUID os=UUID.fromString(osText);if(!os.toString().equals(osText))throw new IllegalArgumentException();String resultado=repo.consultar(os);responder(e,resultado==null?404:200,resultado==null?"{}":resultado);return;}
                String contentType=e.getRequestHeaders().getFirst("Content-Type");if(contentType==null||!contentType.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
                String osText=path.substring(prefix.length(),path.length()-suffix.length());UUID os=UUID.fromString(osText);if(!os.toString().equals(osText))throw new IllegalArgumentException();
                var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID op=UUID.fromString(keys.get(0));if(!op.toString().equals(keys.get(0)))throw new IllegalArgumentException();
                byte[] raw=e.getRequestBody().readNBytes(4097);if(raw.length>4096)throw new IllegalArgumentException();var body=JSON.readTree(raw);if(body==null||!body.isObject()||body.size()!=1||!body.path("motivo").isTextual())throw new IllegalArgumentException();
                UUID operador=auth.operadorId(headers);if(operador==null)throw new IllegalArgumentException();
                boolean criada=repo.cancelar(os,op,operador,body.path("motivo").textValue());responder(e,criada?(repo.aguardando(os)?202:201):200,"{}");
            }catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23505".equals(ex.getSQLState())?409:503,"{}");}
        }
    }
    private static void consultarMedias(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        String perfil=auth.perfil(e.getRequestHeaders().get("Authorization"));
        if(perfil==null){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{}");return;}
        if(!"GESTOR".equals(perfil)){responder(e,403,"{}");return;}
        if(e.getRequestURI().getRawQuery()!=null){responder(e,400,"{}");return;}
        try{var medias=servico.medias();var out=JSON.createObjectNode();
            if(medias.execucaoMinutos()==null)out.putNull("tempoMedioExecucaoMinutos");else out.put("tempoMedioExecucaoMinutos",medias.execucaoMinutos());
            if(medias.atendimentoMinutos()==null)out.putNull("tempoMedioAtendimentoMinutos");else out.put("tempoMedioAtendimentoMinutos",medias.atendimentoMinutos());
            out.put("tempoMedioExecucao",formatarMedia(medias.execucaoMinutos())).put("tempoMedioAtendimento",formatarMedia(medias.atendimentoMinutos()));
            out.put("ordensEntregues",medias.ordensEntregues()).put("ordensComConclusao",medias.comConclusao()).put("ordensComEntrega",medias.comEntrega());responder(e,200,out.toString());
        }catch(SQLException ex){responder(e,503,"{}");}
    }
    private static void entregar(HttpExchange e,EntregaOsRepository repo,AutorizadorLocal auth)throws IOException{
        try(e){
            String path=e.getRequestURI().getRawPath(),prefix="/v1/ordens/",suffix="/entrega";
            if(e.getRequestURI().getRawQuery()!=null||!path.startsWith(prefix)||!path.endsWith(suffix)){responder(e,404,"{}");return;}
            if(!"POST".equals(e.getRequestMethod())&&!"GET".equals(e.getRequestMethod())){responder(e,405,"{}");return;}
            var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);
            if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
            try{
                String osText=path.substring(prefix.length(),path.length()-suffix.length());UUID os=UUID.fromString(osText);if(!os.toString().equals(osText))throw new IllegalArgumentException();
                if("GET".equals(e.getRequestMethod())){var entrega=repo.consultar(os);if(entrega==null){responder(e,404,"{}");return;}var saida=JSON.createObjectNode().put("operacaoId",entrega.operacaoId().toString()).put("osId",entrega.osId().toString()).put("responsavelId",entrega.responsavelId().toString()).put("statusEntrega","VEICULO_ENTREGUE").put("entregueEm",entrega.entregueEm().toString());if(entrega.encerradoEm()==null){saida.putNull("statusEncerramento");saida.putNull("encerradoEm");}else{saida.put("statusEncerramento","ENCERRADA");saida.put("encerradoEm",entrega.encerradoEm().toString());}responder(e,200,saida.toString());return;}
                var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID op=UUID.fromString(keys.get(0));if(!op.toString().equals(keys.get(0)))throw new IllegalArgumentException();
                if(e.getRequestBody().read()!=-1)throw new IllegalArgumentException();
                UUID operador=auth.operadorId(headers);if(operador==null)throw new IllegalArgumentException();
                boolean criada=repo.entregar(os,op,operador);responder(e,criada?201:200,"{}");
            }catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23505".equals(ex.getSQLState())?409:503,"{}");}
        }
    }
    private static void solicitarPagamento(HttpExchange e,PagamentoSagaRepository repo,AutorizadorLocal auth)throws IOException{
        try(e){
            String path=e.getRequestURI().getRawPath(),prefix="/v1/ordens/",suffix="/pagamentos";
            if(e.getRequestURI().getRawQuery()!=null||!path.startsWith(prefix)||!path.endsWith(suffix)){responder(e,404,"{}");return;}
            if(!"POST".equals(e.getRequestMethod())){responder(e,405,"{}");return;}
            var acesso=auth.autorizar(e.getRequestHeaders().get("Authorization"));if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
            try{
                String contentType=e.getRequestHeaders().getFirst("Content-Type");if(contentType==null||!contentType.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
                String osText=path.substring(prefix.length(),path.length()-suffix.length());UUID os=UUID.fromString(osText);if(!os.toString().equals(osText))throw new IllegalArgumentException();
                var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID op=UUID.fromString(keys.get(0));if(!op.toString().equals(keys.get(0)))throw new IllegalArgumentException();
                byte[] raw=e.getRequestBody().readNBytes(4097);if(raw.length>4096)throw new IllegalArgumentException();var body=JSON.readTree(raw);if(body==null||!body.isObject()||body.size()!=2||!body.path("resultadoSimulado").isTextual()||!body.path("metodoPagamento").isTextual())throw new IllegalArgumentException();
                String metodo=body.path("metodoPagamento").textValue().toUpperCase(java.util.Locale.ROOT);boolean created=repo.solicitar(os,op,body.path("resultadoSimulado").textValue(),metodo);responder(e,created?202:200,"{}");
            }catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23505".equals(ex.getSQLState())?409:503,"{}");}
        }
    }
    public int porta(){return servidor.getAddress().getPort();}
    @Override public void close(){servidor.stop(0);executor.shutdownNow();}
    private static void titularidade(HttpExchange e,AberturaOsService servico,AutorizadorLocal autorizador)throws IOException{
        try(e){
            if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
            var headers=e.getRequestHeaders().get("Authorization");var autenticacao=autorizador.autorizar(headers);
            if(autenticacao==AutorizadorLocal.Resultado.NAO_AUTENTICADO){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{}");return;}
            Long cliente=autorizador.clienteId(headers);if(cliente==null){responder(e,403,"{}");return;}
            String caminho=e.getRequestURI().getRawPath(),prefixo="/interno/v1/ordens/",sufixo="/titularidade";
            if(e.getRequestURI().getRawQuery()!=null||!caminho.startsWith(prefixo)||!caminho.endsWith(sufixo)){responder(e,404,"{}");return;}
            try{String id=caminho.substring(prefixo.length(),caminho.length()-sufixo.length());UUID os=UUID.fromString(id);if(!os.toString().equalsIgnoreCase(id))throw new IllegalArgumentException();responder(e,200,"{\"titular\":"+servico.pertenceAoCliente(os,cliente)+"}");}
            catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
        }
    }
    private static void tratar(HttpExchange e,AberturaOsService servico,AutorizadorLocal autorizador,ConsultaResponsavel responsavel,ConsultaCadastro cadastro,ConsultaItensAberturaCatalog catalog)throws IOException{
        try(e){
            if(e.getRequestURI().getRawPath().startsWith("/v1/ordens/reconciliacoes-abertura/")&&e.getRequestURI().getRawPath().endsWith("/retentativas")){auditoriaReconciliacao(e,servico,autorizador);return;}
            if(e.getRequestURI().getRawPath().startsWith("/v1/ordens/reconciliacoes-abertura/")&&e.getRequestURI().getRawPath().endsWith("/retentativa")){retentarReconciliacao(e,servico,autorizador);return;}
            if(e.getRequestURI().getRawPath().startsWith("/v1/ordens/reconciliacoes-abertura/")){solicitarReconciliacaoAbertura(e,servico,autorizador);return;}
            if(e.getRequestURI().getRawPath().startsWith("/v1/ordens/confirmacoes-customer/")&&e.getRequestURI().getRawPath().endsWith("/retentativas")){auditoriaConfirmacaoCustomer(e,servico,autorizador);return;}
            if(e.getRequestURI().getRawPath().startsWith("/v1/ordens/confirmacoes-customer/")&&e.getRequestURI().getRawPath().endsWith("/retentativa")){retentarConfirmacaoCustomer(e,servico,autorizador);return;}
            if("/v1/ordens/confirmacoes-customer".equals(e.getRequestURI().getRawPath())){listarConfirmacoesCustomer(e,servico,autorizador);return;}
            if(e.getRequestURI().getRawPath().startsWith("/v1/ordens/vencimentos-pendentes/")&&e.getRequestURI().getRawPath().endsWith("/retentativa")){retentarVencimento(e,servico,autorizador);return;}
            if(e.getRequestURI().getRawPath().startsWith("/v1/ordens/vencimentos-pendentes/")&&e.getRequestURI().getRawPath().endsWith("/retentativas")){consultarAuditoriaVencimento(e,servico,autorizador);return;}
            if("GET".equals(e.getRequestMethod())&&"/v1/ordens/metricas/tempo-medio".equals(e.getRequestURI().getRawPath())){consultarMedias(e,servico,autorizador);return;}
            if("GET".equals(e.getRequestMethod())&&e.getRequestURI().getRawPath().startsWith("/v1/ordens/")&&e.getRequestURI().getRawPath().endsWith("/metricas")){consultarMetricas(e,servico,autorizador);return;}
            if("GET".equals(e.getRequestMethod())&&"/v1/ordens/fila".equals(e.getRequestURI().getRawPath())){consultarFila(e,servico,autorizador,cadastro,responsavel);return;}
            if("GET".equals(e.getRequestMethod())&&"/v1/ordens/orcamentos-vencidos".equals(e.getRequestURI().getRawPath())){consultarOrcamentosVencidos(e,servico,autorizador);return;}
            if("GET".equals(e.getRequestMethod())&&"/v1/ordens/vencimentos-pendentes".equals(e.getRequestURI().getRawPath())){consultarVencimentosPendentes(e,servico,autorizador);return;}
            if("GET".equals(e.getRequestMethod())&&"/v1/ordens".equals(e.getRequestURI().getRawPath())){listarOrdens(e,servico,autorizador,cadastro,responsavel);return;}
            if("GET".equals(e.getRequestMethod())&&e.getRequestURI().getRawPath().startsWith("/v1/ordens/")&&e.getRequestURI().getRawPath().endsWith("/status")){
                consultarStatus(e,servico,autorizador,responsavel);return;
            }
            if("GET".equals(e.getRequestMethod())&&e.getRequestURI().getRawPath().startsWith("/v1/ordens/")){
                consultarOrdem(e,servico,autorizador,responsavel,cadastro);return;
            }
            if(!"/v1/ordens".equals(e.getRequestURI().getPath())){responder(e,404,"{\"erro\":\"Recurso não encontrado\"}");return;}
            if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","POST");responder(e,405,"{\"erro\":\"Método não permitido\"}");return;}
            var autenticacao=autorizador.autorizar(e.getRequestHeaders().get("Authorization"));
            if(autenticacao==AutorizadorLocal.Resultado.NAO_AUTENTICADO){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{\"erro\":\"Token inválido\"}");return;}
            if(autenticacao==AutorizadorLocal.Resultado.PROIBIDO){responder(e,403,"{\"erro\":\"Acesso negado\"}");return;}
            String contentType=e.getRequestHeaders().getFirst("Content-Type");
            if(contentType==null||!contentType.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{\"erro\":\"Envie application/json\"}");return;}
            byte[] corpo=e.getRequestBody().readNBytes(4097);
            if(corpo.length>4096){responder(e,413,"{\"erro\":\"Corpo excede limite\"}");return;}
            try{
                var chaves=e.getRequestHeaders().get("Idempotency-Key");
                if(chaves==null||chaves.size()!=1)throw new IllegalArgumentException("Chave de idempotência obrigatória");
                String chave=chaves.get(0);UUID requisicao=UUID.fromString(chave);
                if(!requisicao.toString().equalsIgnoreCase(chave))throw new IllegalArgumentException("UUID inválido");
                JsonNode n=JSON.readTree(corpo);
                if(n==null||!n.isObject()||!n.has("clienteId")||!n.has("veiculoId")||n.size()!=(n.has("itens")?3:2))throw new IllegalArgumentException("Corpo inválido");
                long cliente=identificador(n,"clienteId"),veiculo=identificador(n,"veiculoId");
                UUID operador=autorizador.operadorId(e.getRequestHeaders().get("Authorization"));if(operador==null)throw new IllegalArgumentException("Operador inválido");
                var itens=new java.util.ArrayList<AberturaOsService.ItemInicial>();var lista=n.get("itens");if(lista!=null&&!lista.isNull()){if(!lista.isArray()||lista.size()>500)throw new IllegalArgumentException("Itens inválidos");for(var item:lista){if(!item.isObject()||item.size()!=3||!item.path("tipo").isTextual()||!item.path("referenciaId").isIntegralNumber()||!item.path("referenciaId").canConvertToLong()||!item.path("quantidade").isIntegralNumber()||!item.path("quantidade").canConvertToInt())throw new IllegalArgumentException("Item inválido");itens.add(new AberturaOsService.ItemInicial(item.path("tipo").textValue().toUpperCase(java.util.Locale.ROOT),item.path("referenciaId").longValue(),item.path("quantidade").intValue()));}}
                String autorizacao=e.getRequestHeaders().getFirst("Authorization"),operadorLogin=autorizador.operadorLogin(e.getRequestHeaders().get("Authorization"));var resultado=itens.isEmpty()?servico.abrir(requisicao,cliente,veiculo,autorizacao,operador,operadorLogin):new CoordenadorAberturaSimples(servico,catalog::consultar).abrir(requisicao,cliente,veiculo,itens,autorizacao,operador,operadorLogin);
                String json=JSON.createObjectNode().put("osId",resultado.osId().toString()).put("sagaId",resultado.sagaId().toString()).put("numero",resultado.numero()).toString();
                responder(e,resultado.criada()?201:200,json);
            }catch(AberturaOsService.ClienteInvalido ex){responder(e,422,"{\"erro\":\"Cliente ou vínculo de veículo inválido\"}");}
             catch(AberturaOsService.CustomerIndisponivel|ConsultaItensAberturaCatalog.Indisponivel ex){responder(e,503,"{\"erro\":\"Dependência temporariamente indisponível\"}");}
             catch(ConsultaItensAberturaCatalog.ItemInvalido ex){responder(e,409,"{\"erro\":\"Item indisponível\"}");}
             catch(IllegalStateException ex){responder(e,409,"{\"erro\":\"Chave de idempotência já utilizada com outros dados\"}");}
             catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{\"erro\":\"Requisição inválida\"}");}
             catch(SQLException ex){responder(e,503,"{\"erro\":\"Serviço temporariamente indisponível\"}");}
        }
    }
    private static boolean gestor(HttpExchange e,AutorizadorLocal auth)throws IOException{
        String perfil=auth.perfil(e.getRequestHeaders().get("Authorization"));
        if(perfil==null){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{}");return false;}
        if(!"GESTOR".equals(perfil)){responder(e,403,"{}");return false;}return true;
    }
    private static void retentarReconciliacao(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        if(!gestor(e,auth))return;if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","POST");responder(e,405,"{}");return;}
        String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
        byte[] corpo=e.getRequestBody().readNBytes(4097);if(corpo.length>4096){responder(e,413,"{}");return;}
        try{
            if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();String caminho=e.getRequestURI().getRawPath();String valor=caminho.substring("/v1/ordens/reconciliacoes-abertura/".length(),caminho.length()-"/retentativa".length());UUID requisicao=UUID.fromString(valor);if(!requisicao.toString().equals(valor))throw new IllegalArgumentException();
            var chaves=e.getRequestHeaders().get("Idempotency-Key");if(chaves==null||chaves.size()!=1)throw new IllegalArgumentException();UUID operacao=UUID.fromString(chaves.get(0));if(!operacao.toString().equals(chaves.get(0)))throw new IllegalArgumentException();UUID operador=auth.operadorId(e.getRequestHeaders().get("Authorization"));if(operador==null)throw new IllegalArgumentException();
            var json=JSON.readTree(corpo);if(json==null||!json.isObject()||json.size()!=1||!json.has("motivo")||!json.get("motivo").isTextual())throw new IllegalArgumentException();boolean criada=servico.retentarReconciliacao(requisicao,operacao,operador,json.get("motivo").textValue());responder(e,criada?202:200,"{}");
        }catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23503".equals(ex.getSQLState())?404:503,"{}");}
    }
    private static void auditoriaReconciliacao(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        if(!gestor(e,auth))return;if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
        try{
            String caminho=e.getRequestURI().getRawPath();String valor=caminho.substring("/v1/ordens/reconciliacoes-abertura/".length(),caminho.length()-"/retentativas".length());UUID requisicao=UUID.fromString(valor);if(!requisicao.toString().equals(valor))throw new IllegalArgumentException();UUID apos=null;String query=e.getRequestURI().getRawQuery();if(query!=null){if(!query.startsWith("apos=")||query.length()!=41)throw new IllegalArgumentException();String cursor=query.substring(5);apos=UUID.fromString(cursor);if(!apos.toString().equals(cursor))throw new IllegalArgumentException();}
            var auditoria=servico.auditoriaReconciliacao(requisicao,apos);var out=JSON.createObjectNode();var itens=out.putArray("retentativas");for(var item:auditoria.retentativas())itens.addObject().put("id",item.id().toString()).put("operadorId",item.operadorId().toString()).put("motivo",item.motivo()).put("criadaEm",item.criadaEm().toString());out.put("haMais",auditoria.haMais());responder(e,200,out.toString());
        }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
    }
    private static void solicitarReconciliacaoAbertura(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        if(!gestor(e,auth))return;
        if("GET".equals(e.getRequestMethod())){
            try{if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();String valor=e.getRequestURI().getRawPath().substring("/v1/ordens/reconciliacoes-abertura/".length());UUID id=UUID.fromString(valor);if(!id.toString().equals(valor))throw new IllegalArgumentException();var item=servico.consultarReconciliacaoSemOrdem(id);if(item==null){responder(e,404,"{}");return;}var out=JSON.createObjectNode().put("requisicaoId",id.toString()).put("operacaoId",item.operacaoId().toString()).put("clienteId",item.clienteId()).put("veiculoId",item.veiculoId()).put("operadorId",item.operadorId().toString()).put("motivo",item.motivo()).put("criadaEm",item.criadaEm().toString()).put("tentativas",item.tentativas());if(item.concluidaEm()==null)out.putNull("concluidaEm");else out.put("concluidaEm",item.concluidaEm().toString());if(item.divergenteEm()==null)out.putNull("divergenteEm");else out.put("divergenteEm",item.divergenteEm().toString());responder(e,200,out.toString());}catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}return;
        }
        if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET, POST");responder(e,405,"{}");return;}
        String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
        byte[] corpo=e.getRequestBody().readNBytes(4097);if(corpo.length>4096){responder(e,413,"{}");return;}
        try{
            if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();String valor=e.getRequestURI().getRawPath().substring("/v1/ordens/reconciliacoes-abertura/".length());UUID requisicao=UUID.fromString(valor);if(!requisicao.toString().equals(valor))throw new IllegalArgumentException();
            var chaves=e.getRequestHeaders().get("Idempotency-Key");if(chaves==null||chaves.size()!=1)throw new IllegalArgumentException();UUID operacao=UUID.fromString(chaves.get(0));if(!operacao.toString().equals(chaves.get(0)))throw new IllegalArgumentException();UUID operador=auth.operadorId(e.getRequestHeaders().get("Authorization"));if(operador==null)throw new IllegalArgumentException();
            var json=JSON.readTree(corpo);if(json==null||!json.isObject()||json.size()!=3||!json.has("clienteId")||!json.has("veiculoId")||!json.has("motivo")||!json.get("motivo").isTextual())throw new IllegalArgumentException();long cliente=identificador(json,"clienteId"),veiculo=identificador(json,"veiculoId");
            boolean criada=servico.solicitarReconciliacaoSemOrdem(requisicao,cliente,veiculo,operacao,operador,json.get("motivo").textValue());responder(e,criada?202:200,"{}");
        }catch(UnsupportedOperationException ex){responder(e,404,"{}");}catch(AberturaOsService.CustomerIndisponivel ex){responder(e,503,"{}");}catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23505".equals(ex.getSQLState())?409:503,"{}");}
    }
    private static void listarConfirmacoesCustomer(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        if(!gestor(e,auth))return;if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
        try{UUID apos=null;String query=e.getRequestURI().getRawQuery();if(query!=null){if(!query.startsWith("apos=")||query.length()!=41)throw new IllegalArgumentException();String valor=query.substring(5);apos=UUID.fromString(valor);if(!apos.toString().equals(valor))throw new IllegalArgumentException();}
            var lista=servico.listarConfirmacoes(apos);var out=JSON.createObjectNode();var itens=out.putArray("confirmacoes");for(var item:lista.confirmacoes()){var n=itens.addObject().put("requisicaoId",item.requisicaoId().toString()).put("osId",item.osId().toString()).put("clienteId",item.clienteId()).put("veiculoId",item.veiculoId()).put("tentativas",item.tentativas()).put("criadaEm",item.criadaEm().toString()).put("proximaTentativaEm",item.proximaTentativaEm().toString());if(item.divergenteEm()==null)n.putNull("divergenteEm");else n.put("divergenteEm",item.divergenteEm().toString());}out.put("haMais",lista.haMais());responder(e,200,out.toString());
        }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
    }
    private static void auditoriaConfirmacaoCustomer(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        if(!gestor(e,auth))return;if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
        try{
            String caminho=e.getRequestURI().getRawPath(),texto=caminho.substring("/v1/ordens/confirmacoes-customer/".length(),caminho.length()-"/retentativas".length());UUID requisicao=UUID.fromString(texto);if(!requisicao.toString().equals(texto))throw new IllegalArgumentException();
            UUID apos=null;String query=e.getRequestURI().getRawQuery();if(query!=null){if(!query.startsWith("apos=")||query.length()!=41)throw new IllegalArgumentException();String valor=query.substring(5);apos=UUID.fromString(valor);if(!apos.toString().equals(valor))throw new IllegalArgumentException();}
            var auditoria=servico.auditoriaConfirmacao(requisicao,apos);var out=JSON.createObjectNode();var itens=out.putArray("retentativas");for(var item:auditoria.retentativas())itens.addObject().put("id",item.id().toString()).put("operadorId",item.operadorId().toString()).put("motivo",item.motivo()).put("criadaEm",item.criadaEm().toString());out.put("haMais",auditoria.haMais());responder(e,200,out.toString());
        }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
    }
    private static void retentarConfirmacaoCustomer(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        if(!gestor(e,auth))return;if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","POST");responder(e,405,"{}");return;}
        String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
        byte[] corpo=e.getRequestBody().readNBytes(4097);if(corpo.length>4096){responder(e,413,"{}");return;}
        try{if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();String caminho=e.getRequestURI().getRawPath(),texto=caminho.substring("/v1/ordens/confirmacoes-customer/".length(),caminho.length()-"/retentativa".length());UUID requisicao=UUID.fromString(texto);if(!requisicao.toString().equals(texto))throw new IllegalArgumentException();var chaves=e.getRequestHeaders().get("Idempotency-Key");if(chaves==null||chaves.size()!=1)throw new IllegalArgumentException();UUID operacao=UUID.fromString(chaves.get(0));if(!operacao.toString().equals(chaves.get(0)))throw new IllegalArgumentException();UUID operador=auth.operadorId(e.getRequestHeaders().get("Authorization"));if(operador==null)throw new IllegalArgumentException();var json=JSON.readTree(corpo);if(json==null||!json.isObject()||json.size()!=1||!json.has("motivo")||!json.get("motivo").isTextual())throw new IllegalArgumentException();boolean criada=servico.retentarConfirmacao(requisicao,operacao,operador,json.get("motivo").textValue());responder(e,criada?202:200,"{}");
        }catch(IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,"23503".equals(ex.getSQLState())?404:503,"{}");}
    }
    private static void consultarMetricas(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        String perfil=auth.perfil(e.getRequestHeaders().get("Authorization"));
        if(perfil==null){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{}");return;}
        if(!"GESTOR".equals(perfil)){responder(e,403,"{}");return;}
        try{
            String caminho=e.getRequestURI().getRawPath(),texto=caminho.substring("/v1/ordens/".length(),caminho.length()-"/metricas".length());
            if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();UUID id=UUID.fromString(texto);if(!id.toString().equals(texto))throw new IllegalArgumentException();
            var m=servico.metricas(id);if(m==null){responder(e,404,"{}");return;}
            var out=JSON.createObjectNode().put("osId",id.toString()).put("numero",m.numero()).put("status",m.status());
            if(m.criacao()==null)out.putNull("dataCriacao");else out.put("dataCriacao",m.criacao().toString());
            if(m.conclusao()==null){out.putNull("dataConclusao");out.putNull("dataFinalizacao");}else{out.put("dataConclusao",m.conclusao().toString());out.put("dataFinalizacao",m.conclusao().toString());}
            if(m.entrega()==null)out.putNull("dataEntrega");else out.put("dataEntrega",m.entrega().toString());
            if(m.execucaoMinutos()==null){out.putNull("tempoExecucaoMinutos");out.putNull("tempoExecucao");}else{out.put("tempoExecucaoMinutos",m.execucaoMinutos());out.put("tempoExecucao",formatarDuracao(m.execucaoMinutos()));}
            if(m.atendimentoMinutos()==null){out.putNull("tempoAtendimentoMinutos");out.putNull("tempoAtendimento");}else{out.put("tempoAtendimentoMinutos",m.atendimentoMinutos());out.put("tempoAtendimento",formatarDuracao(m.atendimentoMinutos()));}
            responder(e,200,out.toString());
        }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
    }
    static String formatarDuracao(long minutos){
        if(minutos<=0)return "0min";long dias=minutos/1440,horas=(minutos%1440)/60,min=minutos%60;var texto=new StringBuilder();if(dias>0)texto.append(dias).append("d ");if(horas>0)texto.append(horas).append("h ");if(min>0)texto.append(min).append("min");return texto.toString().trim();
    }
    private static String formatarMedia(Long minutos){return minutos==null||minutos<=0?"sem dados":formatarDuracao(minutos);}
    private static void retentarVencimento(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","POST");responder(e,405,"{}");return;}
        var acesso=auth.autorizar(e.getRequestHeaders().get("Authorization"));if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
        try{String path=e.getRequestURI().getRawPath(),prefixo="/v1/ordens/vencimentos-pendentes/",sufixo="/retentativa";if(e.getRequestURI().getRawQuery()!=null||e.getRequestBody().read()!=-1)throw new IllegalArgumentException();String texto=path.substring(prefixo.length(),path.length()-sufixo.length());UUID mensagem=UUID.fromString(texto);if(!mensagem.toString().equals(texto))throw new IllegalArgumentException();UUID operador=auth.operadorId(e.getRequestHeaders().get("Authorization"));if(operador==null)throw new IllegalArgumentException();var resultado=servico.retentarVencimento(mensagem,operador);int codigo=switch(resultado){case PROCESSADO->200;case AGUARDANDO_GERACAO->202;case DIVERGENTE->409;case NAO_ENCONTRADO->404;};responder(e,codigo,JSON.createObjectNode().put("resultado",resultado.name()).toString());}catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
    }
    private static void consultarAuditoriaVencimento(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
        var acesso=auth.autorizar(e.getRequestHeaders().get("Authorization"));if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
        try{
            String path=e.getRequestURI().getRawPath(),prefixo="/v1/ordens/vencimentos-pendentes/",sufixo="/retentativas",texto=path.substring(prefixo.length(),path.length()-sufixo.length());UUID mensagem=UUID.fromString(texto);if(!mensagem.toString().equals(texto))throw new IllegalArgumentException();
            UUID apos=null;String query=e.getRequestURI().getRawQuery();if(query!=null){if(!query.startsWith("apos=")||query.length()!=41)throw new IllegalArgumentException();String id=query.substring(5);apos=UUID.fromString(id);if(!apos.toString().equals(id))throw new IllegalArgumentException();}
            var resultado=servico.consultarAuditoriaVencimento(mensagem,apos);var out=JSON.createObjectNode();var tentativas=out.putArray("tentativas");for(var item:resultado.tentativas()){var no=tentativas.addObject().put("id",item.id().toString()).put("operadorId",item.operadorId().toString()).put("iniciadaEm",item.iniciadaEm().toString()).put("resultado",item.resultado());if(item.concluidaEm()==null)no.putNull("concluidaEm");else no.put("concluidaEm",item.concluidaEm().toString());}out.put("haMais",resultado.haMais());responder(e,200,out.toString());
        }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
    }
    private static void consultarVencimentosPendentes(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        var acesso=auth.autorizar(e.getRequestHeaders().get("Authorization"));if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
        try{UUID apos=null;String query=e.getRequestURI().getRawQuery();if(query!=null){if(!query.startsWith("apos=")||query.length()!=41)throw new IllegalArgumentException();String id=query.substring(5);apos=UUID.fromString(id);if(!apos.toString().equals(id))throw new IllegalArgumentException();}var resultado=servico.listarVencimentosPendentes(apos);var out=JSON.createObjectNode();var eventos=out.putArray("eventos");for(var item:resultado.eventos())eventos.addObject().put("mensagemId",item.mensagemId().toString()).put("geracaoId",item.geracaoId().toString()).put("sagaId",item.sagaId()).put("osId",item.osId()).put("orcamentoId",item.orcamentoId()).put("status",item.status()).put("recebidoEm",item.recebidoEm().toString());out.put("haMais",resultado.haMais());responder(e,200,out.toString());}catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
    }
    private static void consultarOrcamentosVencidos(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth)throws IOException{
        var acesso=auth.autorizar(e.getRequestHeaders().get("Authorization"));if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
        try{UUID apos=null;String query=e.getRequestURI().getRawQuery();if(query!=null){if(!query.startsWith("apos=")||query.length()!=41)throw new IllegalArgumentException();String id=query.substring(5);apos=UUID.fromString(id);if(!apos.toString().equals(id))throw new IllegalArgumentException();}var resultado=servico.listarOrcamentosVencidos(apos);var out=JSON.createObjectNode();var ordens=out.putArray("ordens");for(var item:resultado.ordens())ordens.addObject().put("osId",item.osId().toString()).put("numero",item.numero()).put("orcamentoId",item.orcamentoId()).put("versao",item.versao()).put("sinalizadoEm",item.sinalizadoEm().toString());out.put("haMais",resultado.haMais());responder(e,200,out.toString());}catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
    }
    private static void consultarFila(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth,ConsultaCadastro cadastro,ConsultaResponsavel responsavel)throws IOException{
        String perfil=auth.perfil(e.getRequestHeaders().get("Authorization"));
        if(perfil==null){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{}");return;}
        if(!java.util.Set.of("ATENDENTE","GESTOR","MECANICO").contains(perfil)){responder(e,403,"{}");return;}
        try{
            String query=e.getRequestURI().getRawQuery();Integer pagina=null;
            if(query!=null){if(!query.matches("pagina=(0|[1-9][0-9]*)"))throw new IllegalArgumentException();pagina=Integer.parseInt(query.substring(7));}
            var resultado=servico.fila(pagina);var out=JSON.createObjectNode();if(pagina==null)out.putNull("pagina");else out.put("pagina",pagina);var ordens=out.putArray("ordens");
            adicionarDetalhesPagina(ordens,resultado,servico,cadastro,responsavel);
            out.put("haMais",resultado.haMais());responder(e,200,out.toString());
        }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
    }
    private static void adicionarDetalhesPagina(com.fasterxml.jackson.databind.node.ArrayNode ordens,AberturaOsService.Lista resultado,AberturaOsService servico,ConsultaCadastro cadastro,ConsultaResponsavel responsavel)throws SQLException{
            var cache=new java.util.HashMap<String,Cadastro>();boolean indisponivel=cadastro==null,execucaoIndisponivel=responsavel==null;
            for(var item:resultado.ordens()){
                var saida=adicionarResumo(ordens,item);String chave=item.clienteId()+":"+item.veiculoId();Cadastro dados=cache.get(chave);
                if(dados==null&&!indisponivel)try{dados=cadastro.consultar(item.clienteId(),item.veiculoId());if(dados!=null)cache.put(chave,dados);}catch(IOException ex){indisponivel=true;}
                adicionarCadastro(saida,dados);
                var detalhe=servico.consultar(item.osId(),null,-1);
                if(detalhe==null||detalhe.dataFinalizacao()==null)saida.putNull("dataFinalizacao");else saida.put("dataFinalizacao",detalhe.dataFinalizacao().toString());
                if(detalhe==null||detalhe.atendenteNome()==null)saida.putNull("atendenteNome");else saida.put("atendenteNome",detalhe.atendenteNome());
                var registrados=servico.consultarItensRegistrados(item.osId(),null);saida.set("itensRegistrados",JSON.valueToTree(registrados.itens()));if(registrados.valorTotal()==null)saida.putNull("valorTotalRegistrado");else saida.put("valorTotalRegistrado",registrados.valorTotal());
                String nome=null;boolean disponivel=false;if(!execucaoIndisponivel)try{nome=responsavel.consultar(item.osId());disponivel=true;}catch(IOException ex){execucaoIndisponivel=true;}
                if(nome==null){nome=servico.consultarResponsavelDiagnostico(item.osId());if(nome!=null)disponivel=true;}if(nome==null)saida.putNull("mecanicoNome");else saida.put("mecanicoNome",nome);saida.put("responsavelDisponivel",disponivel);
            }
    }
    private static void listarOrdens(HttpExchange e,AberturaOsService servico,AutorizadorLocal auth,ConsultaCadastro cadastro,ConsultaResponsavel responsavel)throws IOException{
        var headers=e.getRequestHeaders().get("Authorization");String perfil=auth.perfil(headers);
        if(perfil==null){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{}");return;}
        if(!java.util.Set.of("ATENDENTE","GESTOR","CLIENTE").contains(perfil)){responder(e,403,"{}");return;}
        try{
            var parametros=new java.util.HashMap<String,String>();String query=e.getRequestURI().getRawQuery();
            if(query!=null)for(String parte:query.split("&",-1)){String[] par=parte.split("=",-1);if(par.length!=2||!java.util.Set.of("clienteId","status","apos","paginado").contains(par[0])||par[1].isEmpty()||parametros.putIfAbsent(par[0],par[1])!=null)throw new IllegalArgumentException();}
            Long cliente=null;if(parametros.containsKey("clienteId")){String valor=parametros.get("clienteId");if(!valor.matches("[1-9][0-9]*"))throw new IllegalArgumentException();cliente=Long.parseLong(valor);}
            if("CLIENTE".equals(perfil)){Long titular=auth.clienteId(headers);if(cliente!=null&&!cliente.equals(titular)){responder(e,403,"{}");return;}cliente=titular;}
            if("ATENDENTE".equals(perfil)&&cliente==null){responder(e,403,"{}");return;}
            if(!"GESTOR".equals(perfil)&&parametros.containsKey("status")){responder(e,403,"{}");return;}
            UUID apos=null;if(parametros.containsKey("apos")){String valor=parametros.get("apos");apos=UUID.fromString(valor);if(!apos.toString().equals(valor))throw new IllegalArgumentException();}
            if(parametros.containsKey("paginado")&&!"true".equals(parametros.get("paginado")))throw new IllegalArgumentException();
            var resultado=servico.listar(cliente,parametros.get("status"),apos,apos!=null||parametros.containsKey("paginado"));var out=JSON.createObjectNode();var ordens=out.putArray("ordens");
            adicionarDetalhesPagina(ordens,resultado,servico,cadastro,responsavel);
            out.put("haMais",resultado.haMais());responder(e,200,out.toString());
        }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
    }
    private static com.fasterxml.jackson.databind.node.ObjectNode adicionarResumo(com.fasterxml.jackson.databind.node.ArrayNode ordens,AberturaOsService.Resumo item){var saida=ordens.addObject().put("osId",item.osId().toString()).put("numero",item.numero()).put("clienteId",item.clienteId()).put("veiculoId",item.veiculoId()).put("status",item.status());if(item.dataCriacao()==null)saida.putNull("dataCriacao");else saida.put("dataCriacao",item.dataCriacao().toString());return saida;}
    private static void adicionarCadastro(com.fasterxml.jackson.databind.node.ObjectNode saida,Cadastro dados){saida.put("dadosCustomerDisponiveis",dados!=null);if(dados==null){saida.putNull("clienteNome");saida.putNull("clienteDocumento");saida.putNull("veiculoPlaca");saida.putNull("veiculoDescricao");}else{saida.put("clienteNome",dados.clienteNome());saida.put("clienteDocumento",dados.clienteDocumento());saida.put("veiculoPlaca",dados.veiculoPlaca());saida.put("veiculoDescricao",dados.veiculoDescricao());}}
    private static void consultarStatus(HttpExchange e,AberturaOsService servico,AutorizadorLocal autorizador,ConsultaResponsavel responsavel)throws IOException{
        var headers=e.getRequestHeaders().get("Authorization");String perfil=autorizador.perfil(headers);
        if(perfil==null){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{}");return;}
        if(!java.util.Set.of("ATENDENTE","GESTOR","MECANICO","CLIENTE").contains(perfil)){responder(e,403,"{}");return;}
        try{
            String caminho=e.getRequestURI().getRawPath(),texto=caminho.substring("/v1/ordens/".length(),caminho.length()-"/status".length());
            if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();UUID id=identificarOrdem(texto,servico);if(id==null){responder(e,404,"{}");return;}
            Long cliente="CLIENTE".equals(perfil)?autorizador.clienteId(headers):null;
            if("CLIENTE".equals(perfil)&&cliente==null){responder(e,403,"{}");return;}
            var ordem=servico.consultar(id,cliente,-1);if(ordem==null){responder(e,404,"{}");return;}
            var resposta=JSON.createObjectNode().put("status",ordem.status());
            if(texto.startsWith("numero/")){
                resposta.put("numero",ordem.numero());var atual=consultarResponsavel(servico,responsavel,id);
                if(atual.nome()==null)resposta.putNull("mecanicoNome");else resposta.put("mecanicoNome",atual.nome());resposta.put("responsavelDisponivel",atual.disponivel());
            }
            responder(e,200,resposta.toString());
        }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
    }
    private static void consultarOrdem(HttpExchange e,AberturaOsService servico,AutorizadorLocal autorizador,ConsultaResponsavel responsavel,ConsultaCadastro cadastro)throws IOException{
        var headers=e.getRequestHeaders().get("Authorization");var acesso=autorizador.autorizar(headers);
        if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{}");return;}
        Long cliente=autorizador.clienteId(headers);
        if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO&&cliente==null&&!"MECANICO".equals(autorizador.perfil(headers))){responder(e,403,"{}");return;}
        try{
            String texto=e.getRequestURI().getRawPath().substring("/v1/ordens/".length());UUID id=identificarOrdem(texto,servico);if(id==null){responder(e,404,"{}");return;}
            String query=e.getRequestURI().getRawQuery();long apos=-1;
            if(query!=null){if(!query.matches("apos=(0|[1-9][0-9]*)"))throw new IllegalArgumentException();apos=Long.parseLong(query.substring(5));}
            var ordem=servico.consultar(id,cliente,apos);if(ordem==null){responder(e,404,"{}");return;}
            var out=JSON.createObjectNode().put("osId",id.toString()).put("numero",ordem.numero()).put("clienteId",ordem.clienteId()).put("veiculoId",ordem.veiculoId()).put("status",ordem.status());
            Cadastro dados=null;if(cadastro!=null)try{dados=cadastro.consultar(ordem.clienteId(),ordem.veiculoId());}catch(IOException ex){/* Dados locais seguem disponíveis. */}
            adicionarCadastro(out,dados);
            if(ordem.dataCriacao()==null)out.putNull("dataCriacao");else out.put("dataCriacao",ordem.dataCriacao().toString());
            if(ordem.dataFinalizacao()==null)out.putNull("dataFinalizacao");else out.put("dataFinalizacao",ordem.dataFinalizacao().toString());
            if(ordem.operadorCriacaoId()==null)out.putNull("operadorCriacaoId");else out.put("operadorCriacaoId",ordem.operadorCriacaoId().toString());
            if(ordem.atendenteNome()==null)out.putNull("atendenteNome");else out.put("atendenteNome",ordem.atendenteNome());
            var atual=consultarResponsavel(servico,responsavel,id);if(atual.nome()==null)out.putNull("mecanicoNome");else out.put("mecanicoNome",atual.nome());out.put("responsavelDisponivel",atual.disponivel());
            out.set("itensIniciais",JSON.valueToTree(ordem.itensIniciais()));
            var registrados=servico.consultarItensRegistrados(id,cliente);out.set("itensRegistrados",JSON.valueToTree(registrados.itens()));if(registrados.valorTotal()==null)out.putNull("valorTotalRegistrado");else out.put("valorTotalRegistrado",registrados.valorTotal());
            if(ordem.orcamentoId()==null)out.putNull("orcamentoReferenciado");else out.putObject("orcamentoReferenciado").put("orcamentoId",ordem.orcamentoId()).put("versao",ordem.orcamentoVersao());
            var historico=out.putArray("historico");for(var h:ordem.historico())historico.addObject().put("versao",h.versao()).put("status",h.status()).put("registradoEm",h.registradoEm().toString());
            out.put("haMais",ordem.haMais());responder(e,200,out.toString());
        }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
    }
    private record ResponsavelConsultado(String nome,boolean disponivel){}
    private static ResponsavelConsultado consultarResponsavel(AberturaOsService servico,ConsultaResponsavel consulta,UUID id)throws SQLException{
        String nome=null;boolean disponivel=false;if(consulta!=null)try{nome=consulta.consultar(id);disponivel=true;}catch(IOException ex){/* A consulta da OS continua disponível. */}
        if(nome==null){nome=servico.consultarResponsavelDiagnostico(id);if(nome!=null)disponivel=true;}return new ResponsavelConsultado(nome,disponivel);
    }
    private static UUID identificarOrdem(String texto,AberturaOsService servico)throws SQLException{
        if(texto.startsWith("numero/"))return servico.identificarPorNumero(texto.substring("numero/".length()));
        UUID id=UUID.fromString(texto);if(!id.toString().equals(texto))throw new IllegalArgumentException();return id;
    }
    private static long identificador(JsonNode n,String campo){
        var v=n.path(campo);if(!v.isIntegralNumber()||!v.canConvertToLong()||v.longValue()<=0)throw new IllegalArgumentException("Identificador inválido");return v.longValue();
    }
    private static void responder(HttpExchange e,int status,String corpo)throws IOException{
        byte[] bytes=corpo.getBytes(StandardCharsets.UTF_8);e.getResponseHeaders().set("Content-Type","application/json; charset=utf-8");e.getResponseHeaders().set("Cache-Control","no-store");
        e.sendResponseHeaders(status,bytes.length);try(var out=e.getResponseBody()){out.write(bytes);}
    }
}
