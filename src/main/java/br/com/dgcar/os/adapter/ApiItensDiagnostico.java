package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import br.com.dgcar.os.security.AutorizadorLocal;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.UUID;

final class ApiItensDiagnostico {
    private static final com.fasterxml.jackson.databind.ObjectMapper JSON=JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
    private ApiItensDiagnostico(){}
    static void tratar(HttpExchange e,AberturaOsService service,AutorizadorLocal auth,ConsultaItensAberturaCatalog catalog)throws IOException{
        try(e){
            String path=e.getRequestURI().getRawPath(),prefix="/v1/ordens/",suffix="/itens";
            if(!path.startsWith(prefix)||!path.endsWith(suffix)||e.getRequestURI().getRawQuery()!=null){responder(e,404);return;}
            if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","POST");responder(e,405);return;}
            String perfil=auth.perfil(e.getRequestHeaders().get("Authorization"));
            if(perfil==null){responder(e,401);return;}if(!"MECANICO".equals(perfil)&&!"GESTOR".equals(perfil)){responder(e,403);return;}
            var contentType=e.getRequestHeaders().getFirst("Content-Type");if(contentType==null||!contentType.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415);return;}
            try{
                String id=path.substring(prefix.length(),path.length()-suffix.length());UUID ordem=UUID.fromString(id);if(!ordem.toString().equals(id))throw new IllegalArgumentException();
                var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID key=UUID.fromString(keys.get(0));if(!key.toString().equals(keys.get(0)))throw new IllegalArgumentException();
                byte[] body=e.getRequestBody().readNBytes(65537);if(body.length>65536){responder(e,413);return;}
                var n=JSON.readTree(body);if(n==null||!n.isArray()||n.isEmpty()||n.size()>500)throw new IllegalArgumentException();var itens=new ArrayList<AberturaOsService.ItemInicial>();
                for(var item:n){var tipo=item.path("tipo");var ref=item.path("referenciaId");var quantidade=item.path("quantidade");if(!item.isObject()||item.size()!=3||!tipo.isTextual()||!ref.isIntegralNumber()||!ref.canConvertToLong()||!quantidade.isIntegralNumber()||!quantidade.canConvertToInt())throw new IllegalArgumentException();itens.add(new AberturaOsService.ItemInicial(tipo.textValue(),ref.longValue(),quantidade.intValue()));}
                responder(e,service.adicionarItensDiagnostico(key,ordem,itens,lista->catalog.consultar(lista,e.getRequestHeaders().getFirst("Authorization")))?202:200);
            }catch(ConsultaItensAberturaCatalog.ItemInvalido|IllegalStateException ex){responder(e,409);}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400);}catch(ConsultaItensAberturaCatalog.Indisponivel ex){responder(e,503);}catch(SQLException ex){responder(e,"23505".equals(ex.getSQLState())?409:503);}
        }
    }
    private static void responder(HttpExchange e,int status)throws IOException{byte[] body="{}".getBytes(StandardCharsets.UTF_8);e.getResponseHeaders().set("Content-Type","application/json");e.getResponseHeaders().set("Cache-Control","no-store");e.sendResponseHeaders(status,body.length);try(var out=e.getResponseBody()){out.write(body);}}
}
