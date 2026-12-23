package br.com.dgcar.os.application;

import br.com.dgcar.os.adapter.PostgresSagaRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;

public final class IniciarDiagnosticoService {
    private static final ObjectMapper JSON=new ObjectMapper();
    private final PostgresSagaRepository repo;
    public IniciarDiagnosticoService(PostgresSagaRepository repo){this.repo=Objects.requireNonNull(repo);}
    public boolean iniciar(UUID mensagem,UUID saga,UUID os,String correlacao)throws SQLException {
        Objects.requireNonNull(mensagem);Objects.requireNonNull(saga);Objects.requireNonNull(os);
        if(correlacao==null||correlacao.isBlank())throw new IllegalArgumentException("Correlação obrigatória");
        String conteudo=JSON.createObjectNode().put("correlationId",correlacao).toString();
        return repo.executarInicioDiagnostico(saga,os,mensagem,conteudo,estado->{
            estado.iniciarDiagnostico();var payload=JSON.createObjectNode().put("operationId",UUID.randomUUID().toString());
            return new PostgresSagaRepository.Resultado(true,new PostgresSagaRepository.Mensagem(UUID.randomUUID(),"SolicitarDiagnostico",2,"dgcar.comandos.v1","execution.diagnostico.solicitar.v2",correlacao,mensagem,payload.toString()));
        });
    }
}
