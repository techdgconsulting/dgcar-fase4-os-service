package br.com.dgcar.os.application;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Gerencia a abertura e consultas locais das ordens e da Saga. */
public final class AberturaOsService {
    public record Resultado(UUID osId,UUID sagaId,String numero,boolean criada){}
    public record ItemInicial(String tipo,long referenciaId,int quantidade){
        public ItemInicial {if(!"PECA".equals(tipo)&&!"SERVICO".equals(tipo)||referenciaId<=0||quantidade<1||quantidade>9999)throw new IllegalArgumentException("Item inicial inválido");}
    }
    public record PrecoInicial(String tipo,long referenciaId,int quantidade,String descricao,java.math.BigDecimal valorUnitario,long versao){
        public PrecoInicial{
            new ItemInicial(tipo,referenciaId,quantidade);
            if(descricao==null||descricao.isBlank()||descricao.length()>500||valorUnitario==null||valorUnitario.signum()<0||versao<=0)throw new IllegalArgumentException("Preço inicial inválido");
            try{valorUnitario=valorUnitario.setScale(2,java.math.RoundingMode.UNNECESSARY);if(valorUnitario.precision()>15)throw new IllegalArgumentException("Preço inicial inválido");}catch(ArithmeticException ex){throw new IllegalArgumentException("Preço inicial inválido",ex);}
        }
    }
    public record AberturaRegistrada(UUID osId,long clienteId,long veiculoId){}
    public record Historico(long versao,String status,java.time.Instant registradoEm){}
    public record ItemRegistrado(String tipo,long referenciaId,int quantidade,String descricao,java.math.BigDecimal valorUnitario,java.math.BigDecimal subtotal){}
    public record ItensRegistrados(java.util.List<ItemRegistrado> itens,java.math.BigDecimal valorTotal){}
    public record Consulta(UUID osId,long clienteId,long veiculoId,String status,String numero,Long orcamentoId,Integer orcamentoVersao,java.time.Instant dataCriacao,java.time.Instant dataFinalizacao,UUID operadorCriacaoId,String atendenteNome,java.util.List<ItemInicial> itensIniciais,java.util.List<Historico> historico,boolean haMais){}
    public record Resumo(UUID osId,long clienteId,long veiculoId,String status,String numero,java.time.Instant dataCriacao){}
    public record Lista(java.util.List<Resumo> ordens,boolean haMais){}
    public record Medias(Long execucaoMinutos,Long atendimentoMinutos,long ordensEntregues,long comConclusao,long comEntrega){}
    public record Metricas(UUID osId,String numero,String status,java.time.Instant criacao,java.time.Instant conclusao,java.time.Instant entrega,Long execucaoMinutos,Long atendimentoMinutos){}
    public record OrcamentoVencido(UUID osId,String numero,long orcamentoId,int versao,java.time.Instant sinalizadoEm){}
    public record PendenciasVencimento(java.util.List<OrcamentoVencido> ordens,boolean haMais){}
    public record VencimentoPendente(UUID mensagemId,UUID geracaoId,String sagaId,String osId,long orcamentoId,String status,java.time.Instant recebidoEm){}
    public record ListaVencimentosPendentes(java.util.List<VencimentoPendente> eventos,boolean haMais){}
    public record ConfirmacaoPendente(UUID requisicaoId,UUID osId,long clienteId,long veiculoId,int tentativas,java.time.Instant criadaEm,java.time.Instant proximaTentativaEm,java.time.Instant divergenteEm){}
    public record ListaConfirmacoes(java.util.List<ConfirmacaoPendente> confirmacoes,boolean haMais){}
    public record RetentativaConfirmacao(UUID id,UUID operadorId,String motivo,java.time.Instant criadaEm){}
    public record AuditoriaConfirmacao(java.util.List<RetentativaConfirmacao> retentativas,boolean haMais){}
    public record ReconciliacaoAbertura(UUID operacaoId,long clienteId,long veiculoId,UUID operadorId,String motivo,java.time.Instant criadaEm,java.time.Instant concluidaEm,java.time.Instant divergenteEm,int tentativas){}
    public record RetentativaReconciliacao(UUID id,UUID operadorId,String motivo,java.time.Instant criadaEm){}
    public record AuditoriaReconciliacao(java.util.List<RetentativaReconciliacao> retentativas,boolean haMais){}
    public record TentativaVencimento(UUID id,UUID operadorId,java.time.Instant iniciadaEm,java.time.Instant concluidaEm,String resultado){}
    public record AuditoriaVencimento(java.util.List<TentativaVencimento> tentativas,boolean haMais){}
    public enum ResultadoRetentativaVencimento { PROCESSADO, AGUARDANDO_GERACAO, DIVERGENTE, NAO_ENCONTRADO }
    @FunctionalInterface public interface ValidadorCliente { boolean elegivel(long cliente,long veiculo,String autorizacao); }
    @FunctionalInterface public interface ReservadorCliente { UUID reservar(UUID requisicao,long cliente,long veiculo); }
    @FunctionalInterface public interface ConsultaReserva { boolean pendente(UUID requisicao,long cliente,long veiculo); }
    public static final class ClienteInvalido extends RuntimeException {}
    public static final class CustomerIndisponivel extends RuntimeException {
        public CustomerIndisponivel(Throwable causa){super(causa);}
    }
    private final DataSource banco;private final Duration prazoEstoque;private final ValidadorCliente validador;private final ReservadorCliente reservador;private final ConsultaReserva consultaReserva;
    public AberturaOsService(DataSource banco,Duration prazoEstoque,ValidadorCliente validador){
        this(banco,prazoEstoque,validador,null);
    }
    public AberturaOsService(DataSource banco,Duration prazoEstoque,ValidadorCliente validador,ReservadorCliente reservador){
        this(banco,prazoEstoque,validador,reservador,null);
    }
    public AberturaOsService(DataSource banco,Duration prazoEstoque,ValidadorCliente validador,ReservadorCliente reservador,ConsultaReserva consultaReserva){
        this.banco=Objects.requireNonNull(banco);this.prazoEstoque=Objects.requireNonNull(prazoEstoque);this.validador=Objects.requireNonNull(validador);
        this.reservador=reservador;this.consultaReserva=consultaReserva;
        if(prazoEstoque.isZero()||prazoEstoque.isNegative())throw new IllegalArgumentException("Prazo inválido");
    }
    public Resultado abrir(UUID requisicao,long clienteId,long veiculoId)throws SQLException{return abrir(requisicao,clienteId,veiculoId,null);}
    /** Registra itens para um diagnóstico inicial concluído sem itens e retoma a Saga. */
    public boolean adicionarItensDiagnostico(UUID requisicao,UUID ordem,java.util.List<ItemInicial> itens,java.util.function.Function<java.util.List<ItemInicial>,java.util.List<PrecoInicial>> consultarPrecos)throws SQLException{
        Objects.requireNonNull(requisicao);Objects.requireNonNull(ordem);
        var lista=java.util.List.copyOf(itens);if(lista.isEmpty()||lista.size()>500)throw new IllegalArgumentException("Itens inválidos");
        var agrupados=new java.util.LinkedHashMap<String,com.fasterxml.jackson.databind.node.ObjectNode>();var mapper=new com.fasterxml.jackson.databind.ObjectMapper();for(var item:lista){String chave=item.tipo()+":"+item.referenciaId();var anterior=agrupados.get(chave);if(anterior==null)agrupados.put(chave,mapper.createObjectNode().put("tipo",item.tipo()).put("referenciaId",item.referenciaId()).put("quantidade",item.quantidade()));else try{anterior.put("quantidade",Math.addExact(anterior.path("quantidade").asInt(),item.quantidade()));}catch(ArithmeticException ex){throw new IllegalArgumentException("Quantidade total inválida",ex);}}
        var consultaItens=mapper.createArrayNode();agrupados.values().forEach(consultaItens::add);
        final String conteudo;try{conteudo=new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(lista);}catch(com.fasterxml.jackson.core.JsonProcessingException ex){throw new IllegalArgumentException(ex);}
        try(var c=banco.getConnection()){c.setAutoCommit(false);try{
            UUID saga;String etapa,status;UUID consultaAtual;
            try(var q=c.prepareStatement("SELECT s.id,s.etapa,o.status,s.solicitacao_precos_id FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE o.id=? FOR UPDATE OF s,o")){q.setObject(1,ordem);try(var r=q.executeQuery()){if(!r.next())throw new IllegalArgumentException("OS não encontrada");saga=r.getObject(1,UUID.class);etapa=r.getString(2);status=r.getString(3);consultaAtual=r.getObject(4,UUID.class);}}
            try(var q=c.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?::text,0))")){q.setString(1,requisicao.toString());q.execute();}
            try(var q=c.prepareStatement("SELECT ordem_id,itens=CAST(? AS jsonb) FROM os_itens_diagnostico_pendente WHERE requisicao_id=?")){q.setString(1,conteudo);q.setObject(2,requisicao);try(var r=q.executeQuery()){if(r.next()){if(!ordem.equals(r.getObject(1,UUID.class))||!r.getBoolean(2))throw new IllegalArgumentException("Chave conflitante");c.commit();return false;}}}
            try(var q=c.prepareStatement("SELECT ordem_id,itens=CAST(? AS jsonb) FROM os_itens_antes_diagnostico WHERE requisicao_id=?")){q.setString(1,conteudo);q.setObject(2,requisicao);try(var r=q.executeQuery()){if(r.next()){if(!ordem.equals(r.getObject(1,UUID.class))||!r.getBoolean(2))throw new IllegalArgumentException("Chave conflitante");c.commit();return false;}}}
            if("RECEBIDA".equals(etapa)&&"RECEBIDA".equals(status)){
                registrarItensAntesDiagnostico(c,requisicao,ordem,saga,1,lista,conteudo,consultarPrecos);c.commit();return true;
            }
            if("EXECUCAO".equals(etapa)&&"EM_EXECUCAO".equals(status)){
                try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_fechamentos WHERE saga_id=?) OR EXISTS(SELECT 1 FROM os_inbox_fechamento WHERE conteudo->>'sagaId'=? AND conteudo->>'type'='ExecucaoConcluida') OR EXISTS(SELECT 1 FROM os_cancelamentos WHERE saga_id=?)")){q.setObject(1,saga);q.setString(2,saga.toString());q.setObject(3,saga);try(var r=q.executeQuery()){r.next();if(r.getBoolean(1))throw new IllegalStateException("Conclusão ou cancelamento pendente");}}
                int versao;try(var q=c.prepareStatement("SELECT COALESCE(max((payload->>'orcamentoVersao')::bigint),0)+1 FROM os_outbox WHERE saga_id=? AND tipo='SolicitarOrcamento'")){q.setObject(1,saga);try(var r=q.executeQuery()){r.next();long v=r.getLong(1);if(v<2||v>Integer.MAX_VALUE)throw new IllegalStateException("Versão de orçamento indisponível");versao=(int)v;}}
                registrarItensAntesDiagnostico(c,requisicao,ordem,saga,versao,lista,conteudo,consultarPrecos);c.commit();return true;
            }
            if(!"DIAGNOSTICO".equals(etapa)||!"EM_DIAGNOSTICO".equals(status)||consultaAtual!=null)throw new IllegalStateException("OS não aguarda itens de diagnóstico");
            UUID diagnostico=null;try(var q=c.prepareStatement("SELECT d.mensagem_id FROM os_diagnosticos_recebidos d JOIN os_sagas s ON s.id=d.saga_id JOIN os_outbox b ON b.id=s.solicitacao_diagnostico_id WHERE d.saga_id=? AND d.os_id=? AND d.resultado='AGUARDANDO_ITENS' AND d.conteudo->'payload'->>'operationId'=b.payload->>'operationId' FOR UPDATE OF d")){q.setObject(1,saga);q.setObject(2,ordem);try(var r=q.executeQuery()){if(r.next()){diagnostico=r.getObject(1,UUID.class);if(r.next())throw new IllegalStateException("Diagnósticos pendentes conflitantes");}}}
            if(diagnostico==null){
                int versao;try(var q=c.prepareStatement("SELECT s.diagnostico_orcamento_versao,NOT EXISTS (SELECT 1 FROM os_diagnosticos_recebidos d JOIN os_outbox b ON b.id=s.solicitacao_diagnostico_id WHERE d.saga_id=s.id AND d.resultado<>'RECONCILIAR' AND d.conteudo->'payload'->>'operationId'=b.payload->>'operationId') FROM os_sagas s WHERE s.id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){if(!r.next()||!r.getBoolean(2))throw new IllegalStateException("Diagnóstico não permite inclusão");versao=r.getInt(1);}}
                registrarItensAntesDiagnostico(c,requisicao,ordem,saga,versao,lista,conteudo,consultarPrecos);c.commit();return true;
            }
            var precos=java.util.List.copyOf(Objects.requireNonNull(consultarPrecos).apply(lista));validarPrecos(lista,precos);
            final String precosJson;try{precosJson=new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(precos);}catch(com.fasterxml.jackson.core.JsonProcessingException ex){throw new IllegalArgumentException("Preços inválidos",ex);}
            UUID consulta=UUID.randomUUID(),operacao=UUID.randomUUID();
            try(var q=c.prepareStatement("INSERT INTO os_itens_diagnostico_pendente(requisicao_id,ordem_id,saga_id,diagnostico_mensagem_id,itens,consulta_id,precos) VALUES (?,?,?,?,CAST(? AS jsonb),?,CAST(? AS jsonb))")){q.setObject(1,requisicao);q.setObject(2,ordem);q.setObject(3,saga);q.setObject(4,diagnostico);q.setString(5,conteudo);q.setObject(6,consulta);q.setString(7,precosJson);q.executeUpdate();}
            try(var q=c.prepareStatement("""
                INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
                SELECT ?,?,'ConsultarPrecos',jsonb_build_object('operationId',?::text,'diagnosticoId',conteudo->'payload'->>'diagnosticoId','itens',CAST(? AS jsonb)),
                    'dgcar.comandos.v1','catalog.precos.consultar.v2',conteudo->>'correlationId',mensagem_id,2 FROM os_diagnosticos_recebidos WHERE mensagem_id=?
                """)){q.setObject(1,consulta);q.setObject(2,saga);q.setString(3,operacao.toString());q.setString(4,consultaItens.toString());q.setObject(5,diagnostico);if(q.executeUpdate()!=1)throw new SQLException("Diagnóstico não encontrado");}
            try(var q=c.prepareStatement("UPDATE os_sagas SET solicitacao_precos_id=? WHERE id=?")){q.setObject(1,consulta);q.setObject(2,saga);q.executeUpdate();}
            try(var q=c.prepareStatement("UPDATE os_diagnosticos_recebidos SET resultado='AGUARDANDO_PRECOS' WHERE mensagem_id=?")){q.setObject(1,diagnostico);q.executeUpdate();}
            c.commit();return true;
        }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException x){ex.addSuppressed(x);}throw ex;}}
    }
    private static void registrarItensAntesDiagnostico(java.sql.Connection c,UUID requisicao,UUID ordem,UUID saga,int versao,java.util.List<ItemInicial> lista,String conteudo,java.util.function.Function<java.util.List<ItemInicial>,java.util.List<PrecoInicial>> consultarPrecos)throws SQLException{
        try(var q=c.prepareStatement("SELECT COALESCE((SELECT jsonb_array_length(itens_iniciais) FROM os_aberturas WHERE ordem_id=? AND ?=1),0)+COALESCE((SELECT sum(jsonb_array_length(itens)) FROM os_itens_antes_diagnostico WHERE saga_id=? AND orcamento_versao=?),0)")){q.setObject(1,ordem);q.setInt(2,versao);q.setObject(3,saga);q.setInt(4,versao);try(var r=q.executeQuery()){r.next();if(r.getLong(1)+lista.size()>500)throw new IllegalStateException("Limite de itens anteriores ao diagnóstico excedido");}}
        var precos=java.util.List.copyOf(Objects.requireNonNull(consultarPrecos).apply(lista));validarPrecos(lista,precos);
        final String json;try{json=new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(precos);}catch(com.fasterxml.jackson.core.JsonProcessingException ex){throw new IllegalArgumentException("Preços inválidos",ex);}
        try(var q=c.prepareStatement("INSERT INTO os_itens_antes_diagnostico(requisicao_id,ordem_id,saga_id,itens,precos,orcamento_versao) VALUES (?,?,?,CAST(? AS jsonb),CAST(? AS jsonb),?)")){q.setObject(1,requisicao);q.setObject(2,ordem);q.setObject(3,saga);q.setString(4,conteudo);q.setString(5,json);q.setInt(6,versao);q.executeUpdate();}
    }
    /** Inicia o diagnóstico apenas após a ação do mecânico ou gestor. */
    public boolean iniciarDiagnostico(UUID requisicao,UUID ordem,UUID operador)throws SQLException{return iniciarDiagnostico(requisicao,ordem,operador,null);}
    public boolean iniciarDiagnostico(UUID requisicao,UUID ordem,UUID operador,String login)throws SQLException{
        Objects.requireNonNull(requisicao);Objects.requireNonNull(ordem);Objects.requireNonNull(operador);
        if(login!=null&&(login.isBlank()||login.length()>120||login.codePoints().anyMatch(Character::isISOControl)))throw new IllegalArgumentException("Login inválido");
        try(var c=banco.getConnection()){c.setAutoCommit(false);try{
            try(var q=c.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?::text,0))")){q.setString(1,requisicao.toString());q.execute();}
            try(var q=c.prepareStatement("SELECT ordem_id,operador_id,operador_login FROM os_inicios_diagnostico WHERE requisicao_id=?")){q.setObject(1,requisicao);try(var r=q.executeQuery()){if(r.next()){if(!ordem.equals(r.getObject(1,UUID.class))||!operador.equals(r.getObject(2,UUID.class))||!Objects.equals(login,r.getString(3)))throw new IllegalStateException("Chave conflitante");c.commit();return false;}}}
            UUID saga;long cliente,versao;String numero;
            try(var q=c.prepareStatement("SELECT s.id,s.etapa,o.status,o.cliente_id,o.numero,s.versao FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE o.id=? FOR UPDATE OF s,o")){q.setObject(1,ordem);try(var r=q.executeQuery()){if(!r.next())throw new IllegalArgumentException("OS não encontrada");if(!"RECEBIDA".equals(r.getString(2))||!"RECEBIDA".equals(r.getString(3)))throw new IllegalStateException("OS não aguarda início do diagnóstico");saga=r.getObject(1,UUID.class);cliente=r.getLong(4);numero=r.getString(5);versao=r.getLong(6)+1;}}
            UUID comando=UUID.randomUUID(),operacao=UUID.randomUUID();
            try(var q=c.prepareStatement("INSERT INTO os_inicios_diagnostico(requisicao_id,ordem_id,operador_id,operador_login) VALUES (?,?,?,?)")){q.setObject(1,requisicao);q.setObject(2,ordem);q.setObject(3,operador);q.setString(4,login);q.executeUpdate();}
            try(var q=c.prepareStatement("UPDATE os_ordens SET status='EM_DIAGNOSTICO' WHERE id=?")){q.setObject(1,ordem);q.executeUpdate();}
            try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='DIAGNOSTICO',versao=?,solicitacao_diagnostico_id=? WHERE id=?")){q.setLong(1,versao);q.setObject(2,comando);q.setObject(3,saga);q.executeUpdate();}
            try(var q=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,?,'SOLICITAR_DIAGNOSTICO','EM_DIAGNOSTICO','DIAGNOSTICO')")){q.setObject(1,saga);q.setLong(2,versao);q.executeUpdate();}
            try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,'SolicitarDiagnostico',jsonb_build_object('operationId',?::text,'permiteSemItens',true),'dgcar.comandos.v1','execution.diagnostico.solicitar.v2',?,?,2)")){q.setObject(1,comando);q.setObject(2,saga);q.setString(3,operacao.toString());q.setString(4,requisicao.toString());q.setObject(5,requisicao);q.executeUpdate();}
            try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao,criado_em) VALUES (?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',?::bigint,'tipo','STATUS_OS','assunto',?::text,'corpo',?::text),'dgcar.comandos.v1','notification.enviar.v1',?,?,2,clock_timestamp())")){q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,UUID.randomUUID().toString());q.setLong(4,cliente);q.setString(5,"Atualização da OS: EM_DIAGNOSTICO");q.setString(6,"A ordem de serviço "+numero+" está com status EM_DIAGNOSTICO.");q.setString(7,requisicao.toString());q.setObject(8,requisicao);q.executeUpdate();}
            c.commit();return true;
        }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException x){ex.addSuppressed(x);}throw ex;}}
    }
    public String consultarResponsavelDiagnostico(UUID ordem)throws SQLException{
        Objects.requireNonNull(ordem);
        try(var c=banco.getConnection();var q=c.prepareStatement("SELECT operador_login FROM os_inicios_diagnostico WHERE ordem_id=?")){q.setObject(1,ordem);try(var r=q.executeQuery()){return r.next()?r.getString(1):null;}}
    }
    public boolean pertenceAoCliente(UUID osId,long clienteId)throws SQLException{
        Objects.requireNonNull(osId);if(clienteId<=0)throw new IllegalArgumentException("Cliente inválido");
        try(var c=banco.getConnection();var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_ordens WHERE id=? AND cliente_id=?)")){q.setObject(1,osId);q.setLong(2,clienteId);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}
    }
    public boolean existeVinculoCliente(long clienteId)throws SQLException{return existeVinculo("cliente_id",clienteId);}
    public boolean existeVinculoVeiculo(long veiculoId)throws SQLException{return existeVinculo("veiculo_id",veiculoId);}
    public AberturaRegistrada consultarAbertura(UUID requisicao)throws SQLException{
        Objects.requireNonNull(requisicao);
        try(var c=banco.getConnection();var q=c.prepareStatement("SELECT ordem_id,cliente_id,veiculo_id FROM os_aberturas WHERE requisicao_id=?")){q.setObject(1,requisicao);try(var r=q.executeQuery()){return r.next()?new AberturaRegistrada(r.getObject(1,UUID.class),r.getLong(2),r.getLong(3)):null;}}
    }
    /** Impede novas aberturas para a chave somente quando não existe OS registrada. */
    public boolean encerrarAberturaSemOrdem(UUID requisicao)throws SQLException{
        Objects.requireNonNull(requisicao);
        try(var c=banco.getConnection()){c.setAutoCommit(false);try{
            boolean encerrada=travarBarreira(c,requisicao);
            if(encerrada){c.commit();return true;}
            try(var q=c.prepareStatement("SELECT 1 FROM os_aberturas WHERE requisicao_id=?")){q.setObject(1,requisicao);try(var r=q.executeQuery()){if(r.next()){c.commit();return false;}}}
            try(var q=c.prepareStatement("UPDATE os_barreiras_abertura SET encerrada=true,encerrada_em=clock_timestamp() WHERE requisicao_id=?")){q.setObject(1,requisicao);if(q.executeUpdate()!=1)throw new SQLException("Barreira não encontrada");}
            c.commit();return true;
        }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException falha){ex.addSuppressed(falha);}throw ex;}}
    }
    private static boolean travarBarreira(java.sql.Connection c,UUID requisicao)throws SQLException{
        try(var q=c.prepareStatement("INSERT INTO os_barreiras_abertura(requisicao_id) VALUES (?) ON CONFLICT(requisicao_id) DO NOTHING")){q.setObject(1,requisicao);q.executeUpdate();}
        try(var q=c.prepareStatement("SELECT encerrada FROM os_barreiras_abertura WHERE requisicao_id=? FOR UPDATE")){q.setObject(1,requisicao);try(var r=q.executeQuery()){if(!r.next())throw new SQLException("Barreira não encontrada");return r.getBoolean(1);}}
    }
    /** Vincula uma chave ao conteúdo da abertura completa antes de chamar outros serviços. */
    public void vincularAberturaCompleta(UUID requisicao,byte[] digest)throws SQLException{
        Objects.requireNonNull(requisicao);validarDigest(digest);
        try(var c=banco.getConnection()){c.setAutoCommit(false);try{
            if(travarBarreira(c,requisicao))throw new IllegalStateException("Abertura encerrada para reconciliação");
            try(var q=c.prepareStatement("SELECT conteudo_digest FROM os_chaves_abertura_completa WHERE requisicao_id=?")){q.setObject(1,requisicao);try(var r=q.executeQuery()){if(r.next()){if(!java.util.Arrays.equals(digest,r.getBytes(1)))throw new IllegalStateException("Chave com conteúdo conflitante");c.commit();return;}}}
            try(var q=c.prepareStatement("SELECT 1 FROM os_aberturas WHERE requisicao_id=?")){q.setObject(1,requisicao);try(var r=q.executeQuery()){if(r.next())throw new IllegalStateException("Chave já utilizada na abertura simples");}}
            try(var q=c.prepareStatement("INSERT INTO os_chaves_abertura_completa(requisicao_id,conteudo_digest) VALUES (?,?)")){q.setObject(1,requisicao);q.setBytes(2,digest);q.executeUpdate();}c.commit();
        }catch(SQLException|RuntimeException e){try{c.rollback();}catch(SQLException falha){e.addSuppressed(falha);}throw e;}}
    }
    private static void validarDigest(byte[] digest){if(digest==null||digest.length!=32)throw new IllegalArgumentException("Conteúdo inválido");}
    private static void verificarChave(java.sql.Connection c,UUID requisicao,byte[] digest)throws SQLException{
        try(var q=c.prepareStatement("SELECT conteudo_digest FROM os_chaves_abertura_completa WHERE requisicao_id=?")){q.setObject(1,requisicao);try(var r=q.executeQuery()){
            if(r.next()){if(digest==null||!java.util.Arrays.equals(digest,r.getBytes(1)))throw new IllegalStateException("Chave com conteúdo conflitante");}
            else if(digest!=null)throw new IllegalStateException("Chave de abertura completa não vinculada");
        }}
    }
    public Resultado consultarResultadoCompleta(UUID requisicao,byte[] digest)throws SQLException{
        Objects.requireNonNull(requisicao);validarDigest(digest);
        try(var c=banco.getConnection()){
            verificarChave(c,requisicao,digest);
            try(var q=c.prepareStatement("SELECT a.ordem_id,a.saga_id,o.numero FROM os_aberturas a JOIN os_ordens o ON o.id=a.ordem_id WHERE a.requisicao_id=?")){q.setObject(1,requisicao);try(var r=q.executeQuery()){return r.next()?new Resultado(r.getObject(1,UUID.class),r.getObject(2,UUID.class),r.getString(3),false):null;}}
        }
    }
    public java.util.List<PrecoInicial> consultarPrecosPreparados(UUID requisicao,byte[] digest)throws SQLException{
        Objects.requireNonNull(requisicao);validarDigest(digest);
        try(var c=banco.getConnection()){
            verificarChave(c,requisicao,digest);
            try(var q=c.prepareStatement("SELECT precos_preparados::text FROM os_chaves_abertura_completa WHERE requisicao_id=?")){q.setObject(1,requisicao);try(var r=q.executeQuery()){if(!r.next())throw new SQLException("Chave não encontrada");return lerPrecos(r.getString(1));}}
        }
    }
    public java.util.List<PrecoInicial> registrarPrecosPreparados(UUID requisicao,byte[] digest,java.util.List<ItemInicial> itens,java.util.List<PrecoInicial> precos)throws SQLException{
        Objects.requireNonNull(requisicao);validarDigest(digest);var seguros=java.util.List.copyOf(precos);validarPrecos(java.util.List.copyOf(itens),seguros);
        final String json;try{json=new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(seguros);}catch(com.fasterxml.jackson.core.JsonProcessingException ex){throw new IllegalArgumentException("Preços inválidos",ex);}
        try(var c=banco.getConnection()){c.setAutoCommit(false);try{
            if(travarBarreira(c,requisicao))throw new IllegalStateException("Abertura encerrada para reconciliação");verificarChave(c,requisicao,digest);
            try(var q=c.prepareStatement("UPDATE os_chaves_abertura_completa SET precos_preparados=COALESCE(precos_preparados,CAST(? AS jsonb)) WHERE requisicao_id=? RETURNING precos_preparados::text")){q.setString(1,json);q.setObject(2,requisicao);try(var r=q.executeQuery()){if(!r.next())throw new SQLException("Chave não encontrada");var armazenados=lerPrecos(r.getString(1));validarPrecos(itens,armazenados);c.commit();return armazenados;}}
        }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException falha){ex.addSuppressed(falha);}throw ex;}}
    }
    private static java.util.List<PrecoInicial> lerPrecos(String json)throws SQLException{
        if(json==null)return null;try{return java.util.List.copyOf(java.util.Arrays.asList(new com.fasterxml.jackson.databind.ObjectMapper().readValue(json,PrecoInicial[].class)));}catch(com.fasterxml.jackson.core.JsonProcessingException|IllegalArgumentException ex){throw new SQLException("Preços armazenados inválidos",ex);}
    }
    private static void validarPrecos(java.util.List<ItemInicial> itens,java.util.List<PrecoInicial> precos){
        if(precos.size()!=itens.size())throw new IllegalArgumentException("Preços incompletos");
        for(int i=0;i<itens.size();i++){var item=itens.get(i);var preco=precos.get(i);if(!item.tipo().equals(preco.tipo())||item.referenciaId()!=preco.referenciaId()||item.quantidade()!=preco.quantidade())throw new IllegalArgumentException("Preço não corresponde ao item");}
    }
    /** Registra a intenção de resolver uma reserva; não altera o Customer. */
    public boolean registrarReconciliacaoSemOrdem(UUID requisicao,long cliente,long veiculo,UUID operacao,UUID operador,String motivo)throws SQLException{
        Objects.requireNonNull(requisicao);Objects.requireNonNull(operacao);Objects.requireNonNull(operador);
        if(cliente<=0||veiculo<=0||motivo==null||motivo.isBlank()||motivo.length()>500||motivo.codePoints().anyMatch(Character::isISOControl))throw new IllegalArgumentException("Dados de reconciliação inválidos");
        try(var c=banco.getConnection()){c.setAutoCommit(false);try{
            travarBarreira(c,requisicao);
            try(var q=c.prepareStatement("SELECT operacao_id,cliente_id,veiculo_id,operador_id,motivo FROM os_reconciliacoes_abertura WHERE requisicao_id=?")){q.setObject(1,requisicao);try(var r=q.executeQuery()){if(r.next()){if(!operacao.equals(r.getObject(1,UUID.class))||cliente!=r.getLong(2)||veiculo!=r.getLong(3)||!operador.equals(r.getObject(4,UUID.class))||!motivo.equals(r.getString(5)))throw new IllegalStateException("Reconciliação conflitante");c.commit();return false;}}}
            try(var q=c.prepareStatement("SELECT 1 FROM os_aberturas WHERE requisicao_id=?")){q.setObject(1,requisicao);try(var r=q.executeQuery()){if(r.next())throw new IllegalStateException("Abertura já registrada");}}
            try(var q=c.prepareStatement("UPDATE os_barreiras_abertura SET encerrada=true,encerrada_em=COALESCE(encerrada_em,clock_timestamp()) WHERE requisicao_id=?")){q.setObject(1,requisicao);if(q.executeUpdate()!=1)throw new SQLException("Barreira não encontrada");}
            try(var q=c.prepareStatement("INSERT INTO os_reconciliacoes_abertura(requisicao_id,operacao_id,cliente_id,veiculo_id,operador_id,motivo) VALUES (?,?,?,?,?,?)")){q.setObject(1,requisicao);q.setObject(2,operacao);q.setLong(3,cliente);q.setLong(4,veiculo);q.setObject(5,operador);q.setString(6,motivo);q.executeUpdate();}
            c.commit();return true;
        }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException falha){ex.addSuppressed(falha);}throw ex;}}
    }
    public boolean solicitarReconciliacaoSemOrdem(UUID requisicao,long cliente,long veiculo,UUID operacao,UUID operador,String motivo)throws SQLException{
        if(consultaReserva==null)throw new UnsupportedOperationException("Reconciliação desabilitada");
        Objects.requireNonNull(requisicao);Objects.requireNonNull(operacao);Objects.requireNonNull(operador);
        if(cliente<=0||veiculo<=0||motivo==null||motivo.isBlank()||motivo.length()>500||motivo.codePoints().anyMatch(Character::isISOControl))throw new IllegalArgumentException("Dados de reconciliação inválidos");
        try(var c=banco.getConnection();var q=c.prepareStatement("SELECT operacao_id,cliente_id,veiculo_id,operador_id,motivo FROM os_reconciliacoes_abertura WHERE requisicao_id=?")){q.setObject(1,requisicao);try(var r=q.executeQuery()){if(r.next()){if(!operacao.equals(r.getObject(1,UUID.class))||cliente!=r.getLong(2)||veiculo!=r.getLong(3)||!operador.equals(r.getObject(4,UUID.class))||!motivo.equals(r.getString(5)))throw new IllegalStateException("Reconciliação conflitante");return false;}}}
        if(!consultaReserva.pendente(requisicao,cliente,veiculo))throw new IllegalStateException("Reserva não está pendente");
        return registrarReconciliacaoSemOrdem(requisicao,cliente,veiculo,operacao,operador,motivo);
    }
    public ReconciliacaoAbertura consultarReconciliacaoSemOrdem(UUID requisicao)throws SQLException{
        Objects.requireNonNull(requisicao);
        try(var c=banco.getConnection();var q=c.prepareStatement("SELECT operacao_id,cliente_id,veiculo_id,operador_id,motivo,criada_em,concluida_em,divergente_em,tentativas FROM os_reconciliacoes_abertura WHERE requisicao_id=?")){q.setObject(1,requisicao);try(var r=q.executeQuery()){if(!r.next())return null;var concluida=r.getTimestamp(7);var divergente=r.getTimestamp(8);return new ReconciliacaoAbertura(r.getObject(1,UUID.class),r.getLong(2),r.getLong(3),r.getObject(4,UUID.class),r.getString(5),r.getTimestamp(6).toInstant(),concluida==null?null:concluida.toInstant(),divergente==null?null:divergente.toInstant(),r.getInt(9));}}
    }
    public boolean retentarReconciliacao(UUID requisicao,UUID operacao,UUID operador,String motivo)throws SQLException{
        Objects.requireNonNull(requisicao);Objects.requireNonNull(operacao);Objects.requireNonNull(operador);
        if(motivo==null||motivo.isBlank()||motivo.length()>500||motivo.codePoints().anyMatch(Character::isISOControl))throw new IllegalArgumentException("Motivo inválido");
        try(var c=banco.getConnection()){c.setAutoCommit(false);try{
            int inserida;try(var q=c.prepareStatement("INSERT INTO os_retentativas_reconciliacao_abertura(id,requisicao_id,operador_id,motivo) VALUES (?,?,?,?) ON CONFLICT(id) DO NOTHING")){q.setObject(1,operacao);q.setObject(2,requisicao);q.setObject(3,operador);q.setString(4,motivo);inserida=q.executeUpdate();}
            if(inserida==0){try(var q=c.prepareStatement("SELECT requisicao_id,operador_id,motivo FROM os_retentativas_reconciliacao_abertura WHERE id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(!r.next()||!requisicao.equals(r.getObject(1,UUID.class))||!operador.equals(r.getObject(2,UUID.class))||!motivo.equals(r.getString(3)))throw new IllegalStateException("Operação conflitante");}}c.commit();return false;}
            try(var q=c.prepareStatement("UPDATE os_reconciliacoes_abertura SET divergente_em=NULL,proxima_tentativa_em=clock_timestamp() WHERE requisicao_id=? AND concluida_em IS NULL AND divergente_em IS NOT NULL")){q.setObject(1,requisicao);if(q.executeUpdate()!=1)throw new IllegalStateException("Reconciliação não está divergente");}
            c.commit();return true;
        }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException falha){ex.addSuppressed(falha);}throw ex;}}
    }
    public AuditoriaReconciliacao auditoriaReconciliacao(UUID requisicao,UUID apos)throws SQLException{
        Objects.requireNonNull(requisicao);
        try(var c=banco.getConnection();var q=c.prepareStatement("SELECT id,operador_id,motivo,criada_em FROM os_retentativas_reconciliacao_abertura WHERE requisicao_id=? AND (?::uuid IS NULL OR id>?::uuid) ORDER BY id LIMIT 101")){q.setObject(1,requisicao);q.setObject(2,apos);q.setObject(3,apos);try(var r=q.executeQuery()){var itens=new java.util.ArrayList<RetentativaReconciliacao>();boolean mais=false;while(r.next()){if(itens.size()==100){mais=true;break;}itens.add(new RetentativaReconciliacao(r.getObject(1,UUID.class),r.getObject(2,UUID.class),r.getString(3),r.getTimestamp(4).toInstant()));}return new AuditoriaReconciliacao(java.util.List.copyOf(itens),mais);}}
    }
    public ListaConfirmacoes listarConfirmacoes(UUID apos)throws SQLException{
        String sql="SELECT p.requisicao_id,a.ordem_id,a.cliente_id,a.veiculo_id,p.tentativas,p.criada_em,p.proxima_tentativa_em,p.divergente_em FROM os_confirmacoes_abertura_customer p JOIN os_aberturas a ON a.requisicao_id=p.requisicao_id WHERE p.confirmada_em IS NULL AND (?::uuid IS NULL OR p.requisicao_id>?::uuid) ORDER BY p.requisicao_id LIMIT 101";
        try(var c=banco.getConnection();var q=c.prepareStatement(sql)){q.setObject(1,apos);q.setObject(2,apos);try(var r=q.executeQuery()){var itens=new java.util.ArrayList<ConfirmacaoPendente>();boolean mais=false;while(r.next()){if(itens.size()==100){mais=true;break;}var divergente=r.getTimestamp(8);itens.add(new ConfirmacaoPendente(r.getObject(1,UUID.class),r.getObject(2,UUID.class),r.getLong(3),r.getLong(4),r.getInt(5),r.getTimestamp(6).toInstant(),r.getTimestamp(7).toInstant(),divergente==null?null:divergente.toInstant()));}return new ListaConfirmacoes(java.util.List.copyOf(itens),mais);}}
    }
    public boolean retentarConfirmacao(UUID requisicao,UUID operacao,UUID operador,String motivo)throws SQLException{
        Objects.requireNonNull(requisicao);Objects.requireNonNull(operacao);Objects.requireNonNull(operador);
        if(motivo==null||motivo.isBlank()||motivo.length()>500||motivo.codePoints().anyMatch(Character::isISOControl))throw new IllegalArgumentException("Motivo inválido");
        try(var c=banco.getConnection()){c.setAutoCommit(false);try{
            int inserida;try(var q=c.prepareStatement("INSERT INTO os_retentativas_confirmacao_customer(id,requisicao_id,operador_id,motivo) VALUES (?,?,?,?) ON CONFLICT(id) DO NOTHING")){q.setObject(1,operacao);q.setObject(2,requisicao);q.setObject(3,operador);q.setString(4,motivo);inserida=q.executeUpdate();}
            if(inserida==0){try(var q=c.prepareStatement("SELECT requisicao_id,operador_id,motivo FROM os_retentativas_confirmacao_customer WHERE id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(!r.next()||!requisicao.equals(r.getObject(1,UUID.class))||!operador.equals(r.getObject(2,UUID.class))||!motivo.equals(r.getString(3)))throw new IllegalStateException("Operação conflitante");}}c.commit();return false;}
            try(var q=c.prepareStatement("UPDATE os_confirmacoes_abertura_customer SET divergente_em=NULL,proxima_tentativa_em=clock_timestamp() WHERE requisicao_id=? AND confirmada_em IS NULL AND divergente_em IS NOT NULL")){q.setObject(1,requisicao);if(q.executeUpdate()!=1)throw new IllegalStateException("Confirmação não está divergente");}
            c.commit();return true;
        }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException falha){ex.addSuppressed(falha);}throw ex;}}
    }
    public AuditoriaConfirmacao auditoriaConfirmacao(UUID requisicao,UUID apos)throws SQLException{
        Objects.requireNonNull(requisicao);
        String sql="SELECT id,operador_id,motivo,criada_em FROM os_retentativas_confirmacao_customer WHERE requisicao_id=? AND (?::uuid IS NULL OR id>?::uuid) ORDER BY id LIMIT 101";
        try(var c=banco.getConnection();var q=c.prepareStatement(sql)){q.setObject(1,requisicao);q.setObject(2,apos);q.setObject(3,apos);try(var r=q.executeQuery()){var itens=new java.util.ArrayList<RetentativaConfirmacao>();boolean mais=false;while(r.next()){if(itens.size()==100){mais=true;break;}itens.add(new RetentativaConfirmacao(r.getObject(1,UUID.class),r.getObject(2,UUID.class),r.getString(3),r.getTimestamp(4).toInstant()));}return new AuditoriaConfirmacao(java.util.List.copyOf(itens),mais);}}
    }
    private boolean existeVinculo(String coluna,long id)throws SQLException{
        if(id<=0)throw new IllegalArgumentException("Identificador inválido");
        try(var c=banco.getConnection();var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_ordens WHERE "+coluna+"=?)")){q.setLong(1,id);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}
    }
    /** Consulta apenas dados do OS, com limite de histórico e filtro de titularidade na mesma leitura. */
    public Consulta consultar(UUID osId,Long clienteId,long apos)throws SQLException{
        Objects.requireNonNull(osId);if(clienteId!=null&&clienteId<=0||apos< -1)throw new IllegalArgumentException("Filtro inválido");
        String sql="""
            SELECT o.cliente_id,o.veiculo_id,o.status,h.versao,h.status,h.registrado_em,o.numero,s.orcamento_esperado_id,s.orcamento_esperado_versao,d.criacao,d.finalizacao,a.operador_id,a.operador_login,COALESCE(a.itens_iniciais,'[]'::jsonb)::text
            FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id
            LEFT JOIN os_aberturas a ON a.ordem_id=o.id
            LEFT JOIN LATERAL (SELECT min(registrado_em) FILTER (WHERE versao=0) criacao,
              min(registrado_em) FILTER (WHERE acao='ExecucaoConcluida') finalizacao FROM os_historico WHERE saga_id=s.id) d ON true
            LEFT JOIN LATERAL (SELECT versao,status,registrado_em FROM os_historico
              WHERE saga_id=s.id AND versao>? ORDER BY versao LIMIT 101) h ON true
            WHERE o.id=? AND (?::bigint IS NULL OR o.cliente_id=?::bigint) ORDER BY h.versao
            """;
        try(var c=banco.getConnection();var q=c.prepareStatement(sql)){
            q.setLong(1,apos);q.setObject(2,osId);q.setObject(3,clienteId,java.sql.Types.BIGINT);q.setObject(4,clienteId,java.sql.Types.BIGINT);
            try(var r=q.executeQuery()){
                if(!r.next())return null;
                long cliente=r.getLong(1),veiculo=r.getLong(2);String status=r.getString(3),numero=r.getString(7);Long orcamento=(Long)r.getObject(8);Integer versao=(Integer)r.getObject(9);var criacao=r.getTimestamp(10);var finalizacao=r.getTimestamp(11);UUID operador=r.getObject(12,UUID.class);String atendente=r.getString(13);java.util.List<ItemInicial> itens;
                try{itens=java.util.List.copyOf(java.util.Arrays.asList(new com.fasterxml.jackson.databind.ObjectMapper().readValue(r.getString(14),ItemInicial[].class)));}catch(com.fasterxml.jackson.core.JsonProcessingException|IllegalArgumentException ex){throw new SQLException("Itens iniciais inválidos",ex);}
                var historico=new java.util.ArrayList<Historico>();boolean mais=false;
                do {if(r.getObject(4)!=null){if(historico.size()==100){mais=true;break;}historico.add(new Historico(r.getLong(4),r.getString(5),r.getTimestamp(6).toInstant()));}}while(r.next());
                return new Consulta(osId,cliente,veiculo,status,numero,orcamento,versao,criacao==null?null:criacao.toInstant(),finalizacao==null?null:finalizacao.toInstant(),operador,atendente,itens,java.util.List.copyOf(historico),mais);
            }
        }
    }
    public UUID identificarPorNumero(String numero)throws SQLException{
        if(numero==null||!numero.matches("OS-[0-9]{4}-[0-9]{5,19}"))throw new IllegalArgumentException("Número inválido");
        try(var c=banco.getConnection();var q=c.prepareStatement("SELECT id FROM os_ordens WHERE numero=?")){q.setString(1,numero);try(var r=q.executeQuery()){return r.next()?r.getObject(1,UUID.class):null;}}
    }
    /** Lê itens da abertura e inclusões do OS, sem consultar bancos de outros serviços. */
    public ItensRegistrados consultarItensRegistrados(UUID osId,Long clienteId)throws SQLException{
        Objects.requireNonNull(osId);if(clienteId!=null&&clienteId<=0)throw new IllegalArgumentException("Cliente inválido");
        String sql="""
            WITH autorizada AS (SELECT id FROM os_ordens WHERE id=? AND (?::bigint IS NULL OR cliente_id=?::bigint)), fontes AS (
              SELECT 0 grupo,NULL::timestamptz instante,0::bigint sequencia,a.requisicao_id,a.itens_iniciais itens,a.precos_iniciais precos
              FROM os_aberturas a JOIN autorizada o ON o.id=a.ordem_id
              UNION ALL
              SELECT 1,i.registrado_em,i.ordem_registro,i.requisicao_id,i.itens,i.precos
              FROM os_itens_antes_diagnostico i JOIN autorizada o ON o.id=i.ordem_id
              UNION ALL
              SELECT 1,i.registrado_em,0::bigint,i.requisicao_id,i.itens,i.precos
              FROM os_itens_diagnostico_pendente i JOIN autorizada o ON o.id=i.ordem_id
            )
            SELECT item.valor::text,preco.valor::text FROM fontes f
            CROSS JOIN LATERAL jsonb_array_elements(f.itens) WITH ORDINALITY AS item(valor,posicao)
            LEFT JOIN LATERAL jsonb_array_elements(COALESCE(f.precos,'[]'::jsonb)) WITH ORDINALITY AS preco(valor,posicao) ON preco.posicao=item.posicao
            ORDER BY f.grupo,f.instante,f.sequencia,f.requisicao_id,item.posicao
            """;
        try(var c=banco.getConnection();var q=c.prepareStatement(sql)){
            q.setObject(1,osId);q.setObject(2,clienteId,java.sql.Types.BIGINT);q.setObject(3,clienteId,java.sql.Types.BIGINT);
            try(var r=q.executeQuery()){var itens=new java.util.ArrayList<ItemRegistrado>();var total=java.math.BigDecimal.ZERO.setScale(2);boolean completo=true;var json=new com.fasterxml.jackson.databind.ObjectMapper();
                while(r.next())try{var item=json.readValue(r.getString(1),ItemInicial.class);String texto=r.getString(2);PrecoInicial preco=texto==null?null:json.readValue(texto,PrecoInicial.class);if(preco!=null)validarPrecos(java.util.List.of(item),java.util.List.of(preco));var subtotal=preco==null?null:preco.valorUnitario().multiply(java.math.BigDecimal.valueOf(item.quantidade()));if(subtotal==null)completo=false;else total=total.add(subtotal);itens.add(new ItemRegistrado(item.tipo(),item.referenciaId(),item.quantidade(),preco==null?null:preco.descricao(),preco==null?null:preco.valorUnitario(),subtotal));}
                catch(com.fasterxml.jackson.core.JsonProcessingException|IllegalArgumentException ex){throw new SQLException("Itens registrados inválidos",ex);}
                return new ItensRegistrados(java.util.List.copyOf(itens),completo?total:null);
            }
        }
    }
    public PendenciasVencimento listarOrcamentosVencidos(UUID apos)throws SQLException{
        String sql="SELECT o.id,o.numero,v.orcamento_id,v.orcamento_versao,v.recebido_em FROM os_inbox_orcamento_vencido v JOIN os_sagas s ON s.id=v.saga_id JOIN os_ordens o ON o.id=s.ordem_id WHERE v.resultado='SINALIZADO' AND s.etapa='APROVACAO' AND s.orcamento_esperado_id=v.orcamento_id AND s.orcamento_esperado_versao=v.orcamento_versao AND (?::uuid IS NULL OR o.id>?::uuid) ORDER BY o.id LIMIT 101";
        try(var c=banco.getConnection();var q=c.prepareStatement(sql)){q.setObject(1,apos);q.setObject(2,apos);try(var r=q.executeQuery()){var itens=new java.util.ArrayList<OrcamentoVencido>();boolean mais=false;while(r.next()){if(itens.size()==100){mais=true;break;}itens.add(new OrcamentoVencido(r.getObject(1,UUID.class),r.getString(2),r.getLong(3),r.getInt(4),r.getTimestamp(5).toInstant()));}return new PendenciasVencimento(java.util.List.copyOf(itens),mais);}}
    }
    public ListaVencimentosPendentes listarVencimentosPendentes(UUID apos)throws SQLException{
        String sql="SELECT mensagem_id,geracao_id,conteudo->>'sagaId',conteudo->>'osId',(conteudo->'payload'->>'orcamentoId')::bigint,status,recebido_em FROM os_vencimento_aguardando_geracao WHERE (?::uuid IS NULL OR mensagem_id>?::uuid) ORDER BY mensagem_id LIMIT 101";
        try(var c=banco.getConnection();var q=c.prepareStatement(sql)){q.setObject(1,apos);q.setObject(2,apos);try(var r=q.executeQuery()){var itens=new java.util.ArrayList<VencimentoPendente>();boolean mais=false;while(r.next()){if(itens.size()==100){mais=true;break;}itens.add(new VencimentoPendente(r.getObject(1,UUID.class),r.getObject(2,UUID.class),r.getString(3),r.getString(4),r.getLong(5),r.getString(6),r.getTimestamp(7).toInstant()));}return new ListaVencimentosPendentes(java.util.List.copyOf(itens),mais);}}
    }
    public ResultadoRetentativaVencimento retentarVencimento(UUID mensagem,UUID operador)throws SQLException{
        Objects.requireNonNull(mensagem);Objects.requireNonNull(operador);UUID tentativa=UUID.randomUUID();
        try(var c=banco.getConnection();var q=c.prepareStatement("INSERT INTO os_auditoria_retentativa_vencimento(id,mensagem_id,operador_id) VALUES (?,?,?)")){q.setObject(1,tentativa);q.setObject(2,mensagem);q.setObject(3,operador);q.executeUpdate();}
        ResultadoRetentativaVencimento resultado=processarRetentativaVencimento(mensagem);
        try(var c=banco.getConnection();var q=c.prepareStatement("UPDATE os_auditoria_retentativa_vencimento SET resultado=?,concluida_em=CURRENT_TIMESTAMP WHERE id=? AND resultado='INICIADA'")){q.setString(1,resultado.name());q.setObject(2,tentativa);if(q.executeUpdate()!=1)throw new SQLException("Auditoria da retentativa não encontrada");}
        return resultado;
    }
    public AuditoriaVencimento consultarAuditoriaVencimento(UUID mensagem,UUID apos)throws SQLException{
        Objects.requireNonNull(mensagem);
        try(var c=banco.getConnection();var q=c.prepareStatement("SELECT id,operador_id,iniciada_em,concluida_em,resultado FROM os_auditoria_retentativa_vencimento WHERE mensagem_id=? AND (?::uuid IS NULL OR id>?::uuid) ORDER BY id LIMIT 101")){
            q.setObject(1,mensagem);q.setObject(2,apos);q.setObject(3,apos);
            try(var r=q.executeQuery()){var itens=new java.util.ArrayList<TentativaVencimento>();boolean mais=false;while(r.next()){if(itens.size()==100){mais=true;break;}var concluida=r.getTimestamp(4);itens.add(new TentativaVencimento(r.getObject(1,UUID.class),r.getObject(2,UUID.class),r.getTimestamp(3).toInstant(),concluida==null?null:concluida.toInstant(),r.getString(5)));}return new AuditoriaVencimento(java.util.List.copyOf(itens),mais);}
        }
    }
    private ResultadoRetentativaVencimento processarRetentativaVencimento(UUID mensagem)throws SQLException{
        Objects.requireNonNull(mensagem);var repo=new br.com.dgcar.os.adapter.PostgresSagaRepository(banco);var pendente=repo.obterVencimentoPendente(mensagem);if(pendente==null)return ResultadoRetentativaVencimento.NAO_ENCONTRADO;if("DIVERGENTE".equals(pendente.status()))return ResultadoRetentativaVencimento.DIVERGENTE;
        try{br.com.dgcar.os.adapter.ConsumidorBillingRabbit.processarEvento(pendente.conteudo().getBytes(java.nio.charset.StandardCharsets.UTF_8),new AprovacaoOrcamentoService(repo),repo);}catch(IllegalArgumentException|IllegalStateException ex){repo.divergirVencimentoPendente(mensagem);return ResultadoRetentativaVencimento.DIVERGENTE;}
        var atual=repo.obterVencimentoPendente(mensagem);return atual==null?ResultadoRetentativaVencimento.PROCESSADO:"DIVERGENTE".equals(atual.status())?ResultadoRetentativaVencimento.DIVERGENTE:ResultadoRetentativaVencimento.AGUARDANDO_GERACAO;
    }
    public Lista listar(Long clienteId,String status,UUID apos)throws SQLException{
        return listar(clienteId,status,apos,true);
    }
    public Lista listar(Long clienteId,String status,UUID apos,boolean paginado)throws SQLException{
        if(clienteId!=null&&clienteId<=0)throw new IllegalArgumentException("Cliente inválido");
        if(status!=null)br.com.dgcar.os.domain.OrdemServico.Status.valueOf(status);
        String sql="SELECT id,cliente_id,veiculo_id,status,numero,(SELECT min(h.registrado_em) FROM os_sagas s JOIN os_historico h ON h.saga_id=s.id AND h.versao=0 WHERE s.ordem_id=os_ordens.id) FROM os_ordens WHERE (?::bigint IS NULL OR cliente_id=?::bigint) AND (?::text IS NULL OR status=?::text) AND (?::uuid IS NULL OR id>?::uuid) ORDER BY id"+(paginado?" LIMIT 101":"");
        try(var c=banco.getConnection();var q=c.prepareStatement(sql)){
            q.setObject(1,clienteId,java.sql.Types.BIGINT);q.setObject(2,clienteId,java.sql.Types.BIGINT);q.setString(3,status);q.setString(4,status);q.setObject(5,apos);q.setObject(6,apos);
            try(var r=q.executeQuery()){var itens=new java.util.ArrayList<Resumo>();boolean mais=false;while(r.next()){if(paginado&&itens.size()==100){mais=true;break;}var data=r.getTimestamp(6);itens.add(new Resumo(r.getObject(1,UUID.class),r.getLong(2),r.getLong(3),r.getString(4),r.getString(5),data==null?null:data.toInstant()));}return new Lista(java.util.List.copyOf(itens),mais);}
        }
    }
    /** Fila de trabalho ordenada por prioridade de estado e criação da ordem. */
    public Lista fila(int pagina)throws SQLException{
        return fila(Integer.valueOf(pagina));
    }
    public Lista fila(Integer pagina)throws SQLException{
        if(pagina!=null&&(pagina<0||pagina>10000))throw new IllegalArgumentException("Página inválida");
        String sql="""
            SELECT o.id,o.cliente_id,o.veiculo_id,o.status,o.numero,h.registrado_em FROM os_ordens o
            JOIN os_sagas s ON s.ordem_id=o.id JOIN os_historico h ON h.saga_id=s.id AND h.versao=0
            WHERE o.status IN ('EM_EXECUCAO','AGUARDANDO_APROVACAO','AGUARDANDO_PECAS','EM_DIAGNOSTICO','RECEBIDA')
            ORDER BY CASE o.status WHEN 'EM_EXECUCAO' THEN 1 WHEN 'AGUARDANDO_APROVACAO' THEN 2
              WHEN 'AGUARDANDO_PECAS' THEN 3 WHEN 'EM_DIAGNOSTICO' THEN 4 WHEN 'RECEBIDA' THEN 5 END,
              h.registrado_em,o.id
            """+(pagina==null?"":" LIMIT 101 OFFSET ?");
        try(var c=banco.getConnection();var q=c.prepareStatement(sql)){if(pagina!=null)q.setInt(1,pagina*100);
            try(var r=q.executeQuery()){var itens=new java.util.ArrayList<Resumo>();boolean mais=false;while(r.next()){if(pagina!=null&&itens.size()==100){mais=true;break;}var data=r.getTimestamp(6);itens.add(new Resumo(r.getObject(1,UUID.class),r.getLong(2),r.getLong(3),r.getString(4),r.getString(5),data==null?null:data.toInstant()));}return new Lista(java.util.List.copyOf(itens),mais);}}
    }
    public Medias medias()throws SQLException{
        String sql="""
            WITH tempos AS (
              SELECT o.id,min(h.registrado_em) FILTER (WHERE h.versao=0) criacao,
                min(h.registrado_em) FILTER (WHERE h.acao='ExecucaoConcluida') conclusao,
                min(e.entregue_em) entrega
              FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id JOIN os_historico h ON h.saga_id=s.id
              LEFT JOIN os_entregas e ON e.os_id=o.id
              WHERE o.status='ENTREGUE' GROUP BY o.id
            ) SELECT round(avg(trunc(extract(epoch FROM (conclusao-criacao))/60)))::bigint,
                     round(avg(trunc(extract(epoch FROM (entrega-criacao))/60)))::bigint,
                     count(*),count(conclusao) FILTER (WHERE criacao IS NOT NULL),count(entrega) FILTER (WHERE criacao IS NOT NULL)
              FROM tempos
            """;
        try(var c=banco.getConnection();var q=c.prepareStatement(sql);var r=q.executeQuery()){r.next();return new Medias((Long)r.getObject(1),(Long)r.getObject(2),r.getLong(3),r.getLong(4),r.getLong(5));}
    }
    public Metricas metricas(UUID osId)throws SQLException{
        Objects.requireNonNull(osId);
        String sql="""
            SELECT o.status,min(h.registrado_em) FILTER (WHERE h.versao=0),
              min(h.registrado_em) FILTER (WHERE h.acao='ExecucaoConcluida'),
              min(e.entregue_em),o.numero
            FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id LEFT JOIN os_historico h ON h.saga_id=s.id
            LEFT JOIN os_entregas e ON e.os_id=o.id
            WHERE o.id=? GROUP BY o.id,o.status
            """;
        try(var c=banco.getConnection();var q=c.prepareStatement(sql)){q.setObject(1,osId);try(var r=q.executeQuery()){
            if(!r.next())return null;var criacao=r.getTimestamp(2);var conclusao=r.getTimestamp(3);var entrega=r.getTimestamp(4);
            var c1=criacao==null?null:criacao.toInstant();var c2=conclusao==null?null:conclusao.toInstant();var c3=entrega==null?null:entrega.toInstant();
            return new Metricas(osId,r.getString(5),r.getString(1),c1,c2,c3,c1==null||c2==null?null:Duration.between(c1,c2).toMinutes(),c1==null||c3==null?null:Duration.between(c1,c3).toMinutes());
        }}
    }
    public Resultado abrir(UUID requisicao,long clienteId,long veiculoId,String autorizacao)throws SQLException{return abrir(requisicao,clienteId,veiculoId,autorizacao,null);}
    public Resultado abrir(UUID requisicao,long clienteId,long veiculoId,String autorizacao,UUID operadorId)throws SQLException{return abrir(requisicao,clienteId,veiculoId,autorizacao,operadorId,null);}
    public Resultado abrir(UUID requisicao,long clienteId,long veiculoId,String autorizacao,UUID operadorId,String operadorLogin)throws SQLException{
        return abrir(requisicao,clienteId,veiculoId,autorizacao,operadorId,operadorLogin,java.util.List.of());
    }
    public Resultado abrir(UUID requisicao,long clienteId,long veiculoId,String autorizacao,UUID operadorId,String operadorLogin,java.util.List<ItemInicial> itens)throws SQLException{
        return abrirInterno(requisicao,clienteId,veiculoId,autorizacao,operadorId,operadorLogin,itens,java.util.List.of(),null);
    }
    public Resultado abrirCompleta(UUID requisicao,long clienteId,long veiculoId,String autorizacao,UUID operadorId,String operadorLogin,java.util.List<ItemInicial> itens,java.util.List<PrecoInicial> precos,byte[] digest)throws SQLException{
        validarDigest(digest);return abrirInterno(requisicao,clienteId,veiculoId,autorizacao,operadorId,operadorLogin,itens,precos,digest.clone());
    }
    private Resultado abrirInterno(UUID requisicao,long clienteId,long veiculoId,String autorizacao,UUID operadorId,String operadorLogin,java.util.List<ItemInicial> itens,java.util.List<PrecoInicial> precos,byte[] digest)throws SQLException{
        Objects.requireNonNull(requisicao);
        Objects.requireNonNull(itens);var itensSeguros=java.util.List.copyOf(itens);
        var precosSeguros=java.util.List.copyOf(precos);if(digest!=null)validarPrecos(itensSeguros,precosSeguros);
        final String itensJson,precosJson;try{var json=new com.fasterxml.jackson.databind.ObjectMapper();itensJson=json.writeValueAsString(itensSeguros);precosJson=json.writeValueAsString(precosSeguros);}catch(com.fasterxml.jackson.core.JsonProcessingException ex){throw new IllegalArgumentException("Itens inválidos",ex);}
        if(clienteId<=0||veiculoId<=0)throw new IllegalArgumentException("Cliente e veículo são obrigatórios");
        if(operadorLogin!=null&&(operadorId==null||operadorLogin.isBlank()||operadorLogin.length()>120||operadorLogin.codePoints().anyMatch(Character::isISOControl)))throw new IllegalArgumentException("Operador inválido");
        // Retentativas de uma abertura confirmada preservam o resultado mesmo se o Customer estiver indisponível.
        try(var c=banco.getConnection();var q=c.prepareStatement("SELECT a.cliente_id,a.veiculo_id,a.ordem_id,a.saga_id,o.numero,a.itens_iniciais=CAST(? AS jsonb) FROM os_aberturas a JOIN os_ordens o ON o.id=a.ordem_id WHERE a.requisicao_id=?")){
            verificarChave(c,requisicao,digest);
            q.setString(1,itensJson);q.setObject(2,requisicao);try(var r=q.executeQuery()){if(r.next()){
                if(r.getLong(1)!=clienteId||r.getLong(2)!=veiculoId||!r.getBoolean(6))throw new IllegalStateException("Chave de idempotência já usada com outros dados");
                return new Resultado(r.getObject(3,UUID.class),r.getObject(4,UUID.class),r.getString(5),false);
            }}
        }
        if(!validador.elegivel(clienteId,veiculoId,autorizacao))throw new ClienteInvalido();
        if(reservador!=null&&reservador.reservar(requisicao,clienteId,veiculoId)!=null)throw new IllegalStateException("Reserva já confirmada sem abertura local; necessária reconciliação");
        UUID ordem=UUID.randomUUID(),saga=UUID.randomUUID();
        try(var c=banco.getConnection()){c.setAutoCommit(false);
            try{
                if(travarBarreira(c,requisicao))throw new IllegalStateException("Abertura encerrada para reconciliação");
                verificarChave(c,requisicao,digest);
                if(digest!=null)try(var q=c.prepareStatement("SELECT precos_preparados=CAST(? AS jsonb) FROM os_chaves_abertura_completa WHERE requisicao_id=?")){q.setString(1,precosJson);q.setObject(2,requisicao);try(var r=q.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalStateException("Preços não correspondem à preparação");}}
                try(var q=c.prepareStatement("""
                    INSERT INTO os_aberturas(requisicao_id,cliente_id,veiculo_id,ordem_id,saga_id,operador_id,operador_login,itens_iniciais,precos_iniciais)
                    VALUES (?,?,?,?,?,?,?,CAST(? AS jsonb),CAST(? AS jsonb)) ON CONFLICT(requisicao_id) DO NOTHING
                    """)){
                    q.setObject(1,requisicao);q.setLong(2,clienteId);q.setLong(3,veiculoId);q.setObject(4,ordem);q.setObject(5,saga);q.setObject(6,operadorId);q.setString(7,operadorLogin);q.setString(8,itensJson);q.setString(9,precosJson);
                    if(q.executeUpdate()==0){
                        try(var v=c.prepareStatement("SELECT a.cliente_id,a.veiculo_id,a.ordem_id,a.saga_id,o.numero,a.itens_iniciais=CAST(? AS jsonb) FROM os_aberturas a JOIN os_ordens o ON o.id=a.ordem_id WHERE a.requisicao_id=?")){
                            v.setString(1,itensJson);v.setObject(2,requisicao);
                            try(var r=v.executeQuery()){
                                if(!r.next())throw new SQLException("Abertura idempotente não encontrada");
                                if(r.getLong(1)!=clienteId||r.getLong(2)!=veiculoId||!r.getBoolean(6))throw new IllegalStateException("Chave de idempotência já usada com outros dados");
                                var anterior=new Resultado(r.getObject(3,UUID.class),r.getObject(4,UUID.class),r.getString(5),false);c.commit();return anterior;
                            }
                        }
                    }
                }
                String numero;
                try(var q=c.prepareStatement("INSERT INTO os_ordens(id,status,cliente_id,veiculo_id) VALUES (?,'RECEBIDA',?,?) RETURNING numero")){
                    q.setObject(1,ordem);q.setLong(2,clienteId);q.setLong(3,veiculoId);try(var r=q.executeQuery()){if(!r.next())throw new SQLException("Número da ordem não retornado");numero=r.getString(1);}
                }
                try(var q=c.prepareStatement("INSERT INTO os_sagas(id,ordem_id,etapa,prazo_estoque,complemento,versao) VALUES (?,?,'RECEBIDA',?,false,0)")){
                    q.setObject(1,saga);q.setObject(2,ordem);q.setString(3,prazoEstoque.toString());q.executeUpdate();
                }
                try(var q=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,0,'CRIACAO','RECEBIDA','RECEBIDA')")){
                    q.setObject(1,saga);q.executeUpdate();
                }
                for(String status:new String[]{"RECEBIDA"}){
                    try(var q=c.prepareStatement("""
                        INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao,criado_em)
                        VALUES (?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',?::bigint,'tipo','STATUS_OS','assunto',?::text,'corpo',?::text),'dgcar.comandos.v1','notification.enviar.v1',?,?,2,clock_timestamp())
                        """)){
                        q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,UUID.randomUUID().toString());q.setLong(4,clienteId);
                        q.setString(5,"Atualização da OS: " + status);q.setString(6,"A ordem de serviço " + numero + " está com status " + status + ".");q.setString(7,requisicao.toString());q.setObject(8,requisicao);q.executeUpdate();
                    }
                }
                if(reservador!=null){
                    try(var q=c.prepareStatement("INSERT INTO os_confirmacoes_abertura_customer(requisicao_id) VALUES (?)")){q.setObject(1,requisicao);q.executeUpdate();}
                }
                c.commit();return new Resultado(ordem,saga,numero,true);
            }catch(SQLException|RuntimeException e){try{c.rollback();}catch(SQLException x){e.addSuppressed(x);}throw e;}
        }
    }
}
