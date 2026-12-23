package br.com.dgcar.os.adapter;

import br.com.dgcar.os.domain.OrdemServico;
import br.com.dgcar.os.domain.SagaOrdemServico;
import br.com.dgcar.os.application.AprovacaoOrcamentoService;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;
import javax.sql.DataSource;

/** Persiste cada transição, seu histórico e uma eventual mensagem na mesma transação. */
public final class PostgresSagaRepository {
    public static final class AguardandoGeracao extends java.sql.SQLTransientException { public AguardandoGeracao(String mensagem){super(mensagem);} }
    public record Mensagem(UUID id, String tipo, int versao, String exchange, String routingKey, String correlationId, UUID causationId, String payloadJson) {
        public Mensagem {
            Objects.requireNonNull(id);
            if (versao <= 0 || tipo == null || tipo.isBlank() || exchange == null || exchange.isBlank() || routingKey == null || routingKey.isBlank() || correlationId == null || correlationId.isBlank()) throw new IllegalArgumentException("Metadados da mensagem são obrigatórios");
            Objects.requireNonNull(payloadJson);
        }
    }
    public record Resultado(boolean alterado, Mensagem mensagem) {
        public Resultado { if (!alterado && mensagem != null) throw new IllegalArgumentException("Mensagem exige transição"); }
    }
    private final DataSource dataSource;
    public PostgresSagaRepository(DataSource dataSource) { this.dataSource = Objects.requireNonNull(dataSource); }

    public void guardarVencimentoPendente(UUID mensagem,UUID geracao,String conteudo)throws SQLException{
        Objects.requireNonNull(mensagem);Objects.requireNonNull(geracao);Objects.requireNonNull(conteudo);
        try(var c=dataSource.getConnection()){c.setAutoCommit(false);try{
            try(var q=c.prepareStatement("INSERT INTO os_vencimento_aguardando_geracao(mensagem_id,geracao_id,conteudo) VALUES (?,?,CAST(? AS jsonb)) ON CONFLICT DO NOTHING")){q.setObject(1,mensagem);q.setObject(2,geracao);q.setString(3,conteudo);if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT geracao_id=? AND conteudo=CAST(? AS jsonb) FROM os_vencimento_aguardando_geracao WHERE mensagem_id=?")){v.setObject(1,geracao);v.setString(2,conteudo);v.setObject(3,mensagem);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Vencimento pendente conflitante");}}}}
            c.commit();
        }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
    }
    public java.util.List<String> vencimentosPendentes(UUID geracao)throws SQLException{
        Objects.requireNonNull(geracao);try(var c=dataSource.getConnection();var q=c.prepareStatement("SELECT conteudo::text FROM os_vencimento_aguardando_geracao WHERE geracao_id=? AND status='PENDENTE' ORDER BY recebido_em,mensagem_id")){q.setObject(1,geracao);try(var r=q.executeQuery()){var itens=new java.util.ArrayList<String>();while(r.next())itens.add(r.getString(1));return java.util.List.copyOf(itens);}}
    }
    public record VencimentoPendente(String conteudo,String status){}
    public VencimentoPendente obterVencimentoPendente(UUID mensagem)throws SQLException{
        Objects.requireNonNull(mensagem);try(var c=dataSource.getConnection();var q=c.prepareStatement("SELECT conteudo::text,status FROM os_vencimento_aguardando_geracao WHERE mensagem_id=?")){q.setObject(1,mensagem);try(var r=q.executeQuery()){return r.next()?new VencimentoPendente(r.getString(1),r.getString(2)):null;}}
    }
    public void removerVencimentoPendente(UUID mensagem)throws SQLException{try(var c=dataSource.getConnection();var q=c.prepareStatement("DELETE FROM os_vencimento_aguardando_geracao WHERE mensagem_id=? AND status='PENDENTE'")){q.setObject(1,mensagem);q.executeUpdate();}}
    public void divergirVencimentoPendente(UUID mensagem)throws SQLException{try(var c=dataSource.getConnection();var q=c.prepareStatement("UPDATE os_vencimento_aguardando_geracao SET status='DIVERGENTE' WHERE mensagem_id=? AND status='PENDENTE'")){q.setObject(1,mensagem);q.executeUpdate();}}

    public boolean registrarVencimento(AprovacaoOrcamentoService.Aprovacao evento,UUID geracao,String conteudo)throws SQLException{
        Objects.requireNonNull(evento);Objects.requireNonNull(geracao);Objects.requireNonNull(conteudo);
        try(var c=dataSource.getConnection()){c.setAutoCommit(false);try{
            try(var q=c.prepareStatement("SELECT saga_id=? AND os_id=? AND geracao_id=? AND conteudo=CAST(? AS jsonb) FROM os_inbox_orcamento_vencido WHERE mensagem_id=?")){q.setObject(1,evento.sagaId());q.setObject(2,evento.osId());q.setObject(3,geracao);q.setString(4,conteudo);q.setObject(5,evento.mensagemId());try(var r=q.executeQuery()){if(r.next()){if(!r.getBoolean(1))throw new IllegalArgumentException("Vencimento conflitante");c.commit();return false;}}}
            String etapa,status;long versao;Long esperado;int versaoEsperada;
            try(var q=c.prepareStatement("SELECT s.etapa,o.status,s.versao,s.orcamento_esperado_id,s.orcamento_esperado_versao FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=? AND o.id=? FOR UPDATE OF s,o")){q.setObject(1,evento.sagaId());q.setObject(2,evento.osId());try(var r=q.executeQuery()){if(!r.next())throw new IllegalArgumentException("Saga ou OS inexistente");etapa=r.getString(1);status=r.getString(2);versao=r.getLong(3);esperado=(Long)r.getObject(4);versaoEsperada=r.getInt(5);}}
            try(var q=c.prepareStatement("SELECT saga_id=? AND os_id=? AND orcamento_id=? AND orcamento_versao=? FROM os_inbox_orcamento_gerado WHERE mensagem_id=?")){q.setObject(1,evento.sagaId());q.setObject(2,evento.osId());q.setLong(3,evento.orcamentoId());q.setInt(4,evento.versao());q.setObject(5,geracao);try(var r=q.executeQuery()){if(!r.next())throw new AguardandoGeracao("Aguardando evento de geração do orçamento");if(!r.getBoolean(1))throw new IllegalArgumentException("Geração de orçamento divergente");}}
            boolean sinalizado="APROVACAO".equals(etapa)&&esperado!=null&&esperado==evento.orcamentoId()&&versaoEsperada==evento.versao();
            if("APROVACAO".equals(etapa)&&esperado==null)throw new AguardandoGeracao("Aguardando vínculo do orçamento");
            if("APROVACAO".equals(etapa)&&!sinalizado)throw new IllegalArgumentException("Orçamento diferente do esperado");
            try(var q=c.prepareStatement("INSERT INTO os_inbox_orcamento_vencido(mensagem_id,saga_id,os_id,orcamento_id,orcamento_versao,geracao_id,conteudo,resultado) VALUES (?,?,?,?,?,?,CAST(? AS jsonb),?) ON CONFLICT DO NOTHING")){q.setObject(1,evento.mensagemId());q.setObject(2,evento.sagaId());q.setObject(3,evento.osId());q.setLong(4,evento.orcamentoId());q.setInt(5,evento.versao());q.setObject(6,geracao);q.setString(7,conteudo);q.setString(8,sinalizado?"SINALIZADO":"OBSOLETO");if(q.executeUpdate()!=1){try(var v=c.prepareStatement("SELECT saga_id=? AND os_id=? AND geracao_id=? AND conteudo=CAST(? AS jsonb) FROM os_inbox_orcamento_vencido WHERE mensagem_id=?")){v.setObject(1,evento.sagaId());v.setObject(2,evento.osId());v.setObject(3,geracao);v.setString(4,conteudo);v.setObject(5,evento.mensagemId());try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Vencimento duplicado ou conflitante");}}c.commit();return false;}}
            if(sinalizado){try(var q=c.prepareStatement("UPDATE os_sagas SET versao=versao+1 WHERE id=?")){q.setObject(1,evento.sagaId());q.executeUpdate();}try(var q=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,?,'ORCAMENTO_VENCIDO',?,?)")){q.setObject(1,evento.sagaId());q.setLong(2,versao+1);q.setString(3,status);q.setString(4,etapa);q.executeUpdate();}}
            c.commit();return sinalizado;
        }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
    }

    public void criar(UUID ordemId, UUID sagaId, Duration prazo, long clienteId) throws SQLException {
        if(clienteId<=0)throw new IllegalArgumentException("Cliente obrigatório");
        var estado = new SagaOrdemServico(new OrdemServico(), prazo).estado();
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                try (var s = c.prepareStatement("INSERT INTO os_ordens(id,status,cliente_id) VALUES (?,?,?)")) {
                    s.setObject(1, ordemId); s.setString(2, estado.status().name()); s.setLong(3,clienteId); s.executeUpdate();
                }
                try (var s = c.prepareStatement("INSERT INTO os_sagas(id,ordem_id,etapa,prazo_estoque,complemento) VALUES (?,?,?,?,false)")) {
                    s.setObject(1, sagaId); s.setObject(2, ordemId); s.setString(3, estado.etapa().name()); s.setString(4, prazo.toString()); s.executeUpdate();
                }
                historico(c, sagaId, 0, "CRIACAO", estado);
                c.commit();
            } catch (SQLException | RuntimeException e) { c.rollback(); throw e; }
        }
    }

    public boolean executar(UUID sagaId, String acao, Function<SagaOrdemServico, Resultado> transicao) throws SQLException {
        return executarInterno(sagaId, acao, transicao, null, null, null);
    }

    /** Associa o orçamento comunicado pelo Billing antes de aceitar a decisão. */
    public void registrarOrcamentoEsperado(UUID sagaId, UUID ordemId, long orcamento, int versao) throws SQLException {
        registrarOrcamentoEsperado(sagaId,ordemId,orcamento,versao,null);
    }
    public void registrarOrcamentoEsperado(UUID sagaId, UUID ordemId, long orcamento, int versao, UUID causa) throws SQLException {
        Objects.requireNonNull(sagaId); Objects.requireNonNull(ordemId);
        if(orcamento<=0 || versao<=0)throw new IllegalArgumentException("Orçamento inválido");
        try(var c=dataSource.getConnection()) {c.setAutoCommit(false);
            try {
                if(causa!=null)try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_outbox b JOIN os_sagas s ON s.id=b.saga_id WHERE b.id=? AND b.saga_id=? AND s.solicitacao_orcamento_id=b.id AND b.tipo='SolicitarOrcamento' AND b.payload->>'orcamentoVersao'=?)")){
                    q.setObject(1,causa);q.setObject(2,sagaId);q.setString(3,Integer.toString(versao));try(var r=q.executeQuery()){r.next();if(!r.getBoolean(1))throw new IllegalStateException("Orçamento sem solicitação correspondente");}
                }
                try(var q=c.prepareStatement("SELECT etapa,orcamento_esperado_id,orcamento_esperado_versao FROM os_sagas WHERE id=? AND ordem_id=? FOR UPDATE")) {
                    q.setObject(1,sagaId);q.setObject(2,ordemId);
                    try(var r=q.executeQuery()) {
                        if(!r.next() || !"APROVACAO".equals(r.getString(1)))throw new IllegalStateException("Saga não aguarda orçamento desta OS");
                        Long existente=(Long)r.getObject(2);Integer existenteVersao=(Integer)r.getObject(3);
                        if(existente!=null && (existente!=orcamento || existenteVersao!=versao))throw new IllegalStateException("Saga já vinculada a outro orçamento");
                    }
                }
                try(var q=c.prepareStatement("UPDATE os_sagas SET orcamento_esperado_id=?,orcamento_esperado_versao=? WHERE id=?")){q.setLong(1,orcamento);q.setInt(2,versao);q.setObject(3,sagaId);q.executeUpdate();}
                c.commit();
            }catch(SQLException|RuntimeException e){try{c.rollback();}catch(SQLException x){e.addSuppressed(x);}throw e;}
        }
    }

    /** Persiste o evento e a notificação de orçamento na mesma transação da associação à Saga. */
    public boolean registrarOrcamentoGerado(AprovacaoOrcamentoService.Aprovacao evento, UUID causa, String conteudo) throws SQLException {
        Objects.requireNonNull(evento);Objects.requireNonNull(causa);Objects.requireNonNull(conteudo);
        try(var c=dataSource.getConnection()){c.setAutoCommit(false);
            try{
                try(var p=c.prepareStatement("INSERT INTO os_inbox_orcamento_gerado(mensagem_id,saga_id,os_id,orcamento_id,orcamento_versao,conteudo,resultado) VALUES (?,?,?,?,?,CAST(? AS jsonb),'SEM_CLIENTE') ON CONFLICT DO NOTHING")){
                    p.setObject(1,evento.mensagemId());p.setObject(2,evento.sagaId());p.setObject(3,evento.osId());p.setLong(4,evento.orcamentoId());p.setInt(5,evento.versao());p.setString(6,conteudo);
                    if(p.executeUpdate()==0){
                        try(var q=c.prepareStatement("SELECT saga_id=? AND os_id=? AND orcamento_id=? AND orcamento_versao=? AND conteudo=CAST(? AS jsonb) FROM os_inbox_orcamento_gerado WHERE mensagem_id=?")){
                            q.setObject(1,evento.sagaId());q.setObject(2,evento.osId());q.setLong(3,evento.orcamentoId());q.setInt(4,evento.versao());q.setString(5,conteudo);q.setObject(6,evento.mensagemId());try(var r=q.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Evento de orçamento conflitante");}
                        }
                        c.commit();return false;
                    }
                }
                try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_outbox b JOIN os_sagas s ON s.id=b.saga_id WHERE b.id=? AND b.saga_id=? AND s.ordem_id=? AND s.solicitacao_orcamento_id=b.id AND b.tipo='SolicitarOrcamento' AND b.payload->>'orcamentoVersao'=? AND b.correlation_id=?)")){
                    q.setObject(1,causa);q.setObject(2,evento.sagaId());q.setObject(3,evento.osId());q.setString(4,Integer.toString(evento.versao()));q.setString(5,evento.correlationId());try(var r=q.executeQuery()){r.next();if(!r.getBoolean(1))throw new IllegalStateException("Orçamento sem solicitação correspondente");}
                }
                Long cliente;String numero;
                try(var q=c.prepareStatement("SELECT s.etapa,s.orcamento_esperado_id,s.orcamento_esperado_versao,o.cliente_id,o.numero FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=? AND o.id=? FOR UPDATE OF s")){
                    q.setObject(1,evento.sagaId());q.setObject(2,evento.osId());try(var r=q.executeQuery()){
                        if(!r.next()||!"APROVACAO".equals(r.getString(1)))throw new IllegalStateException("Saga não aguarda orçamento desta OS");
                        Long existente=(Long)r.getObject(2);Integer versao=(Integer)r.getObject(3);
                        if(existente!=null&&(existente.longValue()!=evento.orcamentoId()||versao.intValue()!=evento.versao()))throw new IllegalStateException("Saga já vinculada a outro orçamento");
                        cliente=(Long)r.getObject(4);numero=r.getString(5);
                    }
                }
                if(cliente==null)throw new SQLException("OS sem cliente obrigatório; correção dos dados necessária");
                try(var q=c.prepareStatement("UPDATE os_sagas SET orcamento_esperado_id=?,orcamento_esperado_versao=? WHERE id=?")){q.setLong(1,evento.orcamentoId());q.setInt(2,evento.versao());q.setObject(3,evento.sagaId());q.executeUpdate();}
                if(cliente!=null){
                    UUID mensagem=UUID.randomUUID(),notificacao=UUID.randomUUID();
                    try(var q=c.prepareStatement("""
                        INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
                        VALUES (?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',?::bigint,'tipo','ORCAMENTO','assunto','Orçamento disponível para aprovação','corpo',?::text),'dgcar.comandos.v1','notification.enviar.v1',?,?,2)
                        """)){
                        q.setObject(1,mensagem);q.setObject(2,evento.sagaId());q.setString(3,notificacao.toString());q.setLong(4,cliente);
                        q.setString(5,"O orçamento " + evento.orcamentoId() + " da ordem de serviço " + numero + " está disponível para aprovação.");q.setString(6,evento.correlationId().length()<=128?evento.correlationId():evento.mensagemId().toString());q.setObject(7,evento.mensagemId());q.executeUpdate();
                    }
                    try(var q=c.prepareStatement("""
                        INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
                        VALUES (?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',?::bigint,'tipo','STATUS_OS','assunto','Atualização da OS: AGUARDANDO_APROVACAO','corpo',?::text),'dgcar.comandos.v1','notification.enviar.v1',?,?,2)
                        """)){
                        q.setObject(1,UUID.randomUUID());q.setObject(2,evento.sagaId());q.setString(3,UUID.randomUUID().toString());q.setLong(4,cliente);
                        q.setString(5,"A ordem de serviço " + numero + " está com status AGUARDANDO_APROVACAO.");q.setString(6,evento.correlationId().length()<=128?evento.correlationId():evento.mensagemId().toString());q.setObject(7,evento.mensagemId());q.executeUpdate();
                    }
                    try(var q=c.prepareStatement("UPDATE os_inbox_orcamento_gerado SET resultado='ENFILEIRADA',notificacao_outbox_id=? WHERE mensagem_id=?")){q.setObject(1,mensagem);q.setObject(2,evento.mensagemId());q.executeUpdate();}
                }
                c.commit();return true;
            }catch(SQLException|RuntimeException e){try{c.rollback();}catch(SQLException x){e.addSuppressed(x);}throw e;}
        }
    }

    public boolean executarAprovacao(UUID sagaId, UUID ordemId, UUID mensagemId, long orcamento, int versaoOrcamento, String conteudo, Function<SagaOrdemServico, Resultado> transicao) throws SQLException {
        Objects.requireNonNull(ordemId); Objects.requireNonNull(mensagemId); Objects.requireNonNull(conteudo);
        return executarInterno(sagaId, "ORCAMENTO_APROVADO", transicao, ordemId, mensagemId, conteudo, orcamento, versaoOrcamento);
    }
    public boolean executarRecusa(UUID sagaId, UUID ordemId, UUID mensagemId, long orcamento, int versaoOrcamento, String conteudo, Function<SagaOrdemServico, Resultado> transicao) throws SQLException {
        Objects.requireNonNull(ordemId);Objects.requireNonNull(mensagemId);Objects.requireNonNull(conteudo);
        return executarInterno(sagaId,"ORCAMENTO_RECUSADO",transicao,ordemId,mensagemId,conteudo,orcamento,versaoOrcamento);
    }
    public boolean executarDiagnostico(UUID sagaId, UUID ordemId, UUID mensagemId, String conteudo, Function<SagaOrdemServico, Resultado> transicao) throws SQLException {
        Objects.requireNonNull(ordemId);Objects.requireNonNull(mensagemId);Objects.requireNonNull(conteudo);
        return executarInterno(sagaId,"DIAGNOSTICO_REGISTRADO",transicao,ordemId,mensagemId,conteudo,-1,0);
    }
    public boolean executarInicioDiagnostico(UUID sagaId, UUID ordemId, UUID mensagemId, String conteudo, Function<SagaOrdemServico, Resultado> transicao) throws SQLException {
        Objects.requireNonNull(ordemId);Objects.requireNonNull(mensagemId);Objects.requireNonNull(conteudo);
        return executarInterno(sagaId,"SOLICITAR_DIAGNOSTICO",transicao,ordemId,mensagemId,conteudo,-2,0);
    }

    private boolean executarInterno(UUID sagaId, String acao, Function<SagaOrdemServico, Resultado> transicao, UUID ordemEsperada, UUID mensagemId, String conteudo) throws SQLException {
        return executarInterno(sagaId,acao,transicao,ordemEsperada,mensagemId,conteudo,0,0);
    }
    private boolean executarInterno(UUID sagaId, String acao, Function<SagaOrdemServico, Resultado> transicao, UUID ordemEsperada, UUID mensagemId, String conteudo, long orcamentoEsperado, int versaoEsperada) throws SQLException {
        Objects.requireNonNull(sagaId); Objects.requireNonNull(acao); Objects.requireNonNull(transicao);
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                if (mensagemId != null) {
                    String inbox=orcamentoEsperado==-2?"os_inbox_solicitacao_diagnostico":orcamentoEsperado==-1?"os_inbox_diagnosticos":"os_inbox_aprovacoes";
                    try (var s = c.prepareStatement("INSERT INTO "+inbox+"(mensagem_id,saga_id,os_id,conteudo) VALUES (?,?,?,CAST(? AS jsonb)) ON CONFLICT DO NOTHING")) {
                        s.setObject(1,mensagemId); s.setObject(2,sagaId); s.setObject(3,ordemEsperada); s.setString(4,conteudo);
                        if (s.executeUpdate() == 0) {
                            try (var q = c.prepareStatement("SELECT saga_id=? AND os_id=? AND conteudo=CAST(? AS jsonb) FROM "+inbox+" WHERE mensagem_id=?")) {
                                q.setObject(1,sagaId); q.setObject(2,ordemEsperada); q.setString(3,conteudo); q.setObject(4,mensagemId);
                                try (var r=q.executeQuery()) { if (!r.next() || !r.getBoolean(1)) throw new IllegalArgumentException("Mensagem de aprovação conflitante"); }
                            }
                            c.commit(); return false;
                        }
                    }
                }
                UUID ordemId; long versao; SagaOrdemServico saga;
                String sql = "SELECT s.*, o.status FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=? FOR UPDATE OF s, o";
                try (var s = c.prepareStatement(sql)) {
                    s.setObject(1, sagaId);
                    try (var r = s.executeQuery()) {
                        if (!r.next()) throw new IllegalArgumentException("Saga não encontrada");
                        ordemId = r.getObject("ordem_id", UUID.class); versao = r.getLong("versao");
                        if (ordemEsperada != null && !ordemEsperada.equals(ordemId)) throw new IllegalArgumentException("Saga pertence a outra OS");
                        if (mensagemId != null && orcamentoEsperado>=0 && (r.getObject("orcamento_esperado_id") == null || r.getLong("orcamento_esperado_id") != orcamentoEsperado || r.getInt("orcamento_esperado_versao") != versaoEsperada)) throw new IllegalStateException("Aprovação não corresponde ao orçamento esperado");
                        Timestamp vencimento = r.getTimestamp("vencimento_estoque");
                        saga = SagaOrdemServico.restaurar(new SagaOrdemServico.Estado(
                            OrdemServico.Status.valueOf(r.getString("status")), SagaOrdemServico.Etapa.valueOf(r.getString("etapa")),
                            Duration.parse(r.getString("prazo_estoque")), r.getObject("tentativa_reserva", UUID.class),
                            r.getObject("solicitacao_execucao", UUID.class), vencimento == null ? null : vencimento.toInstant(), r.getBoolean("complemento")));
                    }
                }
                Resultado resultado = Objects.requireNonNull(transicao.apply(saga));
                if (!resultado.alterado()) { c.rollback(); return false; }
                if ("ORCAMENTO_APROVADO".equals(acao)) {
                    try (var q=c.prepareStatement("INSERT INTO os_orcamentos_aprovados(saga_id,os_id,orcamento_id,orcamento_versao,mensagem_id,itens) VALUES (?,?,?,?,?,CAST(? AS jsonb)->'itens')")) {
                        q.setObject(1,sagaId);q.setObject(2,ordemId);q.setLong(3,orcamentoEsperado);q.setInt(4,versaoEsperada);q.setObject(5,mensagemId);q.setString(6,conteudo);q.executeUpdate();
                    }
                }
                var estado = saga.estado();
                try (var s = c.prepareStatement("UPDATE os_ordens SET status=? WHERE id=?")) {
                    s.setString(1, estado.status().name()); s.setObject(2, ordemId); s.executeUpdate();
                }
                try (var s = c.prepareStatement("UPDATE os_sagas SET etapa=?, tentativa_reserva=?, solicitacao_execucao=?, vencimento_estoque=?, complemento=?, versao=versao+1, orcamento_esperado_id=CASE WHEN etapa <> 'APROVACAO' AND ? = 'APROVACAO' THEN NULL ELSE orcamento_esperado_id END, orcamento_esperado_versao=CASE WHEN etapa <> 'APROVACAO' AND ? = 'APROVACAO' THEN NULL ELSE orcamento_esperado_versao END WHERE id=?")) {
                    s.setString(1, estado.etapa().name()); s.setObject(2, estado.tentativaReserva()); s.setObject(3, estado.solicitacaoExecucao());
                    s.setTimestamp(4, estado.vencimentoEstoque() == null ? null : Timestamp.from(estado.vencimentoEstoque()));
                    s.setBoolean(5, estado.complemento()); s.setString(6,estado.etapa().name());s.setString(7,estado.etapa().name());s.setObject(8, sagaId); s.executeUpdate();
                }
                historico(c, sagaId, versao + 1, acao, estado);
                if (resultado.mensagem() != null) {
                    var m = resultado.mensagem();
                    try (var s = c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,?,CAST(? AS jsonb),?,?,?,?,?)")) {
                        s.setObject(1, m.id()); s.setObject(2, sagaId); s.setString(3, m.tipo()); s.setString(4, m.payloadJson());
                        s.setString(5, m.exchange()); s.setString(6, m.routingKey()); s.setString(7, m.correlationId()); s.setObject(8, m.causationId()); s.setInt(9, m.versao()); s.executeUpdate();
                    }
                    if ("SolicitarOrcamento".equals(m.tipo())) try(var s=c.prepareStatement("UPDATE os_sagas SET solicitacao_orcamento_id=? WHERE id=?")){s.setObject(1,m.id());s.setObject(2,sagaId);s.executeUpdate();}
                    if ("SolicitarDiagnostico".equals(m.tipo())) try(var s=c.prepareStatement("UPDATE os_sagas SET solicitacao_diagnostico_id=? WHERE id=?")){s.setObject(1,m.id());s.setObject(2,sagaId);s.executeUpdate();}
                }
                c.commit(); return true;
            } catch (SQLException | RuntimeException e) { c.rollback(); throw e; }
        }
    }
    private static void historico(Connection c, UUID sagaId, long versao, String acao, SagaOrdemServico.Estado estado) throws SQLException {
        try (var s = c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,?,?,?,?)")) {
            s.setObject(1, sagaId); s.setLong(2, versao); s.setString(3, acao);
            s.setString(4, estado.status().name()); s.setString(5, estado.etapa().name()); s.executeUpdate();
        }
    }
}
