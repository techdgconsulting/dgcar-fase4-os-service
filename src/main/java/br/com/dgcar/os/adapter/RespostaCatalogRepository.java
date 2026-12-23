package br.com.dgcar.os.adapter;

import br.com.dgcar.os.domain.OrdemServico;
import br.com.dgcar.os.domain.SagaOrdemServico;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import javax.sql.DataSource;

/** Inbox, transição e outbox são confirmados como uma única transação local. */
public final class RespostaCatalogRepository {
    public record Resposta(UUID mensagem, UUID saga, UUID os, String tipo, UUID operacao,
                           UUID reserva, long orcamento, int versaoOrcamento,
                           String correlacao, Instant recebidaEm, String json) { }
    private final DataSource ds;
    private static final ObjectMapper JSON = new ObjectMapper();
    public RespostaCatalogRepository(DataSource ds) { this.ds = java.util.Objects.requireNonNull(ds); }

    public void processar(Resposta e) throws SQLException {
        try (Connection c = ds.getConnection()) {
            c.setAutoCommit(false);
            try {
                try (var s = c.prepareStatement("INSERT INTO os_inbox_catalog(mensagem_id,saga_id,os_id,tipo,conteudo,resultado) VALUES (?,?,?,?,CAST(? AS jsonb),'RECEBIDA') ON CONFLICT DO NOTHING")) {
                    s.setObject(1,e.mensagem()); s.setObject(2,e.saga()); s.setObject(3,e.os()); s.setString(4,e.tipo()); s.setString(5,e.json());
                    if (s.executeUpdate() == 0) {
                        try (var q = c.prepareStatement("SELECT conteudo = CAST(? AS jsonb) FROM os_inbox_catalog WHERE mensagem_id=?")) {
                            q.setString(1,e.json()); q.setObject(2,e.mensagem());
                            try (var r=q.executeQuery()) { if (!r.next() || !r.getBoolean(1)) throw new IllegalArgumentException("Identificador de mensagem reutilizado com outro conteúdo"); }
                        }
                        c.commit(); return;
                    }
                }
                SagaOrdemServico saga; long versao;
                try (var q = c.prepareStatement("SELECT s.*,o.status FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=? AND o.id=? FOR UPDATE OF s,o")) {
                    q.setObject(1,e.saga()); q.setObject(2,e.os());
                    try (var r=q.executeQuery()) {
                        if (!r.next()) { resultado(c,e.mensagem(),"RECONCILIAR"); c.commit(); return; }
                        versao=r.getLong("versao"); var vencimento=r.getTimestamp("vencimento_estoque");
                        saga=SagaOrdemServico.restaurar(new SagaOrdemServico.Estado(OrdemServico.Status.valueOf(r.getString("status")),
                            SagaOrdemServico.Etapa.valueOf(r.getString("etapa")),Duration.parse(r.getString("prazo_estoque")),
                            r.getObject("tentativa_reserva",UUID.class),r.getObject("solicitacao_execucao",UUID.class),
                            vencimento==null?null:vencimento.toInstant(),r.getBoolean("complemento")));
                    }
                }
                try (var q=c.prepareStatement("SELECT EXISTS (SELECT 1 FROM os_outbox WHERE saga_id=? AND tipo='SolicitarReservaPecas' AND payload->>'operationId'=? AND payload->>'orcamentoId'=? AND payload->>'orcamentoVersao'=?)")) {
                    q.setObject(1,e.saga()); q.setString(2,e.operacao().toString()); q.setString(3,Long.toString(e.orcamento())); q.setString(4,Integer.toString(e.versaoOrcamento()));
                    try (var r=q.executeQuery()) { r.next(); if (!r.getBoolean(1)) { resultado(c,e.mensagem(),"RECONCILIAR"); c.commit(); return; } }
                }
                UUID solicitacao=UUID.randomUUID();
                boolean alterou = "PecasReservadas".equals(e.tipo()) ? saga.reservaConfirmada(e.operacao(),solicitacao)
                    : saga.estoqueInsuficiente(e.operacao(),e.recebidaEm());
                if (!alterou) { resultado(c,e.mensagem(),"RECONCILIAR"); c.commit(); return; }
                var estado=saga.estado();
                try (var q=c.prepareStatement("UPDATE os_ordens SET status=? WHERE id=?")) { q.setString(1,estado.status().name()); q.setObject(2,e.os()); q.executeUpdate(); }
                try (var q=c.prepareStatement("UPDATE os_sagas SET etapa=?,solicitacao_execucao=?,vencimento_estoque=?,versao=versao+1 WHERE id=?")) {
                    q.setString(1,estado.etapa().name()); q.setObject(2,estado.solicitacaoExecucao());
                    q.setTimestamp(3,estado.vencimentoEstoque()==null?null:Timestamp.from(estado.vencimentoEstoque())); q.setObject(4,e.saga()); q.executeUpdate();
                }
                try (var q=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,?,?,?,?)")) {
                    q.setObject(1,e.saga()); q.setLong(2,versao+1); q.setString(3,e.tipo()); q.setString(4,estado.status().name()); q.setString(5,estado.etapa().name()); q.executeUpdate();
                }
                if ("PecasReservadas".equals(e.tipo())) {
                    try (var q=c.prepareStatement("INSERT INTO os_reservas_confirmadas(saga_id,os_id,orcamento_id,orcamento_versao,reserva_id,operacao_id,mensagem_id) VALUES (?,?,?,?,?,?,?)")) {
                        q.setObject(1,e.saga());q.setObject(2,e.os());q.setLong(3,e.orcamento());q.setInt(4,e.versaoOrcamento());q.setObject(5,e.reserva());q.setObject(6,e.operacao());q.setObject(7,e.mensagem());q.executeUpdate();
                    }
                    JsonNode payload=JSON.createObjectNode().put("operationId",solicitacao.toString()).put("orcamentoId",e.orcamento())
                        .put("orcamentoVersao",e.versaoOrcamento()).put("reservaId",e.reserva().toString());
                    try (var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,'SolicitarExecucao',CAST(? AS jsonb),'dgcar.comandos.v1','execution.execucao.solicitar.v2',?,?,2)")) {
                        q.setObject(1,UUID.randomUUID()); q.setObject(2,e.saga()); q.setString(3,payload.toString()); q.setString(4,e.correlacao()); q.setObject(5,e.mensagem()); q.executeUpdate();
                    }
                }
                resultado(c,e.mensagem(),"APLICADA"); c.commit();
            } catch (SQLException | RuntimeException ex) { try { c.rollback(); } catch (SQLException rollback) { ex.addSuppressed(rollback); } throw ex; }
        }
    }
    private static void resultado(Connection c, UUID id, String resultado) throws SQLException {
        try (var q=c.prepareStatement("UPDATE os_inbox_catalog SET resultado=? WHERE mensagem_id=?")) { q.setString(1,resultado); q.setObject(2,id); q.executeUpdate(); }
    }
}
