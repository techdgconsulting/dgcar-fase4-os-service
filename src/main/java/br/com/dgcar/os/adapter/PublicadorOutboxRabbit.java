package br.com.dgcar.os.adapter;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;

/** Publica um comando pendente e somente o marca após confirmação e roteamento. */
public final class PublicadorOutboxRabbit {
    private final DataSource dataSource;
    private final ConnectionFactory rabbit;
    private final long timeoutMs;
    private final boolean notificacoes;
    public PublicadorOutboxRabbit(DataSource dataSource, ConnectionFactory rabbit, long timeoutMs) {
        this(dataSource,rabbit,timeoutMs,false);
    }
    public PublicadorOutboxRabbit(DataSource dataSource, ConnectionFactory rabbit, long timeoutMs, boolean notificacoes) {
        this.dataSource = Objects.requireNonNull(dataSource); this.rabbit = Objects.requireNonNull(rabbit);
        if (timeoutMs <= 0) throw new IllegalArgumentException("Timeout deve ser positivo");
        this.timeoutMs = timeoutMs;
        this.notificacoes=notificacoes;
    }
    public boolean publicarUm() throws SQLException, IOException, TimeoutException, InterruptedException {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                UUID id; String tipo, exchange, routingKey, correlationId, envelope;
                try (var q = c.prepareStatement("""
                    SELECT b.id,b.tipo,b.exchange,b.routing_key,b.correlation_id,
                      jsonb_build_object('messageId',b.id,'type',b.tipo,'version',b.versao,'occurredAt',b.criado_em,
                        'correlationId',b.correlation_id,'causationId',b.causation_id,'sagaId',b.saga_id,
                        'osId',s.ordem_id,'payload',b.payload)::text
                    FROM os_outbox b JOIN os_sagas s ON s.id=b.saga_id
                    WHERE b.publicado_em IS NULL AND b.liberado AND (COALESCE(b.routing_key,'')='notification.enviar.v1')=?
                    ORDER BY b.criado_em,b.id FOR UPDATE OF b SKIP LOCKED LIMIT 1
                    """)) {
                    q.setBoolean(1,notificacoes);
                    try (var r = q.executeQuery()) {
                        if (!r.next()) { c.commit(); return false; }
                        id=r.getObject(1,UUID.class); tipo=r.getString(2); exchange=r.getString(3);
                        routingKey=r.getString(4); correlationId=r.getString(5); envelope=r.getString(6);
                    }
                }
                if (exchange == null || routingKey == null || correlationId == null) throw new IllegalStateException("Mensagem antiga sem metadados de roteamento; reconciliação necessária");
                try (var conexao = rabbit.newConnection(); var canal = conexao.createChannel()) {
                    canal.confirmSelect(); var devolvida = new AtomicBoolean(); var confirmacaoRecebida = new CountDownLatch(1);
                    canal.addReturnListener((code, text, ex, key, properties, body) -> devolvida.set(true));
                    canal.addConfirmListener((tag, multiple) -> confirmacaoRecebida.countDown(), (tag, multiple) -> confirmacaoRecebida.countDown());
                    var properties = new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2)
                        .messageId(id.toString()).type(tipo).correlationId(correlationId).build();
                    canal.basicPublish(exchange, routingKey, true, properties, envelope.getBytes(StandardCharsets.UTF_8));
                    canal.waitForConfirmsOrDie(timeoutMs);
                    if (!confirmacaoRecebida.await(timeoutMs, TimeUnit.MILLISECONDS)) throw new TimeoutException("Confirmação AMQP não processada no prazo");
                    if (devolvida.get()) throw new IOException("Mensagem devolvida: rota sem fila vinculada");
                }
                try (var update = c.prepareStatement("UPDATE os_outbox SET publicado_em=CURRENT_TIMESTAMP WHERE id=?")) {
                    update.setObject(1,id); update.executeUpdate();
                }
                c.commit(); return true;
            } catch (SQLException | IOException | TimeoutException | InterruptedException | RuntimeException e) {
                try { c.rollback(); } catch (SQLException rollback) { e.addSuppressed(rollback); }
                if (e instanceof InterruptedException) Thread.currentThread().interrupt();
                throw e;
            }
        }
    }
}
