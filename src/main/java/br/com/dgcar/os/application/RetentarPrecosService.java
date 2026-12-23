package br.com.dgcar.os.application;

import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Retomada explícita de uma consulta de preços concluída como indisponível. */
public final class RetentarPrecosService {
    private final DataSource banco;
    public RetentarPrecosService(DataSource banco){this.banco=Objects.requireNonNull(banco);}

    /** A mesma solicitação e conteúdo retornam o identificador da consulta já registrada. */
    public UUID solicitar(UUID solicitacao,UUID saga,UUID os,String responsavel,String motivo)throws SQLException{
        Objects.requireNonNull(solicitacao);Objects.requireNonNull(saga);Objects.requireNonNull(os);
        if(responsavel==null||responsavel.isBlank()||responsavel.length()>128||motivo==null||motivo.isBlank()||motivo.length()>500)
            throw new IllegalArgumentException("Responsável e motivo são obrigatórios");
        try(var c=banco.getConnection()){c.setAutoCommit(false);
            try{
                UUID anterior;long versao;String etapa,status;
                try(var q=c.prepareStatement("SELECT s.solicitacao_precos_id,s.versao,s.etapa,o.status FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=? AND o.id=? FOR UPDATE OF s,o")){
                    q.setObject(1,saga);q.setObject(2,os);
                    try(var r=q.executeQuery()){if(!r.next())throw new IllegalArgumentException("Saga ou OS não encontrada");anterior=r.getObject(1,UUID.class);versao=r.getLong(2);etapa=r.getString(3);status=r.getString(4);}
                }
                try(var q=c.prepareStatement("SELECT saga_id,os_id,responsavel,motivo,nova_consulta_id FROM os_retentativas_precos WHERE solicitacao_id=?")){
                    q.setObject(1,solicitacao);
                    try(var r=q.executeQuery()){if(r.next()){
                        if(!saga.equals(r.getObject(1,UUID.class))||!os.equals(r.getObject(2,UUID.class))||!responsavel.equals(r.getString(3))||!motivo.equals(r.getString(4)))throw new IllegalArgumentException("Solicitação de retomada conflitante");
                        UUID existente=r.getObject(5,UUID.class);c.commit();return existente;
                    }}
                }
                if(!"DIAGNOSTICO".equals(etapa)||!"EM_DIAGNOSTICO".equals(status)||anterior==null)throw new IllegalStateException("Saga não permite retomada de preços");
                UUID resposta,diagnostico;
                try(var q=c.prepareStatement("""
                    SELECT p.mensagem_id,b.causation_id
                      FROM os_outbox b
                      JOIN os_precos_recebidos p ON p.conteudo->>'causationId'=b.id::text AND p.resultado='PRECO_INDISPONIVEL'
                      JOIN os_diagnosticos_recebidos d ON d.mensagem_id=b.causation_id AND d.saga_id=b.saga_id AND d.resultado='PRECO_INDISPONIVEL'
                     WHERE b.id=? AND b.saga_id=? AND b.tipo='ConsultarPrecos'
                    """)){
                    q.setObject(1,anterior);q.setObject(2,saga);
                    try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("A consulta ativa não possui preço indisponível");resposta=r.getObject(1,UUID.class);diagnostico=r.getObject(2,UUID.class);}
                }
                UUID consulta=UUID.randomUUID(),operacao=UUID.randomUUID();
                try(var q=c.prepareStatement("""
                    INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
                    SELECT ?,saga_id,tipo,jsonb_set(payload,'{operationId}',to_jsonb(?::text)),exchange,routing_key,correlation_id,causation_id,versao
                      FROM os_outbox WHERE id=? AND saga_id=?
                    """)){q.setObject(1,consulta);q.setString(2,operacao.toString());q.setObject(3,anterior);q.setObject(4,saga);if(q.executeUpdate()!=1)throw new SQLException("Consulta anterior não encontrada");}
                try(var q=c.prepareStatement("UPDATE os_sagas SET solicitacao_precos_id=?,versao=versao+1 WHERE id=?")){q.setObject(1,consulta);q.setObject(2,saga);q.executeUpdate();}
                try(var q=c.prepareStatement("UPDATE os_diagnosticos_recebidos SET resultado='AGUARDANDO_PRECOS' WHERE mensagem_id=?")){q.setObject(1,diagnostico);q.executeUpdate();}
                try(var q=c.prepareStatement("INSERT INTO os_retentativas_precos(solicitacao_id,saga_id,os_id,consulta_anterior_id,resposta_anterior_id,nova_consulta_id,responsavel,motivo) VALUES (?,?,?,?,?,?,?,?)")){
                    q.setObject(1,solicitacao);q.setObject(2,saga);q.setObject(3,os);q.setObject(4,anterior);q.setObject(5,resposta);q.setObject(6,consulta);q.setString(7,responsavel);q.setString(8,motivo);q.executeUpdate();
                }
                try(var q=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,?,'RETENTAR_PRECOS',?,?)")){q.setObject(1,saga);q.setLong(2,versao+1);q.setString(3,status);q.setString(4,etapa);q.executeUpdate();}
                c.commit();return consulta;
            }catch(SQLException|RuntimeException e){try{c.rollback();}catch(SQLException x){e.addSuppressed(x);}throw e;}
        }
    }
}
