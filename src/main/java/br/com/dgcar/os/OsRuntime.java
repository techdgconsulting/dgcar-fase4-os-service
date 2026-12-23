package br.com.dgcar.os;

import br.com.dgcar.os.adapter.*;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.time.Clock;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import javax.sql.DataSource;

public final class OsRuntime implements AutoCloseable {
    private final Thread publicador, consumidor, billing, execution, precos,aceites,fechamentos,notificacoes,interrupcoes,pausas,reposicoes,retentativasReposicao;
    private OsRuntime(Thread publicador, Thread consumidor, Thread billing, Thread execution,Thread precos,Thread aceites,Thread fechamentos,Thread notificacoes,Thread interrupcoes,Thread pausas,Thread reposicoes,Thread retentativasReposicao) { this.publicador=publicador; this.consumidor=consumidor; this.billing=billing; this.execution=execution;this.precos=precos;this.aceites=aceites;this.fechamentos=fechamentos;this.notificacoes=notificacoes;this.interrupcoes=interrupcoes;this.pausas=pausas;this.reposicoes=reposicoes;this.retentativasReposicao=retentativasReposicao; }
    public static OsRuntime iniciar(DataSource banco, ConnectionFactory rabbit, long vazio, long inicial, long maximo, long timeout, Consumer<Exception> falhas)
            throws IOException, TimeoutException {
        var pub=new PublicadorOutboxRabbit(banco,rabbit,timeout);
        var pubNotificacao=new PublicadorOutboxRabbit(banco,rabbit,timeout,true);
        var cons=new ConsumidorCatalogRabbit(rabbit,new RespostaCatalogRepository(banco),Clock.systemUTC(),timeout);
        var repo=new PostgresSagaRepository(banco);
        var consBilling=new ConsumidorBillingRabbit(rabbit,new br.com.dgcar.os.application.AprovacaoOrcamentoService(repo),repo,timeout);
        var consExecution=new ConsumidorExecutionRabbit(rabbit,new RecebimentoDiagnosticoRepository(banco),timeout);
        var consPrecos=new ConsumidorPrecosRabbit(rabbit,new RespostaPrecosRepository(banco),timeout);
        var consAceites=new ConsumidorAceiteExecucaoRabbit(rabbit,new AceiteExecucaoRepository(banco),timeout);
        var consFechamentos=new ConsumidorFechamentoRabbit(rabbit,new FechamentoRepository(banco),timeout);
        var consInterrupcoes=new ConsumidorInterrupcaoRabbit(rabbit,new InterrupcaoCancelamentoRepository(banco),timeout);
        var consPausas=new ConsumidorPausaRabbit(rabbit,new PausaComplementoRepository(banco),timeout);
        var repoReposicao=new ReposicaoSagaRepository(banco);var consReposicao=new ConsumidorReposicaoRabbit(rabbit,repoReposicao,timeout);
        var processaPub=new ProcessadorOutbox(pub::publicarUm,falhas,vazio,inicial,maximo);
        var processaNotificacao=new ProcessadorOutbox(pubNotificacao::publicarUm,falhas,vazio,inicial,maximo);
        var processaCons=new ProcessadorOutbox(cons::consumirUm,falhas,vazio,inicial,maximo);
        var processaBilling=new ProcessadorOutbox(consBilling::consumirUm,falhas,vazio,inicial,maximo);
        var processaExecution=new ProcessadorOutbox(consExecution::consumirUm,falhas,vazio,inicial,maximo);
        var processaPrecos=new ProcessadorOutbox(consPrecos::consumirUm,falhas,vazio,inicial,maximo);
        var processaAceites=new ProcessadorOutbox(consAceites::consumirUm,falhas,vazio,inicial,maximo);
        var processaFechamentos=new ProcessadorOutbox(consFechamentos::consumirUm,falhas,vazio,inicial,maximo);
        var processaInterrupcoes=new ProcessadorOutbox(consInterrupcoes::consumirUm,falhas,vazio,inicial,maximo);
        var processaPausas=new ProcessadorOutbox(consPausas::consumirUm,falhas,vazio,inicial,maximo);
        var processaReposicoes=new ProcessadorOutbox(consReposicao::consumirUm,falhas,vazio,inicial,maximo);
        var processaRetentativas=new ProcessadorOutbox(repoReposicao::retentarUma,falhas,vazio,inicial,maximo);
        MigracoesOs.aplicar(banco);
        try(var c=rabbit.newConnection(); var canal=c.createChannel()) { ConsumidorCatalogRabbit.declarar(canal); ConsumidorBillingRabbit.declarar(canal); ConsumidorExecutionRabbit.declarar(canal); ConsumidorPrecosRabbit.declarar(canal);ConsumidorAceiteExecucaoRabbit.declarar(canal);ConsumidorFechamentoRabbit.declarar(canal);ConsumidorInterrupcaoRabbit.declarar(canal);ConsumidorPausaRabbit.declarar(canal);ConsumidorReposicaoRabbit.declarar(canal); canal.exchangeDeclare("dgcar.comandos.v1","topic",true); }
        Thread p=new Thread(processaPub,"os-outbox"), c=new Thread(processaCons,"os-catalog-consumidor");
        Thread b=new Thread(processaBilling,"os-billing-consumidor");
        Thread e=new Thread(processaExecution,"os-execution-consumidor");
        Thread f=new Thread(processaPrecos,"os-precos-consumidor");
        Thread a=new Thread(processaAceites,"os-execution-aceites");
        Thread g=new Thread(processaFechamentos,"os-fechamento");
        Thread n=new Thread(processaNotificacao,"os-notificacoes-outbox");
        Thread i=new Thread(processaInterrupcoes,"os-interrupcoes");
        Thread j=new Thread(processaPausas,"os-pausas");
        Thread k=new Thread(processaReposicoes,"os-reposicoes");Thread l=new Thread(processaRetentativas,"os-retentativas-reposicao");
        p.start(); c.start(); b.start();e.start();f.start();a.start();g.start();n.start();i.start();j.start();k.start();l.start();return new OsRuntime(p,c,b,e,f,a,g,n,i,j,k,l);
    }
    public boolean ativo() { return publicador.isAlive() && consumidor.isAlive() && billing.isAlive() && execution.isAlive() && precos.isAlive() && aceites.isAlive() && fechamentos.isAlive() && notificacoes.isAlive() && interrupcoes.isAlive() && pausas.isAlive() && reposicoes.isAlive() && retentativasReposicao.isAlive(); }
    @Override public void close() throws InterruptedException {
        publicador.interrupt(); consumidor.interrupt(); billing.interrupt();execution.interrupt();precos.interrupt();aceites.interrupt();fechamentos.interrupt();notificacoes.interrupt();interrupcoes.interrupt();pausas.interrupt();reposicoes.interrupt();retentativasReposicao.interrupt(); publicador.join(10000); consumidor.join(10000); billing.join(10000);execution.join(10000);precos.join(10000);aceites.join(10000);fechamentos.join(10000);notificacoes.join(10000);interrupcoes.join(10000);pausas.join(10000);reposicoes.join(10000);retentativasReposicao.join(10000);
        if(publicador.isAlive() || consumidor.isAlive() || billing.isAlive() || execution.isAlive() || precos.isAlive() || aceites.isAlive() || fechamentos.isAlive() || notificacoes.isAlive() || interrupcoes.isAlive() || pausas.isAlive() || reposicoes.isAlive() || retentativasReposicao.isAlive()) throw new IllegalStateException("Processadores não encerraram no prazo");
    }
}
