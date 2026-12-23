package br.com.dgcar.os;

import com.rabbitmq.client.ConnectionFactory;
import br.com.dgcar.os.adapter.ApiLocalOs;
import br.com.dgcar.os.adapter.PagamentoSagaRepository;
import br.com.dgcar.os.adapter.ClienteCustomerLocal;
import br.com.dgcar.os.security.AutorizadorLocal;
import br.com.dgcar.os.application.AberturaOsService;
import java.time.Duration;
import java.util.Map;
import org.postgresql.ds.PGSimpleDataSource;

public final class OsApplication {
    private OsApplication() { }
    public static void main(String[] args) {
        try {
            var env=System.getenv(); var db=new PGSimpleDataSource();
            db.setURL(obrigatoria(env,"OS_JDBC_URL")); db.setUser(obrigatoria(env,"OS_DB_USER")); db.setPassword(obrigatoria(env,"OS_DB_PASSWORD"));
            var rabbit=new ConnectionFactory(); rabbit.setUri(obrigatoria(env,"OS_RABBIT_URI")); rabbit.setConnectionTimeout(5000);
            var runtime=OsRuntime.iniciar(db,rabbit,numero(env,"OS_IDLE_MS",1000),numero(env,"OS_RETRY_MS",1000),
                numero(env,"OS_RETRY_MAX_MS",30000),numero(env,"OS_CONFIRM_MS",5000),
                e->System.err.println("Falha no processamento de mensagens: "+e.getClass().getSimpleName()));
            ApiLocalOs api=null;
            Thread confirmacoesCustomer=null;
            Thread reconciliacoesCustomer=null;
            try {
                if("true".equalsIgnoreCase(env.get("OS_HTTP_LOCAL"))) {
                    long porta=numero(env,"OS_HTTP_PORT",8080),dias=numero(env,"OS_PRAZO_ESTOQUE_DIAS",7);
                    if(porta>65535)throw new IllegalArgumentException("Porta inválida");
                    long portaCustomer=numero(env,"OS_CUSTOMER_HTTP_PORT",8083);if(portaCustomer>65535)throw new IllegalArgumentException("Porta Customer inválida");
                    var autorizador=AutorizadorLocal.configurar(obrigatoria(env,"OS_PUBLIC_KEY_FILE"),obrigatoria(env,"OS_TOKEN_ISSUER"),obrigatoria(env,"OS_TOKEN_AUDIENCE"),obrigatoria(env,"OS_TOKEN_KEY_ID"));
                    long portaBilling=numero(env,"OS_BILLING_HTTP_PORT",8084);if(portaBilling<=0||portaBilling>65535)throw new IllegalArgumentException("Porta Billing inválida");
                    long portaCatalog=numero(env,"OS_CATALOG_HTTP_PORT",8086);if(portaCatalog<=0||portaCatalog>65535)throw new IllegalArgumentException("Porta Catalog inválida");
                    String customerUrl=env.get("OS_CUSTOMER_BASE_URL");
                    var customer=customerUrl==null?new ClienteCustomerLocal((int)portaCustomer):new ClienteCustomerLocal(customerUrl);
                    String tokenCancelamento=env.get("OS_CUSTOMER_CANCELAMENTO_TOKEN");
                    var reservas=configurarReservas(env,customerUrl==null?"http://127.0.0.1:"+portaCustomer:customerUrl);
                    {
                        var repositorio=new br.com.dgcar.os.adapter.ConfirmacoesCustomerRepository(db,reservas::confirmar);
                        var processador=new br.com.dgcar.os.adapter.ProcessadorOutbox(repositorio::processarUma,e->System.err.println("Falha na confirmação de abertura: "+e.getClass().getSimpleName()),1000,1000,30000);
                        confirmacoesCustomer=new Thread(processador,"os-confirmacoes-customer");
                        if(tokenCancelamento!=null){var repoReconciliacao=new br.com.dgcar.os.adapter.ReconciliacoesAberturaRepository(db,reservas::cancelar);var processaReconciliacao=new br.com.dgcar.os.adapter.ProcessadorOutbox(repoReconciliacao::processarUma,e->System.err.println("Falha na reconciliação de abertura: "+e.getClass().getSimpleName()),1000,1000,30000);reconciliacoesCustomer=new Thread(processaReconciliacao,"os-reconciliacoes-customer");}
                    }
                    String bind=env.getOrDefault("OS_HTTP_BIND","127.0.0.1");
                    String urlExecution=env.get("OS_EXECUTION_BASE_URL"),tokenExecution=env.get("OS_EXECUTION_SERVICE_TOKEN");
                    if((urlExecution==null)!=(tokenExecution==null))throw new IllegalArgumentException("Configuração de Execution incompleta");
                    var consultaExecution=urlExecution==null?null:new br.com.dgcar.os.adapter.ConsultaResponsavelExecution(urlExecution,tokenExecution);
                    var abertura=new AberturaOsService(db,Duration.ofDays(dias),customer,(id,cliente,veiculo)->reservas.reservar(id,cliente,veiculo).osConfirmada(),tokenCancelamento==null?null:reservas::pendente);
                    String enderecoCustomer=customerUrl==null?"http://127.0.0.1:"+portaCustomer:customerUrl;
                    String enderecoCatalog=env.getOrDefault("OS_CATALOG_BASE_URL","http://127.0.0.1:"+portaCatalog);
                    br.com.dgcar.os.adapter.CoordenadorAberturaCompleta completa=null;
                    if("true".equalsIgnoreCase(env.get("OS_ABERTURA_COMPLETA_ENABLED"))){var catalogo=new br.com.dgcar.os.adapter.ConsultaItensAberturaCatalog(enderecoCatalog);var cadastros=new br.com.dgcar.os.adapter.LocalizadorCadastroCustomer(enderecoCustomer);completa=new br.com.dgcar.os.adapter.CoordenadorAberturaCompleta(abertura,catalogo::consultar,cadastros::localizarOuCadastrar);}
                    String tokenConsulta=env.get("OS_CUSTOMER_CONSULTA_TOKEN");var consultaCadastro=tokenConsulta==null?null:new br.com.dgcar.os.adapter.ConsultaDadosCustomer(enderecoCustomer,tokenConsulta);
                    api=ApiLocalOs.iniciar(abertura,(int)porta,autorizador,new PagamentoSagaRepository(db),new br.com.dgcar.os.adapter.EntregaOsRepository(db),new br.com.dgcar.os.adapter.CancelamentoOsRepository(db),env.getOrDefault("OS_BILLING_BASE_URL","http://127.0.0.1:"+portaBilling),enderecoCatalog,bind,consultaExecution,env.get("OS_CUSTOMER_VINCULOS_TOKEN"),completa,consultaCadastro);
                    System.out.println("API local OS iniciada em "+bind+":"+api.porta());
                }
            }catch(Exception e){runtime.close();throw e;}
            ApiLocalOs apiFinal=api;
            Thread confirmacoesFinal=confirmacoesCustomer;
            Thread reconciliacoesFinal=reconciliacoesCustomer;
            HealthServer health=null;
            if ("true".equalsIgnoreCase(env.get("OS_HEALTH_ENABLED"))) {
                long porta=numero(env,"OS_HEALTH_PORT",8081); if(porta>65535)throw new IllegalArgumentException("Porta inválida");
                var dbHealth=new PGSimpleDataSource(); dbHealth.setURL(obrigatoria(env,"OS_JDBC_URL")); dbHealth.setUser(obrigatoria(env,"OS_DB_USER")); dbHealth.setPassword(obrigatoria(env,"OS_DB_PASSWORD"));
                dbHealth.setConnectTimeout(2); dbHealth.setSocketTimeout(2);
                var rabbitHealth=new ConnectionFactory(); rabbitHealth.setUri(obrigatoria(env,"OS_RABBIT_URI")); rabbitHealth.setConnectionTimeout(2000); rabbitHealth.setHandshakeTimeout(2000);
                health=HealthServer.iniciar((int)porta,()->runtime.ativo()&&(confirmacoesFinal==null||confirmacoesFinal.isAlive())&&(reconciliacoesFinal==null||reconciliacoesFinal.isAlive()),dbHealth,rabbitHealth);
            }
            var healthFinal=health;
            Runtime.getRuntime().addShutdownHook(new Thread(()->{ if(healthFinal!=null)healthFinal.close();if(apiFinal!=null)apiFinal.close();if(confirmacoesFinal!=null)confirmacoesFinal.interrupt();if(reconciliacoesFinal!=null)reconciliacoesFinal.interrupt();try { if(confirmacoesFinal!=null)confirmacoesFinal.join(10000);if(reconciliacoesFinal!=null)reconciliacoesFinal.join(10000);runtime.close(); } catch(InterruptedException e) { Thread.currentThread().interrupt(); } },"os-shutdown"));
            if(confirmacoesFinal!=null)confirmacoesFinal.start();
            if(reconciliacoesFinal!=null)reconciliacoesFinal.start();
            System.out.println("OS: processadores de outbox e respostas iniciados");
        } catch(Exception e) { System.err.println("Não foi possível iniciar o OS Service: "+e.getClass().getSimpleName()); System.exit(1); }
    }
    static String obrigatoria(Map<String,String> env,String chave) {
        String valor=env.get(chave); if(valor==null || valor.isBlank()) throw new IllegalArgumentException("Configuração ausente: "+chave); return valor;
    }
    static br.com.dgcar.os.adapter.ClienteReservaCustomer configurarReservas(Map<String,String> env,String endereco){
        return new br.com.dgcar.os.adapter.ClienteReservaCustomer(endereco,obrigatoria(env,"OS_CUSTOMER_ABERTURAS_TOKEN"),env.get("OS_CUSTOMER_CANCELAMENTO_TOKEN"));
    }
    static long numero(Map<String,String> env,String chave,long padrao) {
        String valor=env.get(chave); if(valor==null || valor.isBlank()) return padrao;
        long n=Long.parseLong(valor); if(n<=0) throw new IllegalArgumentException("Configuração inválida: "+chave); return n;
    }
}
