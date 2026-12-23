# OS Service

O OS Service gerencia ordens e hospeda a Saga orquestrada. As decisões e os contratos estão no repositório `dgcar-fase4-docs`, incluindo as ADRs 002, 003 e 104 a 111.

Para agregar nome e documento do cliente e dados do veículo à consulta individual, configure `OS_CUSTOMER_CONSULTA_TOKEN` com a mesma credencial exclusiva de `CUSTOMER_OS_CONSULTA_TOKEN` e `OS_CUSTOMER_BASE_URL` com o endereço do Customer. Na indisponibilidade, a resposta preserva os dados locais e informa `dadosCustomerDisponiveis=false`. Veja a ADR-238.

A API de abertura do OS exige `OS_CUSTOMER_ABERTURAS_TOKEN`, com a mesma credencial exclusiva configurada no Customer e endereço em `OS_CUSTOMER_BASE_URL`. Sem a credencial a aplicação não inicia a API. A abertura registra uma intenção na transação local; um processador confirma reservas, agenda novas tentativas quando o Customer está indisponível e marca conflitos para reconciliação. As migrations V52 e V53 e o fluxo distribuído ainda requerem validação em PostgreSQL e na AWS; a exclusão de cadastros permanece indisponível. Veja ADR-233.

O cancelamento coordenado experimental requer `OS_CUSTOMER_CANCELAMENTO_TOKEN`, distinto da credencial de abertura e igual ao segredo correspondente do Customer. Gestores podem solicitar e consultar reconciliações em `/v1/ordens/reconciliacoes-abertura/{requisicaoId}`. A aceitação registra uma intenção, e o resultado deve ser consultado; o protocolo e as migrations V56 a V58 ainda precisam ser validados na AWS. Antes de habilitar o cancelamento, todas as instâncias do OS devem aplicar a barreira e o acesso ao endpoint interno do Customer deve estar restrito ao coordenador.

Cada OS recebe um número legível `OS-AAAA-NNNNN`, com sequência global gerada no banco e ano no fuso de São Paulo. `GET /v1/ordens/numero/{numero}` e `GET /v1/ordens/numero/{numero}/status` aplicam as mesmas permissões das consultas por UUID. A migration V44 atribui números às ordens preexistentes da própria Fase 4; importar números da Fase 3 não é premissa do sistema novo. A migration ainda precisa ser implantada. Consulte a ADR-219.

`POST /v1/ordens` retorna `numero`, `osId` e `sagaId`. Uma repetição com a mesma chave e os mesmos dados retorna os mesmos identificadores, inclusive quando o Customer estiver indisponível após a criação confirmada. Chamadas concorrentes com a mesma chave também preservam o resultado; chaves reutilizadas com dados diferentes são recusadas.

`POST /v1/ordens/completa` fica disponível com `OS_ABERTURA_COMPLETA_ENABLED=true` e recebe dados de cliente, veículo, serviços e peças; o contrato está no OpenAPI e na ADR-237. A integração consulta Customer e Catalog com o token do operador e exige audiência compatível. A rota permanece desabilitada por padrão enquanto não houver validação integrada e tratamento das falhas após criação de cadastros: uma falha posterior pode deixar cliente ou veículo criado sem OS, e não há exclusão compensatória automática.

A ordem aberta permanece `RECEBIDA` e aceita inclusão de itens. MECANICO ou GESTOR inicia o diagnóstico por `PATCH /v1/ordens/{osId}/iniciar-diagnostico`, com `Idempotency-Key` UUID; a resposta confirma a solicitação local, e o Execution processa o comando por mensageria. As notificações de `RECEBIDA` e `EM_DIAGNOSTICO` são solicitadas nas respectivas transições.

A abertura autenticada registra o identificador do operador inicial, consultável como `operadorCriacaoId`, e o login recebido no token, consultável como `atendenteNome` para compatibilidade com a Fase 3. Registros e tokens anteriores podem retornar valores nulos; login não é necessariamente nome civil. As migrations V49 e V50 devem preceder a implantação e a validação com banco permanece pendente. Consulte a ADR-231.

O OS oferece consultas internas opcionais de existência de ordens por cliente ou veículo, protegidas por `OS_CUSTOMER_VINCULOS_TOKEN`, conforme a ADR-232. A leitura não garante exclusão segura diante de aberturas concorrentes; a operação de exclusão distribuída ainda precisa de coordenação.

As novas solicitações de notificação de status incluem o número legível no corpo e mantêm o UUID no envelope de integração. Solicitações já gravadas não são alteradas. O Notification acrescenta link quando configurado conforme a ADR-220; o acesso público e a entrega SMTP ainda precisam de validação. Consulte a ADR-007.

Em 13/12/2026, a repetição isolada de `mvn -B -ntp clean verify` aprovou 67 testes, com oito optativos ignorados. JaCoCo registrou 1.715/1.808 linhas (94,86%); gate de 90% e SpotBugs passaram. Os cenários ignorados não são comprovados por essa execução e o workflow remoto ainda não foi executado.

O endereço base do Customer pode ser configurado por `OS_CUSTOMER_BASE_URL` (por exemplo, `http://customer:8083` em rede interna); na ausência, o cliente mantém `127.0.0.1` e `OS_CUSTOMER_HTTP_PORT`. A URL aceita apenas HTTP/HTTPS sem caminho adicional, credenciais, consulta ou fragmento. Proteção de rede e transporte são necessárias para uso distribuído; veja ADR-187 em `dgcar-fase4-docs`.

`OS_HTTP_BIND` define a escuta da API (`127.0.0.1` por padrão, ou `0.0.0.0`); `OS_BILLING_BASE_URL` e `OS_CATALOG_BASE_URL` configuram os destinos das consultas de conciliação. Na ausência das URLs, permanecem as portas locais anteriores. A escuta ampla exige controles de rede e transporte; consulte ADR-010.

O Dockerfile e o Deployment `k8s/deployment.yaml` preparam o processador para Kubernetes. `OS_HEALTH_ENABLED=true` habilita `/live` e `/ready` na porta `OS_HEALTH_PORT`, padrão 8081; o manifesto usa probes e não expõe a API de negócio, que continua restrita a loopback. Os endpoints operacionais não são autenticados e exigem controle de rede. A implantação local e a comunicação com o Catalog estão registradas na ADR-185 e em `dgcar-fase4-infra-k8s/os/README.md`.

O workflow `.github/workflows/ci.yml` executa build, testes, JaCoCo com mínimo de 90% de linhas, SpotBugs de alta prioridade, build Docker e validação do manifesto. Em 13/12/2026, `mvn -B -ntp clean verify` passou com 62 testes executados, nenhum com falha e 8 optativos ignorados; a cobertura combinada foi de 94,07% das linhas (1.683 de 1.789) e 54,75% dos desvios (1.739 de 3.176). O SpotBugs não identificou achados de alta prioridade. A execução usou Java 21 compilando para Java 17; o workflow com Java 17 ainda não foi executado remotamente. O relatório local fica em `target/site/jacoco/index.html` e não comprova os testes ignorados.

O Deployment é mantido também em `dgcar-fase4-infra-k8s/os/deployment.yaml`; alterações exigem revisão e sincronização das duas cópias. A configuração de registry, publicação, deploy remoto e proteção de branch permanece pendente.

O núcleo inclui transições da Saga, persistência PostgreSQL, histórico básico, inbox e outbox, publicação RabbitMQ e consumo de respostas do Catalog, Billing e Execution. A aprovação com peças registra `SolicitarReservaPecas`; sem peças prepara `SolicitarExecucao`. Respostas divergentes são encaminhadas para tratamento ou reconciliação conforme o contrato.

`GET /v1/ordens/{osId}` consulta status e histórico de status no banco do OS. ATENDENTE, MECANICO e GESTOR consultam qualquer ordem; CLIENTE consulta apenas as próprias, com 404 para ordens alheias. A resposta inclui as datas de criação e de registro da conclusão no OS, quando disponíveis. O histórico retorna até 100 registros ordenados por versão; quando `haMais` é verdadeiro, use `?apos=<última-versão>` para continuar. O contrato está em `openapi/os-service.yaml` e a decisão na ADR-203. O código alterado ainda precisa ser implantado e validado na AWS.

`GET /v1/ordens/{osId}/status` fornece o status, e `GET /v1/ordens/numero/{numero}/status` fornece número, status e nome informado do responsável, a ATENDENTE, MECANICO, GESTOR e ao cliente titular. Outro cliente recebe 404. Para consultar o Execution, configure `OS_EXECUTION_BASE_URL` e `OS_EXECUTION_SERVICE_TOKEN`, com a mesma credencial exclusiva de `EXECUTION_OS_SERVICE_TOKEN`. Sem configuração ou durante falha, `responsavelDisponivel` é falso e o nome é nulo; quando verdadeiro, nome nulo significa ausência de atribuição. Consulte a ADR-222.

`GET /v1/ordens` lista até 100 ordens em ordem de UUID, incluindo a data de criação registrada no histórico quando disponível. GESTOR consulta todas e pode filtrar por `status` e `clienteId`; ATENDENTE deve informar `clienteId`; CLIENTE acessa somente as próprias. Quando `haMais` for verdadeiro, `apos` recebe o último `osId` retornado. As páginas não são um snapshot conjunto e a ordem por UUID não representa prioridade ou data. Consulte a ADR-204.

`GET /v1/ordens/fila?pagina=0` consulta a fila operacional, com até 100 ordens por página, para ATENDENTE, MECANICO e GESTOR. A prioridade é `EM_EXECUCAO`, `AGUARDANDO_APROVACAO`, `AGUARDANDO_PECAS`, `EM_DIAGNOSTICO` e `RECEBIDA`, seguida da data de criação e do UUID. Como a fila muda entre consultas, páginas distintas não formam um snapshot; mudanças podem deslocar itens. Consulte a ADR-205.

`GET /v1/ordens/metricas/tempo-medio` fornece ao GESTOR médias em minutos das ordens entregues, calculadas a partir dos registros de criação, conclusão recebida e entrega no histórico do OS. A resposta informa quantidades consideradas e usa `null` quando não há dados para uma média. Consulte a ADR-206 para diferenças temporais e limites.

`GET /v1/ordens/{osId}/metricas` fornece ao GESTOR o número legível, as datas registradas de criação, conclusão e entrega e as respectivas durações em minutos. Campos que dependem de eventos ainda não registrados são `null`; consulte a ADR-206.

O início do diagnóstico registra `SolicitarDiagnostico` v2 no outbox. O diagnóstico válido gera uma consulta ao Catalog; após uma resposta completa e correlacionada, o OS solicita o orçamento inicial ao Billing. Preços ausentes ou inativos são registrados para tratamento. Respostas fora do contexto são registradas para reconciliação. A ADR-113 detalha o fluxo.

O OS registra solicitações de notificação para os marcos `RECEBIDA`, `EM_DIAGNOSTICO`, `AGUARDANDO_APROVACAO`, `EM_EXECUCAO`, `FINALIZADA`, `AGUARDANDO_RETIRADA`, `ENTREGUE` e, no cancelamento inicial elegível, `CANCELADA`, além da informação de orçamento disponível com o número legível da OS. Um publicador independente encaminha essas solicitações ao Notification sem bloquear os comandos da Saga. As condições e limitações estão nas ADRs 007, 123, 125, 135 e 144 a 147.

A consulta da OS por UUID ou número inclui `orcamentoReferenciado`, com ID e versão vinculados à Saga, ou `null` antes do vínculo. O cliente titular pode usar essa referência para consultar o orçamento no Billing; ela não informa o estado atual do orçamento e pode permanecer após a Saga avançar. A decisão continua sujeita à autorização e à verificação de titularidade pelo Billing.

Toda OS exige `cliente_id`. Antes de aplicar a V21 em banco existente, identifique ordens incompletas com `SELECT id FROM os_ordens WHERE cliente_id IS NULL` e corrija a associação com o cliente real. A migration não cria associações fictícias.

O teste opcional `NotificacaoOsIntegracaoTest` valida a abertura e publicação do OS em conjunto com os processos reais de Customer e Notification, PostgreSQL, RabbitMQ e SMTP local simulado. Depois de gerar os JARs de Customer e Notification, execute `mvn test -Dtest=NotificacaoOsIntegracaoTest -Ddgcar.notificacao.integracao=true -Ddgcar.customer.jar=<jar-customer> -Ddgcar.notification.jar=<jar-notification>`. Para incluir a geração de orçamento pelo Billing real, adicione `-Ddgcar.billing.jar=<jar-billing>`. O processo OS completo não é iniciado e o diagnóstico é preparado no teste.

A operação interna `RetentarPrecosService` permite nova consulta após preço indisponível, com identificação idempotente, responsável e motivo, conforme ADR-114. Ela ainda não está exposta em API nem autentica o responsável informado.

Para compilar e testar, use `mvn package` com Java 17, Maven e Docker para PostgreSQL e RabbitMQ Testcontainers. Configure `OS_JDBC_URL`, `OS_DB_USER`, `OS_DB_PASSWORD` e `OS_RABBIT_URI` e execute `java -jar target/os-service-0.1.0-SNAPSHOT.jar`. As opções `OS_IDLE_MS`, `OS_RETRY_MS`, `OS_RETRY_MAX_MS` e `OS_CONFIRM_MS` ajustam o processamento.

Para desenvolvimento local, `OS_HTTP_LOCAL=true` habilita a API exclusivamente em `127.0.0.1`; `OS_HTTP_PORT` define a porta, padrão 8080. `POST /v1/ordens` exige token Bearer de ATENDENTE ou GESTOR, `Idempotency-Key` UUID e JSON com `clienteId` e `veiculoId` positivos. Antes de novas aberturas, consulta o Customer local na porta `OS_CUSTOMER_HTTP_PORT` (padrão 8083). Configure `OS_PUBLIC_KEY_FILE` com a chave pública X.509 PEM e `OS_TOKEN_ISSUER`, `OS_TOKEN_AUDIENCE`, `OS_TOKEN_KEY_ID` conforme o Identity. A API não está pronta para ambiente compartilhado ou produção; veja a ADR-120. `OS_PRAZO_ESTOQUE_DIAS` define o prazo na abertura, padrão sete dias.

`POST /v1/ordens/{osId}/entrega` registra a entrega de uma OS que aguarda retirada. Exige token de ATENDENTE ou GESTOR, `Idempotency-Key` UUID e corpo vazio. A repetição da chave pelo mesmo responsável retorna o resultado idempotente; a entrega, o responsável, a transição e a solicitação de notificação são persistidos em uma transação local. Consulte a ADR-146 e o contrato OpenAPI.

`GET /v1/ordens/{osId}/entrega` permite a ATENDENTE ou GESTOR consultar o registro, com operação, ordem, responsável, instante e status `VEICULO_ENTREGUE`. Retorna 404 quando não há entrega registrada, inclusive para uma OS inexistente; não representa estados intermediários da entidade legada.

`GET /v1/ordens/orcamentos-vencidos` lista para ATENDENTE ou GESTOR as ordens cujo orçamento esperado venceu e cujo sinal foi recebido do Billing. A Saga continua em aprovação e a OS permanece aguardando; a lista não é snapshot. `GET /v1/ordens/vencimentos-pendentes` lista sinais ainda sem geração correlata ou divergentes para análise operacional. As migrations V45 e V46 e o consumidor compatível devem ser implantados antes de habilitar a emissão no Billing, conforme a ADR-225.

Para repetir um sinal pendente sem alterar seu conteúdo, ATENDENTE ou GESTOR pode chamar `POST /v1/ordens/vencimentos-pendentes/{mensagemId}/retentativa`, sem corpo. A resposta 202 indica que a geração continua ausente; eventos divergentes retornam 409 e exigem análise. A operação não recria a geração. A migration V47 registra mensagem, operador, início e resultado da tentativa; não registra justificativa. Uma tentativa `INICIADA` pode ter sido interrompida antes ou após o processamento e exige conferência da inbox e da pendência. `GET /v1/ordens/vencimentos-pendentes/{mensagemId}/retentativas` oferece a esses perfis consulta paginada, ordenada por UUID da tentativa; não representa sequência cronológica nem snapshot. A migration V48 adiciona índice para a consulta.

`POST /v1/ordens/{osId}/cancelamento` registra a decisão de cancelamento após recusa do orçamento inicial ou espera inicial por peças com indisponibilidade confirmada. Para a espera inicial por peças, todas as tentativas de reserva devem ter resultado aplicado de estoque insuficiente, sem reservas confirmadas, eventos de reserva ou encaminhamento anterior à execução. Exige token de ATENDENTE ou GESTOR, `Idempotency-Key` UUID e JSON com `motivo`. O responsável e o motivo são registrados com o estado da operação; a notificação é solicitada ao concluir o cancelamento. O caso elegível de complemento é descrito abaixo; outros casos, inclusive com pagamento, permanecem pendentes de compensação. Consulte as ADRs 147, 148 e 151.

Na espera por peças de um complemento elegível, a mesma operação inicia o cancelamento e retorna 202. A Saga solicita a interrupção de cada execução conhecida e, após as confirmações, libera sequencialmente as reservas confirmadas no Catalog. Após todas as confirmações correlacionadas, conclui o cancelamento e solicita a notificação `CANCELADA`. Se o Execution informa que uma execução já foi concluída, o cancelamento permanece em `REVISAO_OPERACIONAL` e não inicia a liberação automática. `GET /v1/ordens/{osId}/cancelamento` permite a ATENDENTE ou GESTOR consultar o estado, as interrupções e as reservas. A revisão de estoque e a decisão financeira são tratadas abaixo. A interrupção lógica não comprova a parada física nem o registro de todo o consumo.

Após todas as interrupções terem resposta, `POST /v1/ordens/{osId}/cancelamento/evidencia-consumo` registra uma declaração autenticada de consumo por reserva, com motivo e chave de idempotência. Todas as reservas confirmadas devem aparecer, mesmo com lista de peças vazia; itens e quantidades são validados contra o orçamento daquela reserva. O registro não movimenta estoque. Após a conferência, `POST /v1/ordens/{osId}/cancelamento/conciliacao-estoque` inicia a baixa e a liberação sequenciais. A Saga aguarda todas as confirmações e entra em `AGUARDANDO_DECISAO_FINANCEIRA`, sem cobrar ou concluir o cancelamento. Veja as ADRs 153 e 154.

Após a conciliação, `POST /v1/ordens/{osId}/cancelamento/decisao-financeira` registra `COBRAR`, `DISPENSAR` ou `OUTRO`, responsável, motivo e chave de idempotência. `COBRAR` exige valor positivo informado pelo responsável e solicita a cobrança ao Billing; a confirmação do pagamento conclui o cancelamento. `DISPENSAR` conclui o cancelamento e solicita a notificação, enquanto `OUTRO` mantém a revisão para uma decisão posterior. Consulte a ADR-155.

A consulta do cancelamento inclui `eventosCobranca`, com as mensagens recebidas para a OS e Saga e seus resultados `APLICADA` ou `RECONCILIAR`. A visualização apoia a conferência operacional e não executa recuperação ou reprocessamento; veja a ADR-156.

Para a cobrança de cancelamento pendente ou divergente, a API local oferece `POST /v1/ordens/{osId}/cancelamento/recuperacao-cobranca` com motivo e `Idempotency-Key`. O OS consulta o Billing local em `OS_BILLING_HTTP_PORT` (padrão 8084), confere a cobrança e o evento e registra a recuperação antes de aguardar pagamento. A operação não cria cobrança nem solicita pagamento; consulte as condições e limites na ADR-158.

Na conciliação da revisão de estoque, `POST /v1/ordens/{osId}/cancelamento/recuperacao-estoque` recebe `reservaId`, motivo e `Idempotency-Key`. O OS consulta o Catalog em `OS_CATALOG_HTTP_PORT` (padrão 8086) e recupera apenas confirmações correspondentes de movimentos já concluídos. Consulte a ADR-159.

`POST /v1/ordens/{osId}/cancelamento/retentativa-estoque` usa os mesmos campos e consulta o Catalog antes de reagendar a publicação do comando original, sem criar uma nova operação de estoque. Uma resposta 202 informa que foi reagendado; a confirmação depende do evento do Catalog. Consulte a ADR-160.

Rejeições associadas ao comando ativo exigem conferência por ATENDENTE ou GESTOR em `POST /v1/ordens/{osId}/cancelamento/revisao-rejeicao-estoque`, com `reservaId`, `motivo`, `decisao` e `Idempotency-Key`. A decisão pode manter o bloqueio ou autorizar uma retentativa para as evidências conferidas. O histórico fica na consulta do cancelamento; veja a ADR-162.

Na validação local de 11/12/2026, a suíte do OS com `mvn '-Ddgcar.catalog.jar=../dgcar-fase4-catalog-service/target/catalog-service-0.1.0-SNAPSHOT.jar' test` registrou 61 testes executados sem falhas e cinco integrações opcionais ignoradas. O JaCoCo registrou 1.614 de 1.704 linhas (94,72%) e 1.701 de 3.092 desvios (55,01%), incluindo a instrumentação do processo do OS. O relatório local é gerado em `target/site/jacoco/index.html`; essa medição não comprova as integrações ignoradas.

Na repetição local em 12/12/2026, a mesma suíte passou com cinco testes optativos ignorados. O JaCoCo registrou 1.614 de 1.704 linhas (94,72%) e 1.700 de 3.092 desvios (54,98%).

Em 13/12/2026, a execução local da suíte comum passou; o JaCoCo registrou 1.649 de 1.751 linhas (94,17%) e 1.716 de 3.146 desvios (54,55%). A execução posterior dos testes específicos da reposição sobrescreve o relatório local; execute novamente a suíte comum para gerar seu relatório completo. A validação integrada entre OS e Catalog e suas limitações estão registradas em `validacao-integracao-os-catalog.md` no repositório de documentação.

Os testes integrados opcionais entre processos estão descritos na documentação compartilhada. A API local possui autenticação e integra validação com Customer em cenários específicos; permanecem necessárias a adaptação para comunicação entre Pods, a recuperação operacional de divergências, a validação das demais compensações e a execução remota de CI/CD.
# Conciliação da conclusão

O OS consome a conclusão da execução e coordena baixa de peças, liberação do saldo reservado e solicitação de cobrança. As etapas e limitações, inclusive o tratamento de orçamento complementar, estão registradas na ADR-125 do repositório de documentação.

Os vínculos de cada orçamento aprovado e reserva confirmada são preservados conforme ADR-127. A conciliação sequencial de múltiplas reservas está descrita na ADR-130, e a solicitação da cobrança consolidada, na ADR-131. A entrada local `POST /v1/ordens/{osId}/diagnostico-complementar` solicita o diagnóstico do complemento durante a execução, com `motivo` e `Idempotency-Key`. O fluxo de diagnóstico, preços e geração de orçamento é descrito na ADR-163; a solicitação não interrompe fisicamente a execução.

A consulta autenticada `GET /v1/ordens/{osId}/diagnostico-complementar/pausas` apresenta os estados das execuções, preparações de recuperação e eventos recebidos pelo OS. A ausência de uma conclusão nessa resposta não exclui mensagens em trânsito. A recuperação autenticada por `POST /v1/ordens/{osId}/diagnostico-complementar/recuperar-conclusao` trata a conclusão v1 no caso de uma execução, orçamento e reserva e inicia a coordenação assíncrona das demais execuções para uma conclusão v2 correlacionada. O fechamento v2 só é iniciado após as confirmações e a validação do plano; divergências permanecem em revisão, conforme ADR-163.

O retorno da apuração consolidada atualiza a Saga conforme ADR-132. `AGUARDANDO_PAGAMENTO` indica cobrança apurada, ainda sem confirmação de pagamento.

O componente de validação do plano por reserva está descrito na ADR-128 e é usado pelo consumidor de conclusão v2.

# Pagamento simulado na Saga

Na API local, `POST /v1/ordens/{osId}/pagamentos` recebe token de ATENDENTE ou GESTOR, `Idempotency-Key` UUID e JSON como `{"resultadoSimulado":"approved","metodoPagamento":"PIX"}`. O resultado simulado aceita `approved` ou `rejected`; o método é obrigatório e aceita `DINHEIRO`, `CARTAO_CREDITO`, `CARTAO_DEBITO`, `PIX` ou `BOLETO`. A tentativa e o comando RabbitMQ são registrados juntos. Uma recusa mantém a OS em `AGUARDANDO_PAGAMENTO` e permite nova tentativa; uma aprovação correlacionada leva a `AGUARDANDO_RETIRADA`. O Billing precisa estar configurado para pagamento simulado conforme seu README.

O cenário integrado `FluxoPagamentoSagaIntegracaoTest` requer um JAR atualizado do Billing, Python, emulador local e Docker; usa a propriedade `dgcar.billing.jar` e, opcionalmente, `dgcar.emulator.script`. A cobrança e o fechamento são preparados no teste. A ADR-135 registra o contrato e as limitações.

A migração V19 recupera, de forma conservadora, vínculos ausentes de OS que já aguardavam pagamento. Consulte `SELECT saga_id, os_id, motivo FROM os_recuperacao_pagamento_pendente` para identificar casos que não foram recuperados. A view é somente para leitura; a migração é executada uma única vez e não reprocessa automaticamente pendências. Pare versões antigas do OS durante a migração e concilie o estado do pagamento no Billing antes de iniciar novas tentativas para registros antigos. Os critérios e limites estão na ADR-136.

