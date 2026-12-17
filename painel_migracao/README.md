# Painel de Migracao Bex

Aplicativo Windows em Tkinter que executa os scripts existentes, sem reimplementar os SQLs de exportacao.

## Abrir

Abra `Abrir Painel Migracao.cmd` com dois cliques. Alternativamente, execute `Iniciar Painel Migracao.ps1` na pasta acima ou:

```powershell
# Dentro da pasta extraida do pacote, depois de executar Instalar.cmd:
& ".\.venv\Scripts\python.exe" ".\painel_migracao\app.py"
```

O pacote usa Python 3.12 ou superior, 64 bits, com Tkinter. `Instalar.cmd` cria um ambiente virtual local e instala as dependencias de `requirements.txt`. O driver ODBC do SQL Server deve ser instalado no Windows separadamente. Os caminhos padrao apontam para `motor`, `dados` e `saida` dentro da propria pasta do pacote.

## Configuracao

- Modos: completa, somente exportacao ou somente importacao; grupos executados na ordem do motor.
- Conexoes PostgreSQL e SQL Server configuraveis, incluindo portas, SSL da origem e driver do destino. Os testes de conexao executam somente SELECT.
- Filtros CSV de projetos, pendencias, contratadas (par cnpj;project-id por linha) e project_company_account; de/para do contrato por project_id e arquivos de grupos/areas.
- Flag de inativos, lotes, fetch, blocos de projetos, compressoes e fallback da importacao.
- Em **Desempenho**, Analises, Procedimentos, Colaboradores e Riscos aceitam de 1 a 4 consultas em paralelo (padrao: 1). Acima de 1, use projetos por bloco maior que zero. As consultas de cada exportador compartilham o mesmo snapshot de leitura e escrevem um unico Parquet. Comece com 2 e compare a vazao media no log antes de aumentar.
- Company IDs separados por virgula ou espaco. O campo CNPJ(s) aceita uma lista separada por virgula, ponto e virgula ou espaco, com ou sem mascara. Ele nao substitui os Company IDs. Para criticas, marque a opcao; uma chamada da procedure por CNPJ ocorre ao final de todas as importacoes.
- Perfis JSON nao armazenam senhas. Digite-as novamente ao abrir um perfil.

## Execucao e seguranca

A configuracao fica bloqueada enquanto uma execucao esta ativa. A tabela mostra inicio, duracao, status e registros de cada etapa. A contagem precedida de `~` e parcial; a quantidade final de exportacao e lida dos metadados do Parquet. Na importacao, a quantidade corresponde as insercoes informadas nos logs, antes das deduplicacoes pos-importacao do motor.

Os nove exportadores aplicam uma subtracao fixa de 3 horas aos campos de data e hora antes da escrita. Campos somente de data, valores nulos e horarios sem data sao preservados. Nao ha ajuste adicional na importacao.

Na exportacao de analises, `documento_data_validade` preenchido recebe menos 1 dia, mantendo o horario. Valores nulos sao preservados; nao se aplica a subtracao de 3 horas a esse campo.

As entregas `JUSTIFICATIVA` das analises vem de todos os registros de `pendency_comment` da pendencia com `deleted = false`, mesmo quando ha arquivos. Identificador, texto e postagem usam `id`, `message` e `created_at`. Para o autor, busca-se `account.name = pendency_comment.author` e exporta-se o `account.id` como texto de um operador vinculado a contratante ou a contratada do projeto. Em caso de homonimos, prefere-se o e-mail do comentario e depois o menor ID da conta. Se nao houver correspondencia, usa-se `migracao@bernhoeft.com.br`.

Os campos `entrega_data_baixa` e `entrega_autor_baixa_identificador` ficam nulos para entregas nao analisadas. Arquivos `PENDING`, `APPROVED` ou `REJECTED` usam a data da ultima mudanca de revisao ativa para um desses status e buscam o autor pelo `editor_account_current_email`. Quando encontrado, o autor e o menor `account.id` vinculado, como texto; sem operador, usa-se `migracao@bernhoeft.com.br`. Sem log, a data vem de `document.updated_at` e o autor usa esse mesmo e-mail. Se `document_review` estiver vazio, ambos os campos ficam nulos.

Para justificativas, vale a primeira mudanca ativa para Em aberto, Concluido, Nao se aplica ou Pre-reprovado estritamente posterior ao comentario, sem distinguir contratante e fornecedor. Sem esse historico, apenas e-mails que contem `@bernhoeft` ou `@bexup` (sem distinguir maiusculas) tem baixa automatica em `pendency_comment.created_at` mais um minuto. Nos dois casos de baixa, busca-se o operador vinculado pelo `pendency_comment.email` e exporta-se o menor `account.id` como texto, ou `migracao@bernhoeft.com.br` se nao for encontrado. Outros comentarios ficam sem baixa.

As listas de operadores sao agrupadas por bloco. As datas de postagem e baixa recebem o ajuste de menos 3 horas na exportacao, sem novo ajuste na importacao. O destino precisa conter as duas colunas de baixa; a importacao interrompe se uma coluna preenchida nao existir.

Na exportacao de procedimentos, respostas ativas `OK`, `INVALID` e `NOT_APPLICABLE` do checklist da pendencia sao preservadas. Se nao houver nenhuma dessas respostas, o item principal recebe a resposta negativa e os demais recebem `N/A`. Sem entrega, o principal informa que o documento nao foi apresentado; com arquivo ou justificativa, confirma o recebimento e informa que nao e uma reprovacao e que a analise aguardara a equipe Bernhoeft. Os textos completos ficam no SQL do exportador. O principal segue a ordem 1; se nao houver ordem 1, usa o menor ID ativo de `system_checklist`. A regra nao altera o status da analise nem cria itens inexistentes em `system_checklist`.

Cada exportacao usa uma pasta nova em `output/execucoes/DATA_HORA/company_ID`. Nao sobrescreve Parquets de execucoes anteriores. Para somente importar, selecione a pasta que contem os Parquets; para varias empresas, selecione a pasta-pai das pastas `company_ID`.

Em **Filtros > Importacao | contratada + contrato**, selecione um CSV de duas colunas: `contratada_identificador;contrato_numero`, com ou sem cabecalho. Cada linha e um par: so entra um registro cujo par completo esteja no CSV. O filtro usa os valores finais do Parquet, nao altera os arquivos e nao se aplica a Operadores nem a Blacklist. O equivalente na linha de comando e `--import-contract-data`. A limpeza geral e a remocao global de duplicados apos a carga ficam desativadas na importacao filtrada.

A limpeza e desmarcada por padrao. Quando desmarcada, os CNPJs nao sao passados ao importador, pois o motor interpreta a lista como solicitacao de limpeza. Os CNPJs continuam disponiveis para a procedure de criticas. Quando marcada, a limpeza exige confirmacao e ocorre uma vez por grupo, no primeiro Company ID da lista. Se houver CNPJs, a limpeza inicial fica limitada a eles.

O campo opcional **CNPJ de consolidacao** envia os CNPJs de origem informados para um unico CNPJ final. Apos a carga, o motor consolida os registros remanescentes e remove copias identicas no destino, preservando os de status 3. Com essa opcao, as criticas sao executadas apenas para o CNPJ final. Consulte [o guia de uso](../LEIA-ME.md) para as regras de consolidacao e de inclusao opcional de riscos por planilha.

Cancelar interrompe o processo ativo; dados ja gravados nao sao revertidos. Durante a procedure de criticas, o cancelamento solicita o cancelamento da consulta e faz rollback se ainda nao houve commit. Nunca feche a aplicacao antes da finalizacao do cancelamento.

Os comandos de subprocessos precisam fornecer senhas ao motor existente, mas o painel nao os grava nos perfis ou relatorios. Os logs detalhados dos scripts continuam sendo arquivos locais com os retornos do motor; trate-os como dados confidenciais.

## Relatorios

Cada execucao gera `relatorio.html` e `execucao.json`, inclusive em caso de erro ou cancelamento. O HTML lista as etapas, duracoes, Parquets efetivamente gerados, registros, tamanhos e links para logs e criticas. Os totais finais de importacao incluem linhas lidas, preparadas, inseridas e com falhas, extraidos do resumo do proprio motor. Etapas com fallback que terminem com registros rejeitados ficam marcadas como `Com falhas`. As criticas geram `criticas.html` para um unico CNPJ ou um `criticas_<cnpj>.html` para cada CNPJ da lista.

O modo Simulacao valida filtros e monta as etapas sem iniciar os exportadores, o importador ou a procedure. Nao confirma conectividade ou conteudo real dos bancos.

Para selecao de um grupo, o importador original foi ajustado para validar a existencia apenas dos Parquets selecionados por `--only`. Seus atributos ODBC passaram a ser escapados para aceitar senhas com `;` e `}`. Os SQLs e regras de importacao nao foram alterados.
