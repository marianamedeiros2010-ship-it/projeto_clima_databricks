# Clima urbano no Databricks

Projeto de engenharia de dados que consulta o histórico meteorológico de cinco cidades brasileiras, preserva as respostas originais e publica indicadores mensais em Delta Lake usando arquitetura medalhão.

## Pergunta de negócio

Como variam, por cidade e região, a temperatura máxima, a precipitação e a frequência de dias quentes ao longo do ano? Neste projeto, um dia quente é uma observação cidade-dia cuja máxima diária é igual ou superior a 35 °C. Esse limiar é uma regra analítica do projeto, não um alerta oficial de saúde.

## Fonte e escopo

A fonte é a [API Historical Weather Archive da Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api), endpoint `https://archive-api.open-meteo.com/v1/archive`, consultada para São Paulo, Rio de Janeiro, Brasília, Recife e Porto Alegre. O endpoint público não exige chave para este uso educacional não comercial. Os dados são de reanálise e podem divergir de medições de estações específicas; atribuição conforme CC BY 4.0.

O padrão da entrega é o ano de 2025: cinco cidades × 365 dias = 1.825 chaves cidade-dia esperadas. A primeira carga de referência deve gerar cinco JSONs/arquivos na Landing e cinco linhas de resposta na Bronze, cada uma contendo 365 observações. O notebook Bronze compara, por cidade, as datas esperadas/recebidas, comprimentos de `time`, `temperature_2m_max`, `temperature_2m_min`, `precipitation_sum` e `weather_code`, e informa arquivos e cidade-dias gravados. O recorte é validado como ISO estrito e deve ficar dentro do ano escolhido.

## Catálogo, camadas e tabelas

O padrão do Bundle é um catálogo próprio chamado `clima_urbano`. Ele deve ser provisionado no Unity Catalog antes do Job, por uma identidade que tenha privilégio `CREATE CATALOG`. O script [provision_catalog.sql](provision_catalog.sql) cria o catálogo, os schemas e o volume. Se a conta tiver outro nome ou restrições de permissão, ajuste o SQL e use `--var catalog=<nome>`.

- `<catalog>.bronze.landing`: volume com respostas JSON organizadas por fonte, ano e cidade.
- `<catalog>.bronze.weather_raw_<ano>`: uma tabela Delta ingerida por Auto Loader para cada fatia anual; checkpoint e schema location também são separados por ano. `_source_file` identifica o arquivo.
- `<catalog>.silver.weather_daily`: uma linha por cidade e data, chave natural `record_key` e versão persistida `fetched_at` (UTC, capturada na resposta da API).
- `<catalog>.silver.weather_quarantine`: linhas reprovadas, motivo(s) em `quality_reason` e instante `quality_failure_at`.
- `<catalog>.silver.silver_quality_audit`: uma linha por execução com contagens de expansão, escopo, repetições, avaliação por regra, quarentena e linhas válidas.
- `<catalog>.gold.monthly_city_summary`: resumo mensal por cidade.
- `<catalog>.gold.extreme_days_by_region`: contagem de cidade-dias quentes e proporção por região e mês. As regiões representam somente as cidades desta amostra, não todas as cidades/regiões brasileiras.

A Silver contabiliza linhas expandidas, datas nulas, datas válidas fora do escopo, linhas do ano selecionado, repetições antes da deduplicação, avaliadas, válidas e em quarentena; também mostra violações por regra (incluindo datas nulas) e persiste cada execução em `silver_quality_audit`. Datas nulas ficam fora do filtro de ano e entram na qualidade/quarentena; datas válidas de outro ano são contadas como fora do escopo; somente datas válidas do ano selecionado seguem para o `MERGE`. As regras obrigam cidade/data, temperaturas não nulas e entre -90 °C e 70 °C, temperatura mínima menor ou igual à máxima e precipitação não negativa. Os limites térmicos são limites de plausibilidade amplos para identificar problemas de unidade/dado, não limites climatológicos locais; o perfil das observações reais deve ser apresentado antes de estreitá-los. Precipitação nula é permitida, preservada como `NULL` e não convertida para zero; agregações SQL ignoram valores nulos. A quarentena guarda o motivo por regra e bloqueia a publicação da Silver enquanto houver linha inválida.

## Versão, MERGE e replay

`fetched_at` registra o instante UTC da coleta no JSON Bronze e é persistido na Silver como versão do dado recebido. A Silver deduplica por `record_key`, priorizando a captura mais recente, e executa `MERGE` com a condição `s.fetched_at > t.fetched_at`. Uma captura mais recente pode atualizar uma chave; a mesma captura não pode sobrescrever sua versão nem inserir duplicatas.

Para comprovar o replay sem alterações, execute a Silver novamente com a mesma tabela Bronze/ano e os mesmos arquivos. A saída `SILVER_MERGE` e `DESCRIBE HISTORY <catalog>.silver.weather_daily` devem apresentar `numTargetRowsInserted=0`, `numTargetRowsUpdated=0` e `numTargetRowsDeleted=0` no MERGE do replay. Guarde os valores reais do `operationMetrics` do workspace na evidência da entrega; eles não são presumidos neste repositório.

## Gold e reconciliação

As duas Gold são reconstruídas para o mesmo ano passado ao Job. `monthly_city_summary` resume dias observados, temperaturas e precipitação por cidade/mês; `extreme_days_by_region` resume observações cidade-dia e dias acima do limiar por região/mês. O arquivo [validation.sql](validation.sql) verifica a unicidade da Silver e reconcilia dias, precipitação e dias quentes por cidade/mês; também compara totais de cidade-dia e dias quentes por região/mês. Totais de precipitação são arredondados a duas casas nas duas pontas antes da comparação. SQL usa `clima_urbano` e 2025 como padrão: substitua ambos se o Bundle foi executado com outros parâmetros.

## Pré-requisitos e implantação

1. Workspace Databricks com Unity Catalog, capacidade/permissão de criar o catálogo, schemas e volume e suporte a Auto Loader e Delta Lake.
2. Databricks CLI instalado e autenticado localmente; Python 3.10+ e dependências de teste em `requirements-dev.txt`.
3. Crie o catálogo com `provision_catalog.sql` (uma vez). Não coloque tokens ou credenciais no repositório.

```bash
databricks auth login --host https://<seu-workspace>
databricks bundle validate --target dev
databricks bundle deploy --target dev
databricks bundle run --target dev clima_urbano_pipeline
```

Os parâmetros do Bundle incluem catálogo, fatia/ano e datas opcionais. O Job passa `catalog`, `year`, `start_date` e `end_date` para Bronze; Silver e Gold recebem a mesma fatia anual. Para o recorte completo de 2025:

```bash
databricks bundle deploy --target dev --var="catalog=clima_urbano" --var="year=2025" --var="start_date=" --var="end_date="
databricks bundle run --target dev clima_urbano_pipeline
```

A validação estática local pode ser executada com `python -m pip install -r requirements-dev.txt && pytest -q`. `databricks bundle validate`, implantação, execução integrada do Job e captura do grafo de tarefas dependem do workspace da autora e não são simulados por estes testes.

## Evidências de execução a registrar no workspace

A tentativa de validar esta versão foi bloqueada porque a CLI Databricks não tem credenciais padrão configuradas; `databricks bundle validate --target dev` terminou com erro de autenticação. O conector MCP também não completou a autenticação do workspace. Assim, nenhuma implantação/execução real foi realizada nesta sessão e nenhum ID, print, placar observado, métrica de replay ou resultado Gold é afirmado como comprovado. O arquivo `validation.sql` contém as consultas para colher os resultados reais depois da autenticação.

Após concluir o login OAuth da CLI (`databricks auth login --host https://<seu-workspace>`) ou a autorização válida do conector MCP, validar o Bundle, implantar e executar o Job, documente no README (ou em `evidence/` sem expor segredos):

- ID do Job e IDs dos runs completo e replay;
- captura do grafo `bronze_ingest → silver_transform → gold_aggregations` com as três tarefas verdes;
- totais por cidade da extração (datas esperadas, datas recebidas, vetores, arquivos e cidade-dias gravados);
- contagens de Bronze, Silver (expandidas, datas nulas, fora de escopo, repetidas, quarentena e válidas) e regras de qualidade;
- métricas do MERGE do replay provando zero inserções/atualizações/exclusões;
- resultados das reconciliações Silver–Gold e confirmação de vínculo do Git Folder ao repositório.

Não registre um resultado como comprovado até obtê-lo na conta real. Mantenha credenciais do Databricks somente no ambiente local/perfil do CLI. A API Open-Meteo usada aqui não requer chave.

## Referências

- [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)
- [Open-Meteo Terms & Privacy](https://open-meteo.com/en/terms)
- [Databricks Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/)
- [Databricks MERGE](https://docs.databricks.com/aws/en/delta/merge)
- [Databricks Asset Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
