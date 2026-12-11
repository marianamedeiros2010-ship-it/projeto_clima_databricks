# Clima urbano no Databricks

Projeto final de engenharia de dados: coleta dados meteorológicos históricos de cinco cidades brasileiras, organiza-os em arquitetura medalhão e gera tabelas analíticas em Delta Lake.

## Pergunta de negócio

Como variam, por cidade e região, a temperatura máxima, a precipitação e a frequência de dias quentes ao longo do ano? Para este projeto, um dia quente é uma observação cidade-dia cuja máxima diária é igual ou superior a 35 °C. Esse limite é uma regra analítica do projeto, não um alerta oficial de saúde.

## Fonte e escopo

A fonte é a [API Historical Weather Archive da Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api), usando o endpoint `https://archive-api.open-meteo.com/v1/archive`. O exemplo usa São Paulo, Rio de Janeiro, Brasília, Recife e Porto Alegre. Não exige chave para uso educacional não comercial. A documentação lista máximas e mínimas diárias, precipitação e código meteorológico entre os campos disponíveis. Os resultados são dados de reanálise e podem divergir de medições de uma estação específica.

A API gratuita é para uso não comercial. Os termos publicados limitam o uso a menos de 10.000 chamadas por dia, 5.000 por hora e 600 por minuto. O projeto faz cinco chamadas por execução. Para uso comercial, consulte o plano apropriado da Open-Meteo. A atribuição dos dados segue a licença CC BY 4.0.

## Camadas e tabelas

- `weather_bronze.landing`: respostas JSON originais, organizadas por fonte, ano e cidade.
- `weather_bronze.weather_raw`: ingestão dos arquivos do volume com Auto Loader; inclui campos de auditoria `_ingested_at` e `_source_file`.
- `weather_silver.weather_daily`: uma linha por cidade e data, colunas tipadas, chave natural `record_key` e atualização idempotente com `MERGE`.
- `weather_silver.weather_quarantine`: registros que falham nas regras de qualidade.
- `weather_gold.monthly_city_summary`: indicadores mensais por cidade.
- `weather_gold.extreme_days_by_region`: contagem e proporção de dias quentes por região e mês.

A Silver aplica três regras: cidade e data precisam existir; temperaturas devem estar entre -90 °C e 70 °C e mínima não pode exceder máxima; precipitação não pode ser negativa. Dados reprovados são registrados em quarentena e interrompem a execução, evitando publicar uma camada Silver incompleta.

## Pré-requisitos

1. Workspace Databricks com Unity Catalog, permissão para criar catálogo/esquemas/volumes e suporte a Auto Loader e Delta Lake.
2. Python 3.10 ou superior para ferramentas locais.
3. Databricks CLI instalado e autenticado no workspace.
4. Catálogo existente para o alvo do Bundle. O exemplo usa `main`; altere `catalog` se necessário.

O ambiente Databricks Free Edition pode não oferecer todos os recursos de compute, jobs ou catálogo necessários. Confirme as permissões do workspace antes de executar o bundle. A execução não foi feita na conta Databricks da aluna.

## Instalação e execução

Configure o perfil do CLI para seu workspace e valide o projeto:

```bash
databricks auth login --host https://<seu-workspace>
databricks bundle validate --target dev
databricks bundle deploy --target dev
databricks bundle run --target dev clima_urbano_pipeline
```

Para escolher outro catálogo ou ano:

```bash
databricks bundle deploy --target dev --var="catalog=main" --var="year=2025"
databricks bundle run --target dev clima_urbano_pipeline
```

Para consultar um intervalo parcial, altere os parâmetros `start_date` e `end_date` no job. Ao passá-los vazios, a Bronze consulta o ano completo. O notebook cria `weather_bronze`, `weather_silver` e `weather_gold`, além do volume `weather_bronze.landing`.

O job tem três etapas em sequência: Bronze chama a API e ingere JSON; Silver normaliza e valida os dados; Gold recria as tabelas de indicadores a partir de todos os anos presentes na Silver (o parâmetro `year` não filtra a Gold). Ajuste o escopo e os parâmetros no Databricks antes de ativar qualquer execução recorrente.

## Verificação dos resultados

```sql
SELECT * FROM main.weather_silver.weather_daily ORDER BY weather_date, city_id;
SELECT * FROM main.weather_gold.monthly_city_summary ORDER BY month_start, city_id;
SELECT * FROM main.weather_gold.extreme_days_by_region ORDER BY month_start, region;
SELECT COUNT(*) FROM main.weather_silver.weather_quarantine;
```

Compare o número de dias e as cidades retornadas pela API com `weather_daily`. O endpoint pode não disponibilizar imediatamente os dias mais recentes; este exemplo usa 2025 como período histórico completo.

## Segurança e versionamento

Não coloque token, segredo ou credencial no código ou no Git. Esta API não precisa de chave para o uso de estudo descrito. Mantenha `.databrickscfg`, tokens locais e outros arquivos de autenticação fora do repositório. Em trabalho real com API autenticada, use Databricks secrets e leia a chave em runtime.

Versione os arquivos no GitHub e mantenha o README com os comandos de execução. Antes de submeter o projeto, valide o Bundle, execute o Job no seu workspace e confira se o repositório está público e se a branch `main` contém o projeto completo, conforme as instruções do curso.

## Referências

- [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)
- [Open-Meteo Terms & Privacy](https://open-meteo.com/en/terms)
- [Databricks Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/)
- [Databricks MERGE](https://docs.databricks.com/aws/en/delta/merge)
- [Databricks Asset Bundles: job tutorial](https://docs.databricks.com/aws/en/dev-tools/bundles/jobs-tutorial)
- [Databricks Bundle configuration examples](https://docs.databricks.com/aws/en/dev-tools/bundles/examples)
