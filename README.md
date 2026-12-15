# bcb-pix-data-pipeline

[🇺🇸 English](README.en.md) | 🇧🇷 Português

Pipeline de dados diário para os dados abertos do Banco Central do Brasil (Selic, IPCA, dólar/real e estatísticas do PIX), construído no Databricks com arquitetura medalhão.

> Status: em desenvolvimento. A ingestão das séries do SGS está pronta; o pipeline no Databricks, a ingestão do PIX e o dashboard são os próximos passos.

## Arquitetura

```
APIs do BCB (SGS, Olinda PIX)
   │  Ingestor em Python no Docker, agendado pelo GitHub Actions
   ▼
Volume do Unity Catalog (JSON Lines brutos + estado do watermark)
   │  Lakeflow Job → Spark Declarative Pipeline
   ▼
bronze  (Auto Loader, dados brutos + colunas de linhagem)
silver  (tipada, deduplicada, expectativas de qualidade de dados)
gold    (juro real, câmbio, PIX por mês e estado)
   │
   ▼
Dashboard AI/BI
```

### Por que a ingestão roda fora do Databricks
A Free Edition restringe o tráfego de saída a uma lista de domínios confiáveis, então foi preciso testar. Em dezembro de 2026, um notebook serverless da Free Edition acessou sem problemas a API do SGS (`api.bcb.gov.br`) e o serviço Olinda do PIX (`olinda.bcb.gov.br`), ambos com HTTP 200. **A rede, portanto, não é o motivo.** O teste está em `infra/` e pode ser repetido.

A ingestão fica fora do Databricks por escolha de projeto:
- **Camada bruta desacoplada da computação.** Os arquivos brutos no Volume podem ser reprocessados a qualquer momento sem chamar a API novamente, e a ingestão não consome a cota serverless da Free Edition.
- **Ingestão testável e portátil.** É um pacote Python com testes, empacotado em Docker, que roda igual na máquina local, no CI e no agendador.
- **CI/CD de ponta a ponta.** O agendamento e a entrega passam pelo GitHub Actions, em vez de ficarem presos ao workspace.

O custo dessa escolha é ter mais peças (contêiner, workflow e um token do Databricks guardado no GitHub) do que um job dentro do workspace.

### Decisões de projeto
- **Incremental com watermark.** Cada série guarda a data da última observação. A cada execução, uma janela de 10 dias é relida, pois o BCB revisa valores recentes; a deduplicação acontece na silver.
- **Limites da API tratados no cliente.** O SGS rejeita intervalos maiores que 10 anos, então cargas históricas são divididas em janelas. Novas tentativas com backoff exponencial cobrem os frequentes erros 5xx e timeouts da API. Um 404 significa "sem observações no intervalo".
- **Bruto primeiro.** Os valores são gravados como strings, exatamente como a API os retorna, mais colunas de linhagem (`_ingested_at`, `_request_start`, `_request_end`, `_source`). A tipagem acontece na silver.
- **Estado salvo por último.** O arquivo de watermark só é escrito depois que todos os arquivos de dados foram gravados, então uma execução que falhou pode ser repetida com segurança.
- **Pipeline em Python (PySpark), não SQL.** A lógica de transformação vive em funções puras (`pipelines/bcb_medallion/utilities/logic.py`), testadas com Spark local no CI; os arquivos de `transformations/` só declaram tabelas. SQL seria mais enxuto para expectations e AUTO CDC, mas deixaria a lógica (janelas do IPCA 12m, volatilidade) sem teste fora do Databricks.
- **Expectations com política explícita.** Série desconhecida e data inválida **falham** o pipeline (indicam erro de configuração ou mudança de formato da API); valor não numérico é **descartado** e contado no event log, para que uma observação ruim não pare as demais séries. Não há checagem de faixa: o IPCA mensal pode ser negativo.
- **Silver com AUTO CDC (SCD tipo 1).** Chave (`series_code`, `obs_date`), sequenciado por `_ingested_at`: a releitura da janela de lookback e as revisões do BCB sobrescrevem o valor antigo.
- **Gold.** IPCA 12m = `exp(Σ ln(1+m/100)) − 1`, só com 12 meses consecutivos. Juro real ex-post = (1 + Selic meta no último dia do mês) / (1 + IPCA 12m) − 1 (usar o fim do mês esconde variações dentro do mês). Volatilidade do USD/BRL = desvio padrão dos retornos logarítmicos diários, também anualizada (×√252).

## Séries

| Código SGS | Nome | Frequência |
|---|---|---|
| 432 | Meta da taxa Selic (% a.a.) | diária |
| 433 | IPCA (variação % mensal) | mensal |
| 1 | Dólar PTAX, venda (USD/BRL) | diária |

## Execução local

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e '.[dev]'
pytest
bcb-ingest sgs --target local --root ./landing
```

Com Docker:

```bash
docker build -t bcb-ingest .
docker run --rm -v "$PWD/landing:/data" bcb-ingest
```

## Ingestão agendada

O `.github/workflows/ingest.yml` roda em dias úteis às 22:00 UTC. Ele precisa, em um ambiente do GitHub chamado `prod`:
- secrets `DATABRICKS_HOST` e `DATABRICKS_TOKEN`
- variável `BCB_LANDING_VOLUME`, por exemplo `/Volumes/bcb/landing/raw`

## Dashboard

AI/BI dashboard versionado em `dashboards/bcb_overview.lvdash.json` e implantado pelo bundle, com três
páginas: juros, inflação e câmbio; PIX por estado (filtro PF/PJ, per capita); e qualidade e frescor
(violações de cada expectation, lidas do event log publicado em `gold.pipeline_event_log`, e última
atualização por série). Edições feitas na interface precisam ser exportadas de volta para o arquivo,
senão o próximo deploy as recusa ou sobrescreve.

## Fonte dos dados
Banco Central do Brasil, [Portal de Dados Abertos](https://dadosabertos.bcb.gov.br). Dados públicos.
