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
O Databricks Free Edition só permite tráfego de saída para uma lista fechada de domínios confiáveis, então chamar as APIs do BCB a partir de um notebook não é garantido. Rodar o ingestor em um contêiner no GitHub Actions também mantém a ingestão desacoplada da computação: os arquivos brutos no Volume podem ser reprocessados a qualquer momento sem chamar a API novamente.

### Decisões de projeto
- **Incremental com watermark.** Cada série guarda a data da última observação. A cada execução, uma janela de 10 dias é relida, pois o BCB revisa valores recentes; a deduplicação acontece na silver.
- **Limites da API tratados no cliente.** O SGS rejeita intervalos maiores que 10 anos, então cargas históricas são divididas em janelas. Novas tentativas com backoff exponencial cobrem os frequentes erros 5xx e timeouts da API. Um 404 significa "sem observações no intervalo".
- **Bruto primeiro.** Os valores são gravados como strings, exatamente como a API os retorna, mais colunas de linhagem (`_ingested_at`, `_request_start`, `_request_end`, `_source`). A tipagem acontece na silver.
- **Estado salvo por último.** O arquivo de watermark só é escrito depois que todos os arquivos de dados foram gravados, então uma execução que falhou pode ser repetida com segurança.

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

## Fonte dos dados
Banco Central do Brasil, [Portal de Dados Abertos](https://dadosabertos.bcb.gov.br). Dados públicos.
