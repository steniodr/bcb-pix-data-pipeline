# bcb-pix-data-pipeline

[🇺🇸 English](README.en.md) | 🇧🇷 Português

Pipeline de dados diário sobre os dados abertos do Banco Central do Brasil (Selic, IPCA, dólar e PIX), com população por estado do IBGE, construído no **Databricks Free Edition**: ingestão incremental, arquitetura medalhão, qualidade de dados, orquestração, CI/CD, infraestrutura como código e um dashboard para público leigo.

> Status: ingestão, pipeline medalhão, job, deploy e dashboard estão prontos e conferidos em prod.

## Arquitetura

```mermaid
flowchart LR
    subgraph fontes[Fontes públicas]
        SGS[BCB SGS<br/>Selic, IPCA, PTAX]
        PIX[BCB Olinda<br/>PIX por município]
        IBGE[IBGE<br/>população por UF]
    end
    ING[Ingestor Python em Docker<br/>GitHub Actions]
    VOL[(Volume do Unity Catalog<br/>JSON Lines + watermark)]
    subgraph dbx[Databricks: Lakeflow Job + Spark Declarative Pipeline]
        B[bronze<br/>Auto Loader] --> S[silver<br/>tipada, sem duplicatas,<br/>expectations] --> G[gold<br/>indicadores]
        EL[event log]
    end
    DASH[Dashboard AI/BI]
    SGS --> ING
    PIX --> ING
    IBGE --> ING
    ING --> VOL --> B
    G --> DASH
    EL --> DASH
```

## O que foi construído, fase a fase

| Fase | Entrega |
|---|---|
| **0. Verificação das APIs** | Ingestor do SGS com watermark, janelas de 10 anos, novas tentativas e testes, conferido contra a API real. Respostas reais viraram fixtures. |
| **1. Workspace** | CLI configurado, teste de rede em serverless, catálogo, schemas e volume em SQL idempotente, credenciais guardadas em secrets do GitHub. |
| **2. Ingestão agendada** | Workflow do GitHub Actions que grava no Volume. Carga histórica completa e, depois, só a janela recente, sem duplicar. |
| **3. Pipeline medalhão** | bronze, silver e gold em PySpark. AUTO CDC para as revisões do BCB, expectations e lógica testada com Spark local. |
| **4. Bundle, job e CD** | Databricks Asset Bundle com targets `dev` e `prod`, job disparado pela chegada de arquivo, e-mail em caso de falha, validação no CI e deploy no merge. |
| **5. PIX** | Ingestão mensal da API Olinda por município desde nov/2020, gold por estado e per capita com a população do IBGE. |
| **6. Dashboard e publicação** | Dashboard AI/BI versionado no bundle, filtro por PF/PJ e painel de qualidade e frescor. |

O acompanhamento detalhado, com o que foi e o que não foi verificado, está em [docs/ROADMAP.md](docs/ROADMAP.md).

## Dashboard

Definido em `dashboards/bcb_overview.lvdash.json` e implantado pelo bundle.

| Página | O que responde |
|---|---|
| **Juros, inflação e dólar** | Quanto estão a Selic, o IPCA, o juro real e o dólar; o que mudou em 1 e em 5 anos; a evolução nos últimos 10 anos. |
| **PIX no Brasil** | Quanto se movimenta, quem paga (pessoas x empresas), de onde sai o dinheiro, mapa por estado, maiores altas e quedas. Menus de mês e de PF/PJ. |
| **Qualidade e frescor** | Quão atual está cada dado, quantos registros foram verificados e descartados, e o resultado de cada regra em linguagem simples. |

### Juros, inflação e dólar
![Selic, IPCA, juro real e dólar, com a comparação de 1 e 5 anos atrás](docs/images/economia-1.png)
![Juros x inflação, juro real por ano e dólar nos últimos 10 anos](docs/images/economia-2.png)

### PIX no Brasil
![Menus de mês e PF/PJ, números do mês e participação de pessoas, empresas e regiões](docs/images/pix-1.png)
![Valor movimentado mês a mês, mapa por estado e os 10 primeiros em valor por habitante](docs/images/pix-2.png)
![Maiores altas e quedas no mês e tabela por estado](docs/images/pix-3.png)

### Qualidade e frescor
![Última atualização, registros verificados e descartados, atualização de cada dado e regras verificadas](docs/images/qualidade.png)

Edições feitas na interface precisam ser copiadas de volta para o arquivo, senão o próximo deploy as sobrescreve ou é recusado.

## Dados

| Fonte | Conteúdo | Frequência |
|---|---|---|
| BCB SGS 432 | Meta da taxa Selic (% a.a.) | diária |
| BCB SGS 433 | IPCA (variação % mensal) | mensal |
| BCB SGS 1 | Dólar PTAX, venda (USD/BRL) | diária |
| BCB Olinda, `TransacoesPixPorMunicipio` | Valor e quantidade de PIX por município, PF e PJ | mensal |
| IBGE, tabelas 6579 e 4709 | População por UF (estimativas e Censo 2022) | anual |

Principais tabelas gold: `selic_daily`, `ipca_12m`, `real_interest_monthly`, `usdbrl_monthly`, `pix_state_monthly`, `pix_state_payer_monthly` e `series_freshness`.

## Qualidade de dados

Cada regra tem uma consequência explícita. **Problema de estrutura interrompe a atualização** (chave ilegível ou série desconhecida indicam erro de configuração ou mudança na API). **Linha isolada ruim é descartada** e contada, para não parar o restante.

| Dados | Interrompe | Descarta |
|---|---|---|
| Séries SGS | série desconhecida, data inválida | valor não numérico |
| PIX | mês inválido, município sem código | valor ou quantidade negativos ou ausentes |
| População | UF ou ano ilegíveis | população não positiva |

O resultado vem do event log do pipeline, publicado em `gold.pipeline_event_log`. Não há checagem de faixa nas séries: o IPCA mensal pode ser negativo.

## Decisões de projeto

### Por que a ingestão roda fora do Databricks
A Free Edition restringe o tráfego de saída a uma lista de domínios confiáveis, então foi preciso testar. Em dezembro de 2026, um notebook serverless acessou a API do SGS (`api.bcb.gov.br`) e o serviço Olinda (`olinda.bcb.gov.br`), ambos com HTTP 200. **A rede, portanto, não é o motivo.** O teste está em `infra/network_test.py`.

A ingestão fica fora por escolha:
- **Camada bruta desacoplada da computação.** Os arquivos no Volume podem ser reprocessados sem chamar a API de novo, e a ingestão não consome a cota serverless.
- **Ingestão testável e portátil.** Um pacote Python com testes, em Docker, que roda igual na máquina local, no CI e no agendador.
- **CI/CD de ponta a ponta** pelo GitHub Actions.

O custo é ter mais peças (contêiner, workflow e um token do Databricks no GitHub) do que um job dentro do workspace.

### Ingestão
- **Incremental com watermark.** O SGS relê 10 dias e o PIX, 2 meses, porque valores recentes podem ser revisados; a deduplicação fica na silver.
- **Limites das APIs tratados no cliente.** O SGS rejeita intervalos acima de 10 anos (a carga histórica é dividida) e responde 404 quando não há dados. Na Olinda, a paginação com `$skip` retorna erro, então busca-se um mês por requisição.
- **Bruto primeiro.** Valores gravados como strings, com colunas de linhagem. A tipagem acontece na silver.
- **Watermark salvo por último**, então uma execução que falhou pode ser repetida com segurança.

### Transformação
- **PySpark em vez de SQL.** A lógica vive em funções puras (`pipelines/bcb_medallion/utilities/logic.py`), testadas com Spark local no CI; os arquivos de `transformations/` só declaram tabelas.
- **AUTO CDC (SCD tipo 1)** na silver: a revisão mais recente sobrescreve o valor antigo.
- **PIX pelo lado pagador.** Somar pagador e recebedor contaria cada transação duas vezes. A linha sem município (`N/D`), com bilhões em valor, vira um balde "não informado" em vez de ser descartada.
- **Linha `Total` materializada** ao lado de PF e PJ, porque crescimento percentual não se soma.
- **Indicadores.** IPCA 12m = `exp(Σ ln(1+m/100)) − 1`, só com 12 meses consecutivos. Juro real ex-post = (1 + Selic no fim do mês) / (1 + IPCA 12m) − 1. Volatilidade do dólar = desvio padrão dos retornos logarítmicos diários, anualizada (×√252), sem o retorno da troca de moeda em julho/1994.

## Limites da Free Edition e como o desenho lida com eles

| Limite | Resposta do desenho |
|---|---|
| Saída de rede restrita a domínios confiáveis | Ingestão fora do Databricks (ver acima) |
| Só serverless | Pipeline e job serverless, sem configuração de cluster |
| Um SQL warehouse 2X-Small | Indicadores pré-calculados na gold; o dashboard faz consultas leves |
| Um pipeline ativo por tipo | Um único pipeline para SGS, PIX e IBGE |
| Até 5 tarefas simultâneas | Job de uma tarefa, sem execuções concorrentes |

## Como rodar

### Localmente
Requer Python 3.11+. Os testes de transformação exigem também Java 17+.

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e '.[dev,spark]'
ruff check . && ruff format --check . && pytest
bcb-ingest sgs  --target local --root ./landing
bcb-ingest pix  --target local --root ./landing     # a primeira carga leva vários minutos
bcb-ingest ibge --target local --root ./landing
```

No Windows, se o Spark não encontrar o Python, aponte `PYSPARK_PYTHON` para o `python.exe` do venv.

Com Docker:

```bash
docker build -t bcb-ingest .
docker run --rm -v "$PWD/landing:/data" bcb-ingest
```

### No Databricks
1. Autentique o CLI: `databricks auth login`.
2. Execute `infra/setup.sql` (prod) ou `infra/setup_dev.sql` (dev) no SQL Editor.
3. Envie os dados ao Volume com os três comandos acima, usando `--target volume --root /Volumes/bcb_dev/landing/raw`.
4. Informe o e-mail de alerta na variável de ambiente `BUNDLE_VAR_alert_email`.
5. Implante e execute:

```bash
databricks bundle deploy -t dev
databricks bundle run -t dev bcb_medallion
```

## CI/CD e agendamento

| Workflow | Quando | O que faz |
|---|---|---|
| `ci.yml` | PR e push em `main` | lint, testes, `bundle validate` (dev e prod), build da imagem |
| `deploy.yml` | push em `main` | `bundle deploy -t prod` |
| `ingest.yml` | 00:00 de Brasília (03:00 UTC), de terça a sábado | grava SGS, PIX e IBGE no Volume; o job dispara com a chegada dos arquivos do SGS |

Os workflows usam o ambiente `bcb-ingest-github` do GitHub, com os secrets `DATABRICKS_HOST`, `DATABRICKS_TOKEN` e `ALERT_EMAIL` e a variável `BCB_LANDING_VOLUME`.

## Próximos passos
- Segunda versão: estatísticas de fraude no PIX (`EstatisticasFraudesPix`).

## Licença
MIT. Veja [LICENSE](LICENSE).

## Fontes
Banco Central do Brasil, [Portal de Dados Abertos](https://dadosabertos.bcb.gov.br), e IBGE, [API de agregados](https://servicodados.ibge.gov.br/api/docs/agregados). Dados públicos.
