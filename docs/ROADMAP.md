# Roadmap

Marque cada item com `[x]` quando concluído. Pare no fim de cada fase, resuma para o dono do projeto e aguarde.

## Fase 0: preparação local e verificação da API real (concluída, PR #1)
- [x] Ingestor SGS (Selic 432, IPCA 433, PTAX 1) com watermark, janelas de 10 anos, retries, testes, Dockerfile, CI
- [x] Criar venv, instalar, rodar `pytest`, `ruff`
- [x] Rodar `bcb-ingest sgs --target local --root ./landing` contra a API REAL. Conferir se o formato da
      resposta bate com os testes (campos `data`, `valor`; 404 em intervalo vazio). Salvar 2 ou 3 respostas
      reais pequenas como fixtures em `tests/fixtures/` e criar um teste que as leia. Corrigir o cliente se a API divergir.
- [ ] `docker build` e `docker run` locais (não confirmado no PR #1; o CI constrói a imagem)
- [x] Enviar para `main` e confirmar que o workflow `ci` ficou verde

## Fase 1: configuração do workspace Databricks
- [x] Instalar o Databricks CLI e fazer `databricks auth login` com um perfil (nunca commitar a configuração)
- [x] Teste de rede em um notebook serverless: `requests.get` em api.bcb.gov.br. Registrar o resultado no
      README ("Por que a ingestão roda fora do Databricks")
      (resultado: SGS e Olinda responderam 200; justificativa da arquitetura reescrita; ver `infra/network_test.py`)
- [x] Criar o catálogo `bcb` (se a Free Edition não permitir, usar o catálogo padrão do workspace e
      tornar o nome do catálogo uma variável do bundle), schemas `landing`, `bronze`, `silver`, `gold`,
      volume gerenciado `bcb.landing.raw`. Colocar isso em um arquivo SQL idempotente `infra/setup.sql`
- [x] Token de acesso pessoal (ou service principal com OAuth M2M, se disponível) salvo como secrets do
      ambiente `bcb-ingest-github` do GitHub; `BCB_LANDING_VOLUME` como variável do ambiente

## Fase 2: ingestão agendada no Volume (concluída)
- [x] Rodar o workflow `ingest` manualmente (workflow_dispatch). O backfill completo chega ao Volume
- [x] Rodar de novo: só a janela de lookback é buscada, o watermark avança, sem histórico duplicado
      (verificado no Volume; a série 432 foi carregada por uma execução anterior, 10145 linhas)
- [x] Adicionar um resumo de passo ao workflow (registros por série) usando `$GITHUB_STEP_SUMMARY`

## Fase 3: pipeline medalhão (Spark Declarative Pipelines) (concluída)
- [x] Pasta `pipelines/`, em SQL ou Python (escolher um e justificar no README)
- [x] bronze: streaming table com Auto Loader / `read_files` sobre `/Volumes/.../sgs/`, todas as colunas como
      string, mais `_metadata.file_path`
- [x] silver: observações tipadas (`obs_date DATE`, `value DECIMAL`), com chave (`series_code`, `obs_date`).
      Usar AUTO CDC (SCD tipo 1, sequenciado por `_ingested_at`) para que as revisões do BCB sobrescrevam valores antigos.
      Expectations: data válida, valor numérico, código de série conhecido (descartar ou falhar, justificar cada uma)
- [x] gold (materialized views): Selic diária, IPCA acumulado em 12 meses, juro real ex-post
      (Selic vs IPCA 12m), média mensal e volatilidade do USD/BRL
- [x] Testes unitários da lógica de transformação que rodem sem Databricks (funções puras ou uma sessão
      Spark local no CI se for barato o bastante; senão, documentar o trade-off)
      (verificado no workspace: 6 testes de transformação passaram; execução real com 10534/10145/563
      linhas na silver (séries 1/432/433), sem duplicatas na chave; gold com IPCA 12m e juro real.
      Segunda rodada (ingest + pipeline de novo): a releitura da janela de lookback não gerou
      duplicatas na silver. A sobrescrita por revisão foi provada na Fase 4 (em dev).
      Verificado depois: o CI com Java 17 roda e passa no GitHub, e as métricas das expectations
      aparecem no event log, lidas pelo dashboard)

## Fase 4: bundle, job e CD (concluída)
- [x] `databricks.yml` com o pipeline e um Lakeflow Job (gatilho: chegada de arquivo no Volume se a
      Free Edition suportar; senão, agendamento diário depois do workflow de ingestão), targets `dev` e `prod`
      (implantado em dev e prod. O gatilho de chegada de arquivo disparou o job em dev
      (run FILE_ARRIVAL, SUCCESS) e em prod; `run-now` em prod: SUCCESS.
      Achado: as tabelas de prod pertenciam ao pipeline manual da Fase 3 (apagado), e uma tabela só
      pode ter um pipeline; o `ALTER ... SET TBLPROPERTIES('pipelines.pipelineId')` rodou sem erro
      mas não teve efeito com o pipeline de origem apagado. Resolvido apagando as 6 tabelas do SGS
      (bronze/silver/gold) e deixando o pipeline do bundle recriá-las a partir do Volume)
- [x] `databricks bundle validate` no CI em todo PR; workflow de `deploy` para `prod` no merge em `main`
- [x] Notificação de falha do job por e-mail
      (testado com uma execução avulsa que falha de propósito, com o mesmo `on_failure`; o dono
      confirmou o recebimento do e-mail)
- [x] (pendente da Fase 3) Provar a sobrescrita por revisão do AUTO CDC no ambiente `dev`: copiar um
      `.jsonl` real da série 432 para um Volume de teste, alterar o valor de uma data com `_ingested_at`
      mais recente e conferir que a silver mantém uma única linha, com o valor novo
      (verificado em `bcb_dev`: 2026-12-10 passou de 13.75 para 14.25; silver continuou com 11 linhas,
      bronze com 12)

## Fase 5: estatísticas do PIX (API OData Olinda) (concluída)
- [x] Descobrir o serviço `Pix_DadosAbertos` pelo `$metadata` (não adivinhar nomes de entidades)
      (entidades: EstatisticasFraudesPix, EstatisticasTransacoesPix, ChavesPix,
      TransacoesPixPorMunicipio, CnaePorteRecebedor, PixUsuariosCadastradosDICT. Escolhida
      `TransacoesPixPorMunicipio`: AnoMes, município, Estado, região, valor e quantidade por PF/PJ)
- [x] Nova fonte em `bcb_ingest` com paginação OData (`$top`/`$skip`), incremental mensal pela
      data de referência, testes
      (o desenho mudou por causa da API real: `$skip` dá HTTP 500, então não há paginação; busca-se
      um mês por requisição com `$filter=AnoMes eq M`. `DataBase='AAAAMM'` é limite inferior, não
      filtro exato. Backfill desde 202011, o início do Pix (~74 meses × 5572 municípios; testado localmente só com 2026). Ver `src/bcb_ingest/olinda.py`.
      Não verificado: se a Olinda revisa meses antigos; o lookback de 2 meses é suposição)
- [x] bronze/silver/gold do PIX: transações por mês e estado, valor e quantidade
      (`pix_municipio_raw` -> `pix_municipio_monthly` (AUTO CDC, chave mês+município) ->
      `gold.pix_state_monthly` com crescimento mês a mês e `is_partial_month`.
      Verificado em `bcb_dev` só com 2026 (12 meses): bronze = silver = 66864 linhas, sem duplicatas,
      gold 336 linhas (27 UFs + balde "NAO INFORMADO", 12 meses); métricas das 3 expectations
      no event log (0 falhas). Testes: 39 passam com Spark local (Temurin 17).
      Achado nos dados reais: todo mês vem uma linha `N/D` sem código IBGE e com bilhões em valor;
      virou o balde código 0 em vez de ser descartada ou derrubar o pipeline)
- [x] Per capita (opcional): população por UF do IBGE (API de agregados), ingerida pelo subcomando
      `bcb-ingest ibge` e usada na gold (`population`, `population_year`, `value_per_capita`,
      `transactions_per_capita`).
      As estimativas (tabela 6579) não têm 2022 nem 2023 e a série é rebaseada pelo Censo 2022
      (Rondônia: 1,80 mi em 2020, 1,75 mi em 2024); o Censo 2022 (tabela 4709) cobre 2022 e, na
      ausência de dado do ano, vale a população do ano anterior mais recente (`population_year`
      mostra qual). O balde "NAO INFORMADO" fica sem per capita (NULL).
      Verificado em `bcb_dev`: bronze = silver = 621 linhas, gold continua com 336 linhas (sem
      duplicar), 12 sem população (o balde N/D × 12 meses), expectations com 0 falhas.
      Verificado em prod na Fase 6: 621 linhas de população e per capita preenchido nos 27 estados em
      todos os meses de 2020 a 2026. A ingestão do IBGE rodou pelo workflow `ingest`)
- [x] Rodar o ingest PIX em prod e conferir o pipeline em prod
      (74 meses, 202011 a 202612: 412163 registros no Volume; pipeline em prod: bronze = silver =
      412163, sem duplicatas, gold 2072 linhas, 3 expectations com 0 falhas; job em prod: SUCCESS.
      A primeira carga foi feita pela CLI local. Depois disso, o workflow `ingest` rodou com sucesso
      no GitHub (execução manual), com os passos de SGS, PIX e IBGE)

## Fase 6: dashboard e publicação (concluída)
- [x] Dashboard AI/BI (Selic vs IPCA, juro real, câmbio, crescimento do PIX por estado), versionado no bundle
      (`dashboards/bcb_overview.lvdash.json` + `resources/dashboard.yml`. Implantado em `bcb_dev`, consultas
      executadas no warehouse e visual conferido pelo dono no navegador. Linguagem voltada ao público leigo,
      menu de mês e mapa por estado na página do PIX. Conferido em prod pelo dono. Achado: a população do
      IBGE ainda não tinha sido ingerida em prod, e o per capita aparecia nulo; após a ingestão,
      621 linhas na silver e per capita preenchido nos 27 estados de 2020 a 2026)
- [x] Painel de qualidade e frescor no dashboard, em linguagem simples (event log publicado em
      `gold.pipeline_event_log`; atualização por série em `gold.series_freshness`)
- [x] Filtro PIX por PF/PJ (`gold.pix_state_payer_monthly`, com linha `Total`)
- [x] README: diagrama de arquitetura (Mermaid), decisões de projeto, seção de qualidade de dados, capturas de tela,
      "como rodar", limites da Free Edition e como o desenho lida com eles (mais um resumo de cada fase)
- [x] O dono revisa e então torna o repositório público
      (tornado público em 15/12/2026, com proteção da `main`; licença MIT)

## Segunda versão (depois da Fase 6)
- [ ] Confirmar o primeiro run agendado (`schedule`) do workflow `ingest`: até aqui só houve execuções
      manuais; o horário atual é 00:00 de Brasília (03:00 UTC), de terça a sábado
- [ ] Fraudes no PIX: nova ingestão da entidade `EstatisticasFraudesPix` da Olinda e gold própria
