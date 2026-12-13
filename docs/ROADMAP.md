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
      Não verificado: métricas das expectations no event log, workflow de CI com Java 17
      (ainda não rodou no GitHub))

## Fase 4: bundle, job e CD
- [ ] `databricks.yml` com o pipeline e um Lakeflow Job (gatilho: chegada de arquivo no Volume se a
      Free Edition suportar; senão, agendamento diário depois do workflow de ingestão), targets `dev` e `prod`
      (implantado em dev: a Free Edition aceita criar o job com gatilho de chegada de arquivo; que o
      gatilho DISPARE o job não foi verificado: 2 arquivos chegaram ao Volume de dev e não houve run)
- [ ] `databricks bundle validate` no CI em todo PR; workflow de `deploy` para `prod` no merge em `main`
- [ ] Notificação de falha do job por e-mail
- [x] (pendente da Fase 3) Provar a sobrescrita por revisão do AUTO CDC no ambiente `dev`: copiar um
      `.jsonl` real da série 432 para um Volume de teste, alterar o valor de uma data com `_ingested_at`
      mais recente e conferir que a silver mantém uma única linha, com o valor novo
      (verificado em `bcb_dev`: 2026-12-10 passou de 13.75 para 14.25; silver continuou com 11 linhas,
      bronze com 12)

## Fase 5: estatísticas do PIX (API OData Olinda)
- [ ] Descobrir o serviço `Pix_DadosAbertos` pelo `$metadata` (não adivinhar nomes de entidades)
- [ ] Nova fonte em `bcb_ingest` com paginação OData (`$top`/`$skip`), incremental mensal pela
      data de referência, testes
- [ ] bronze/silver/gold do PIX: transações por mês e estado, valor e quantidade, per capita se uma
      tabela pública de população for fácil de incluir

## Fase 6: dashboard e publicação
- [ ] Dashboard AI/BI (Selic vs IPCA, juro real, câmbio, crescimento do PIX por estado), versionado no bundle
- [ ] README: diagrama de arquitetura (Mermaid), decisões de projeto, seção de qualidade de dados, capturas de tela,
      "como rodar", limites da Free Edition e como o desenho lida com eles
- [ ] O dono revisa e então torna o repositório público
