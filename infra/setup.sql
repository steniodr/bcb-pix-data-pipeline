-- Preparação do workspace Databricks: catálogo, schemas e volume da landing zone.
-- Idempotente: só usa CREATE ... IF NOT EXISTS, pode ser executado quantas vezes for preciso.
-- Nunca apaga nada (sem DROP). Executar no SQL Editor com o warehouse 2X-Small.
--
-- Se a Free Edition não permitir CREATE CATALOG, troque `bcb` pelo catálogo padrão do workspace
-- (veja com SELECT current_catalog()) e ajuste BCB_LANDING_VOLUME para /Volumes/<catalogo>/landing/raw.

CREATE CATALOG IF NOT EXISTS bcb
  COMMENT 'Pipeline de dados abertos do Banco Central do Brasil';

CREATE SCHEMA IF NOT EXISTS bcb.landing COMMENT 'Arquivos brutos (JSON Lines) gravados pelo ingestor';
CREATE SCHEMA IF NOT EXISTS bcb.bronze  COMMENT 'Dados brutos como strings, com colunas de linhagem';
CREATE SCHEMA IF NOT EXISTS bcb.silver  COMMENT 'Dados tipados, deduplicados e validados';
CREATE SCHEMA IF NOT EXISTS bcb.gold    COMMENT 'Indicadores prontos para consumo no dashboard';

-- Volume gerenciado onde o ingestor grava: /Volumes/bcb/landing/raw
CREATE VOLUME IF NOT EXISTS bcb.landing.raw
  COMMENT 'Landing zone: sgs/series_code=<codigo>/ingest_date=<data>/ e _state/ (watermarks)';

-- Verificação
SHOW SCHEMAS IN bcb;
SHOW VOLUMES IN bcb.landing;
