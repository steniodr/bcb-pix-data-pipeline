-- Ambiente dev: catálogo e landing separados do prod, para testar sem tocar nos dados reais.
-- Idempotente, sem DROP. Os schemas são criados aqui, como no prod (o pipeline não os cria).

CREATE CATALOG IF NOT EXISTS bcb_dev COMMENT 'Ambiente dev do pipeline BCB';
CREATE SCHEMA IF NOT EXISTS bcb_dev.landing;
CREATE SCHEMA IF NOT EXISTS bcb_dev.bronze;
CREATE SCHEMA IF NOT EXISTS bcb_dev.silver;
CREATE SCHEMA IF NOT EXISTS bcb_dev.gold;
CREATE VOLUME IF NOT EXISTS bcb_dev.landing.raw COMMENT 'Landing de teste: /Volumes/bcb_dev/landing/raw';
