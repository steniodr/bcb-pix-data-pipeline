# Databricks notebook source
# MAGIC %md
# MAGIC # Teste de rede: o notebook serverless alcança as APIs do BCB?
# MAGIC
# MAGIC Resultado registrado no README (seção "Por que a ingestão roda fora do Databricks").
# MAGIC Rode em compute **Serverless** e compare com o domínio de controle.

# COMMAND ----------

import requests

testes = {
    "bcb_sgs": "https://api.bcb.gov.br/dados/serie/bcdata.sgs.432/dados"
    "?formato=json&dataInicial=01/12/2025&dataFinal=05/12/2025",
    "bcb_olinda": "https://olinda.bcb.gov.br/olinda/servico/Pix_DadosAbertos/versao/v1/odata/$metadata",
    "controle_pypi": "https://pypi.org/simple/requests/",
}

for nome, url in testes.items():
    try:
        r = requests.get(url, timeout=30)
        print(nome, r.status_code, r.text[:80].replace("\n", " "))
    except Exception as e:
        print(nome, "FALHOU:", type(e).__name__, str(e)[:150])
