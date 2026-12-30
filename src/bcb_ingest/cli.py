"""Ponto de entrada de linha de comando: `bcb-ingest sgs --target local --root ./landing`."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import requests

from bcb_ingest.config import SGS_SERIES
from bcb_ingest.landing import LocalWriter, VolumeWriter
from bcb_ingest.pipeline import render_pix_summary, render_summary, run_pix, run_population, run_sgs
from bcb_ingest.sgs import RETRY_STATUS, build_session

# A API do IBGE às vezes responde 403 a um IP de datacenter e libera minutos depois
# (16/12/2026: 403 às 13:53 UTC, 200 às 11:40 UTC no mesmo runner do GitHub).
IBGE_RETRY_STATUS = (403, *RETRY_STATUS)

# A Olinda falha de dois jeitos. Travada (29/12/2026), cada tentativa espera o timeout de leitura
# inteiro (120 s): uma nova tentativa só, para a etapa desistir em ~4 min. Com HTTP 500
# (30/12/2026, três 500 em 10 s no mês 202611), a resposta é rápida e vale insistir mais: 6 novas
# tentativas com backoff cobrem ~2 min. O watermark não avança quando a etapa falha, então a
# execução seguinte busca de novo os mesmos meses.
PIX_TOTAL_RETRIES = 6
PIX_READ_RETRIES = 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="bcb-ingest")
    sub = parser.add_subparsers(dest="source", required=True)
    sgs = sub.add_parser("sgs", help="ingere séries temporais do SGS")
    sgs.add_argument("--series", type=int, nargs="*", choices=sorted(SGS_SERIES))
    sgs.add_argument("--target", choices=("local", "volume"), default="local")
    sgs.add_argument(
        "--root",
        default="./landing",
        help="pasta local, ou /Volumes/<catalog>/<schema>/<volume> quando --target volume",
    )
    sgs.add_argument(
        "--summary-file",
        help="arquivo onde anexar um resumo em markdown (ex.: $GITHUB_STEP_SUMMARY)",
    )
    pix = sub.add_parser("pix", help="ingere as estatísticas do PIX (API Olinda)")
    pix.add_argument("--target", choices=("local", "volume"), default="local")
    pix.add_argument("--root", default="./landing", help="como em `sgs`")
    pix.add_argument("--summary-file", help="como em `sgs`")
    ibge = sub.add_parser("ibge", help="ingere a população por UF (IBGE), para o per capita")
    ibge.add_argument("--target", choices=("local", "volume"), default="local")
    ibge.add_argument("--root", default="./landing", help="como em `sgs`")
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = build_parser().parse_args(argv)
    writer = VolumeWriter(args.root) if args.target == "volume" else LocalWriter(args.root)
    if args.source == "ibge":
        return _ingest_population(writer)
    if args.source == "pix":
        results = run_pix(
            writer, build_session(total_retries=PIX_TOTAL_RETRIES, read_retries=PIX_READ_RETRIES)
        )
        summary, unit = render_pix_summary(results), "meses"
    else:
        results = run_sgs(writer, build_session(), codes=args.series)
        summary, unit = render_summary(results), "séries"
    if args.summary_file:
        with Path(args.summary_file).open("a", encoding="utf-8") as fh:
            fh.write(summary)
    total = sum(r.records for r in results)
    logging.getLogger("bcb_ingest").info(
        "concluído: %d %s, %d registros", len(results), unit, total
    )
    return 0


def _ingest_population(writer) -> int:
    """População muda uma vez por ano e a silver fica com o snapshot mais recente de cada
    (UF, ano). Se o IBGE seguir recusando depois das tentativas, o snapshot anterior continua
    valendo: registra um aviso (anotação do GitHub Actions) em vez de derrubar a ingestão."""
    log = logging.getLogger("bcb_ingest")
    try:
        n = run_population(writer, build_session(retry_status=IBGE_RETRY_STATUS))
    except requests.RequestException as exc:
        log.warning("IBGE indisponível, snapshot de população mantido: %s", exc)
        print(f"::warning title=IBGE indisponível::população não atualizada hoje ({exc})")
        return 0
    log.info("concluído: %d linhas de população", n)
    return 0


if __name__ == "__main__":
    sys.exit(main())
