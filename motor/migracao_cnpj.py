from __future__ import annotations

import re
from collections.abc import Sequence


def parse_cnpjs(raw: str | Sequence[str] | None) -> list[str]:
    value = raw if isinstance(raw, str) else " ".join(raw or ())
    if not value.strip():
        return []
    cnpjs = {}
    for token in re.split(r"[,;\s]+", value.strip()):
        if not token:
            continue
        if not re.fullmatch(r"(?:[0-9]{14}|[0-9]{2}\.[0-9]{3}\.[0-9]{3}/[0-9]{4}-[0-9]{2})", token):
            raise ValueError(f"CNPJ invalido: {token!r}. Informe 14 digitos por CNPJ, com ou sem mascara.")
        cnpjs[token.translate(str.maketrans("", "", "./-"))] = None
    if not cnpjs:
        raise ValueError("Informe ao menos um CNPJ ou deixe o campo vazio.")
    return list(cnpjs)


def add_contratante_cnpj_arg(parser, help_text: str) -> None:
    parser.add_argument("--contratante-cnpj", nargs="+", action="extend", metavar="CNPJ",
                        help=help_text + " Separe os CNPJs por espaco, virgula ou ponto e virgula.")


def normalize_contratante_cnpj_arg(parser, args) -> None:
    try:
        cnpjs = parse_cnpjs(args.contratante_cnpj)
        if args.contratante_cnpj is not None and not cnpjs:
            raise ValueError("Informe ao menos um CNPJ depois de --contratante-cnpj.")
        args.contratante_cnpj = ",".join(cnpjs) or None
    except ValueError as exc:
        parser.error(str(exc))


def consolidation_cnpj(raw: str | None, sources: Sequence[str]) -> str | None:
    if raw is None or not raw.strip():
        return None
    values = parse_cnpjs(raw)
    if len(values) != 1 or re.search(r"[,;\s]", raw.strip()):
        raise ValueError("Informe um unico CNPJ de consolidacao.")
    if not sources:
        raise ValueError("A consolidacao exige os CNPJs de origem em --contratante-cnpj.")
    return values[0]


def cnpj_storage_values(cnpjs: Sequence[str]) -> list[str]:
    return [value for cnpj in cnpjs for value in (
        cnpj, f"{cnpj[:2]}.{cnpj[2:5]}.{cnpj[5:8]}/{cnpj[8:12]}-{cnpj[12:]}"
    )]


def consolidated_export_query(sql, args, params):
    destination = getattr(args, "consolidar_cnpj", None)
    if not destination:
        return sql, params
    sources = parse_cnpjs(args.contratante_cnpj)
    destination = consolidation_cnpj(destination, sources)
    # Replace only explicitly marked projections, never the original joins or filters.
    sql, count = re.subn(
        r"([A-Z][A-Z0-9_]*\.cnpj) /\* cnpj_consolidavel \*/",
        lambda match: f"CASE WHEN {match[1]} = ANY(%(cnpjs_consolidacao)s::text[]) "
                      f"THEN %(cnpj_consolidado)s::text ELSE {match[1]} END",
        sql,
    )
    if not count:
        raise ValueError("Consulta de exportacao sem projecao de contratante_cnpj para consolidar.")
    return sql, dict(params, cnpjs_consolidacao=cnpj_storage_values(sources), cnpj_consolidado=destination)
