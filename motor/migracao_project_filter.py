import argparse
import csv
import re
from pathlib import Path
from migracao_cnpj import add_contratante_cnpj_arg, consolidation_cnpj, normalize_contratante_cnpj_arg, parse_cnpjs
from migracao_contrato_mapping import parse_contrato_args


CONTRATADAS_ENTRADA_CTE = r"""
contratadas_entrada as (
    select distinct F.cnpj, F.project_id
    from unnest(%(contratada_cnpjs)s::text[], %(contratada_project_ids)s::integer[])
         as F(cnpj, project_id)
)
"""


CONTRATADAS_CTE = CONTRATADAS_ENTRADA_CTE + r""",
contratadas_filtradas as (
    select PCF.id, PCF.project_id, PCF.company_id
    from project_company as PCF
    inner join company as CF on CF.id = PCF.company_id and CF.deleted = false
    inner join contratadas_entrada as F
            on F.project_id = PCF.project_id
           and F.cnpj = regexp_replace(CF.cnpj, '[^0-9]', '', 'g')
    where PCF.deleted = false
)
"""


def load_csv_data(path: Path, column_names: tuple[str, ...]) -> list[str]:
    if path.suffix.lower() != ".csv":
        raise ValueError(f"{path}: deve ser um arquivo .csv.")
    with path.open(encoding="utf-8-sig", newline="") as source:
        sample = source.read(8192)
        source.seek(0)
        try:
            dialect = csv.Sniffer().sniff(sample, delimiters=",;\t")
        except csv.Error:
            dialect = csv.excel
        rows = csv.reader(source, dialect, doublequote=True)
        names = {}
        column_index = 0
        first_row = True
        for row in rows:
            if not row or all(not value.strip() for value in row):
                continue
            if first_row:
                first_row = False
                headers = [value.strip().lower() for value in row]
                header = next((name for name in column_names if name in headers), None)
                if header is not None:
                    column_index = headers.index(header)
                    continue
            if len(row) <= column_index:
                raise ValueError(f"{path}, linha {rows.line_num}: coluna ausente.")
            value = row[column_index].strip()
            if not value:
                raise ValueError(f"{path}, linha {rows.line_num}: valor vazio.")
            names[value] = None
    if not names:
        raise ValueError(f"{path}: o CSV deve conter pelo menos um valor.")
    return list(names)


def load_project_data(path: Path) -> list[str]:
    return load_csv_data(path, ("project.name", "project_name", "name"))


def load_pendency_data(path: Path) -> list[int]:
    values = load_csv_data(path, ("pendency.pendency_id", "pendency_id", "id"))
    ids = {}
    for value in values:
        if not value.isascii() or not value.isdecimal() or not 0 < int(value) <= 2147483647:
            raise ValueError(f"{path}: pendency.pendency_id invalido: {value!r}.")
        ids[int(value)] = None
    return list(ids)


def load_contratada_data(path: Path) -> list[tuple[str, int]]:
    if path.suffix.lower() != ".csv":
        raise ValueError(f"{path}: deve ser um arquivo .csv.")
    pairs = {}
    cnpj_headers = ("company.cnpj", "contratada_cnpj", "cnpj")
    project_headers = ("project-id", "project_id", "project.id", "project_company.project_id")
    with path.open(encoding="utf-8-sig", newline="") as source:
        sample = source.read(8192)
        if sample and not sample.endswith(("\n", "\r")):
            sample += source.readline()
        source.seek(0)
        try:
            sniff_sample = "\n".join(line for line in sample.splitlines() if line.strip())
            dialect = csv.Sniffer().sniff(sniff_sample, delimiters=",;\t")
        except csv.Error:
            dialect = csv.excel
        rows = csv.reader(source, dialect, doublequote=True)
        first_row = True
        for row in rows:
            if not row or all(not value.strip() for value in row):
                continue
            if len(row) != 2:
                raise ValueError(f"{path}, linha {rows.line_num}: informe duas colunas: cnpj;project-id.")
            value, project_id = (field.strip() for field in row)
            if first_row:
                first_row = False
                if value.lower() in cnpj_headers or project_id.lower() in project_headers:
                    if value.lower() not in cnpj_headers or project_id.lower() not in project_headers:
                        raise ValueError(f"{path}: o cabecalho deve ser cnpj;project-id, nesta ordem.")
                    continue
            cnpj = value.translate(str.maketrans("", "", "./- "))
            if len(cnpj) != 14 or not cnpj.isascii() or not cnpj.isdecimal():
                raise ValueError(f"{path}, linha {rows.line_num}: CNPJ de contratada invalido: {value!r}.")
            if not project_id.isascii() or not project_id.isdecimal() or not 0 < int(project_id) <= 2147483647:
                raise ValueError(f"{path}, linha {rows.line_num}: project-id invalido: {project_id!r}.")
            pairs[cnpj, int(project_id)] = None
    if not pairs:
        raise ValueError(f"{path}: o CSV deve conter pelo menos um par cnpj;project-id.")
    return list(pairs)


def load_project_company_account_data(path: Path) -> list[int]:
    values = load_csv_data(path, ("project_company_account.id", "project_company_account_id", "id"))
    ids = {}
    for value in values:
        if not value.isascii() or not value.isdecimal() or not 0 < int(value) <= 9223372036854775807:
            raise ValueError(f"{path}: project_company_account.id invalido: {value!r}.")
        ids[int(value)] = None
    return list(ids)


def add_risk_default_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--risco-padrao-descricao", help="Descricao para grupos sem risco exportavel.")
    parser.add_argument("--risco-padrao-analise-id", nargs="+", action="extend", metavar="ID",
                        help="IDs dos objetos de analise para grupos sem risco. Separe por virgula, espaco ou ponto e virgula.")


def validate_risk_default(descricao, analise_id) -> tuple[str | None, list[int] | None]:
    if descricao is None and analise_id is None:
        return None, None
    descricao = str(descricao).strip() if descricao is not None else ""
    values = analise_id if isinstance(analise_id, (list, tuple)) else [analise_id]
    tokens = [token for value in values for token in re.split(r"[,;\s]+", str(value)) if token]
    if not descricao or not tokens or any(
        not token.isascii() or not token.isdecimal() or not 0 < int(token) <= 2147483647
        for token in tokens
    ):
        raise ValueError("Informe juntos --risco-padrao-descricao (nao vazia) e --risco-padrao-analise-id (IDs inteiros positivos).")
    return descricao, list(dict.fromkeys(int(token) for token in tokens))


def parse_risk_default_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> argparse.Namespace:
    try:
        args.risco_padrao_descricao, args.risco_padrao_analise_id = validate_risk_default(
            args.risco_padrao_descricao, args.risco_padrao_analise_id,
        )
    except ValueError as exc:
        parser.error(str(exc))
    return args


def parse_project_args(
    parser: argparse.ArgumentParser, *, filter_project_names: bool = True,
    filter_project_company_accounts: bool = False, export_consolidation: bool = True,
) -> argparse.Namespace:
    if export_consolidation:
        add_contratante_cnpj_arg(parser, "CNPJs de origem para a consolidacao ou para completar contratadas principais.")
        parser.add_argument("--consolidar-cnpj", help="Substitui na exportacao apenas os CNPJs de origem informados.")
    if filter_project_company_accounts:
        parser.add_argument(
            "--project-company-account-data", type=Path,
            help="CSV de project_company_account.id; aceita cabecalho id ou primeira coluna sem cabecalho. Ignora deleted apenas desses vinculos selecionados.",
        )
    parser.add_argument(
        "--considerar-inactive", action="store_true",
        help=(
            "Inclui tambem pendencias com deleted=true, plan_id=1 e status de inativacao por movimentacao, projeto ou contratada. "
            "Sem o parametro, considera apenas deleted=false."
        ),
    )
    parser.add_argument(
        "--project-data", type=Path,
        help=("CSV com coluna project.name, project_name ou name; sem cabecalho, usa a primeira coluna."
              if filter_project_names else "Ignorado nesta exportacao: colaboradores nao filtra por project.name."),
    )
    parser.add_argument(
        "--pendency-data", type=Path,
        help="CSV com coluna pendency.pendency_id, pendency_id ou id; sem cabecalho, usa a primeira coluna.",
    )
    parser.add_argument(
        "--contratada-data", type=Path,
        help="CSV com duas colunas: cnpj;project-id, com ou sem cabecalho. Filtra pelo par de cada linha.",
    )
    args = parse_contrato_args(parser)
    if export_consolidation:
        normalize_contratante_cnpj_arg(parser, args)
        try:
            args.consolidar_cnpj = consolidation_cnpj(args.consolidar_cnpj, parse_cnpjs(args.contratante_cnpj))
        except ValueError as exc:
            parser.error(str(exc))
    if filter_project_company_accounts:
        args.project_company_account_ids = None
        if args.project_company_account_data is not None:
            args.project_company_account_data = args.project_company_account_data.expanduser().resolve()
            try:
                args.project_company_account_ids = load_project_company_account_data(args.project_company_account_data)
            except (OSError, UnicodeError, ValueError, csv.Error) as exc:
                parser.error(str(exc))
    args.project_names = None
    if filter_project_names and args.project_data is not None:
        args.project_data = args.project_data.expanduser().resolve()
        try:
            args.project_names = load_project_data(args.project_data)
        except (OSError, UnicodeError, ValueError, csv.Error) as exc:
            parser.error(str(exc))
    args.pendency_ids = None
    if args.pendency_data is not None:
        args.pendency_data = args.pendency_data.expanduser().resolve()
        try:
            args.pendency_ids = load_pendency_data(args.pendency_data)
        except (OSError, UnicodeError, ValueError, csv.Error) as exc:
            parser.error(str(exc))
    args.contratada_cnpjs = None
    args.contratada_project_ids = None
    if args.contratada_data is not None:
        args.contratada_data = args.contratada_data.expanduser().resolve()
        try:
            pairs = load_contratada_data(args.contratada_data)
            args.contratada_cnpjs = [cnpj for cnpj, _ in pairs]
            args.contratada_project_ids = [project_id for _, project_id in pairs]
        except (OSError, UnicodeError, ValueError, csv.Error) as exc:
            parser.error(str(exc))
    return args
