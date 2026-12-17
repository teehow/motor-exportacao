from pathlib import Path

from migracao_cnpj import parse_cnpjs


RISK_COLUMNS = [
    "contratante_cnpj", "contrato_numero", "contratada_identificador", "colaborador_identificador",
    "risco_atividade_identificador", "risco_atividade_descricao", "risco_atividade_grupo_descricao",
    "analise_objeto_identificador",
]
RISK_INTEGER_COLUMNS = [
    "contratada_identificador", "colaborador_identificador", "risco_atividade_identificador",
    "analise_objeto_identificador",
]


def risk_workbook_path(value):
    path = Path(value).expanduser().resolve()
    if path.suffix.lower() != ".xlsx" or not path.is_file():
        raise ValueError(f"Informe um arquivo .xlsx existente para --riscos-inclusao-xlsx: {path}")
    return path


def add_risk_workbook_arg(parser):
    parser.add_argument("--riscos-inclusao-xlsx", type=Path,
                        help="Planilha .xlsx opcional com registros adicionais para exportar em Riscos.")


def normalize_risk_workbook_arg(parser, args):
    if args.riscos_inclusao_xlsx is not None:
        try:
            args.riscos_inclusao_xlsx = risk_workbook_path(args.riscos_inclusao_xlsx)
        except ValueError as exc:
            parser.error(str(exc))


def workbook_value(column, value):
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    if column == "contratante_cnpj":
        if type(value) is int and 0 <= value < 10**14:
            value = f"{value:014d}"
        cnpjs = parse_cnpjs(value if isinstance(value, str) else None)
        if len(cnpjs) != 1:
            raise ValueError("informe um CNPJ")
        return cnpjs[0]
    if column in RISK_INTEGER_COLUMNS:
        token = str(value).strip()
        minimum = 0 if column == "risco_atividade_identificador" else 1
        if not token.isascii() or not token.isdecimal() or not minimum <= int(token) <= 2**63 - 1:
            raise ValueError("informe um identificador inteiro valido")
        return int(token)
    if not isinstance(value, str) or not value.strip():
        raise ValueError("informe um texto nao vazio")
    return value.strip()


def load_risk_workbook(path):
    from openpyxl import load_workbook

    workbook = load_workbook(risk_workbook_path(path), read_only=True, data_only=True, keep_links=False)
    try:
        sheet = workbook.worksheets[0]
        rows = sheet.values
        header = [str(value).strip().casefold() for value in next(rows, ())]
        missing = [col for col in RISK_COLUMNS if col not in header]
        if missing:
            raise ValueError(f"{path}: colunas obrigatorias ausentes: {', '.join(missing)}.")
        if any(header.count(col) != 1 for col in RISK_COLUMNS):
            raise ValueError(f"{path}: cabecalhos obrigatorios duplicados.")
        indexes = [header.index(col) for col in RISK_COLUMNS]
        records = []
        for row_number, row in enumerate(rows, start=2):
            values = [row[idx] if idx < len(row) else None for idx in indexes]
            if all(value is None or (isinstance(value, str) and not value.strip()) for value in values):
                continue
            record = []
            for col, value in zip(RISK_COLUMNS, values):
                try:
                    record.append(workbook_value(col, value))
                except ValueError as exc:
                    raise ValueError(f"{path} | {sheet.title}, linha {row_number}, {col}: {exc}") from exc
            records.append(tuple(record))
        return records
    finally:
        workbook.close()
