import argparse
import csv
from itertools import islice
from pathlib import Path
from typing import TextIO


IMPORT_FILTER_COLUMNS = ("contratada_identificador", "contrato_numero")
IMPORT_FILTER_EXEMPT = {"operadores", "blacklist"}
ImportContractPairs = frozenset[tuple[str, str]]


def add_import_filter_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--import-contract-data", type=Path,
        help="CSV: contratada_identificador;contrato_numero. Filtra a importacao, exceto operadores e blacklist.",
    )


def _has_values(row: list[str]) -> bool:
    return bool(row) and (len(row) > 1 or bool(row[0].strip()))


def _reader_for_pairs(source: TextIO, path: Path):
    candidates = []
    for delimiter in (";", ",", "\t"):
        source.seek(0)
        try:
            reader = csv.reader(source, delimiter=delimiter, doublequote=True, strict=True)
            sample = list(islice((row for row in reader if _has_values(row)), 32))
        except csv.Error:
            continue
        if sample and all(len(row) == 2 for row in sample):
            header = tuple(field.strip().lower() for field in sample[0]) == IMPORT_FILTER_COLUMNS
            numeric_ids = all(row[0].strip().isdecimal() for row in sample)
            candidates.append((2 if header else int(numeric_ids), delimiter))
    if not candidates:
        raise ValueError(f"{path}: informe as duas colunas contratada_identificador;contrato_numero em um CSV valido.")
    score, delimiter = max(candidates)
    if sum(candidate == score for candidate, _ in candidates) > 1:
        raise ValueError(f"{path}: separador de colunas ambiguo. Use o cabecalho contratada_identificador;contrato_numero.")
    source.seek(0)
    return csv.reader(source, delimiter=delimiter, doublequote=True, strict=True)


def load_import_contract_filter(path: Path) -> ImportContractPairs:
    path = path.expanduser()
    if path.suffix.lower() != ".csv":
        raise ValueError(f"{path}: o filtro de importacao deve ser um arquivo .csv.")
    pairs = set()
    try:
        with path.open(encoding="utf-8-sig", newline="") as source:
            rows = _reader_for_pairs(source, path)
            first_row = True
            for row in rows:
                if not _has_values(row):
                    continue
                if len(row) != 2:
                    raise ValueError(f"{path}, linha {rows.line_num}: informe contratada_identificador;contrato_numero.")
                pair = row[0].strip(), row[1].strip()
                if first_row:
                    first_row = False
                    headers = tuple(value.lower() for value in pair)
                    if headers == IMPORT_FILTER_COLUMNS:
                        continue
                    if set(headers).intersection(IMPORT_FILTER_COLUMNS):
                        raise ValueError(f"{path}: o cabecalho deve ser contratada_identificador;contrato_numero, nesta ordem.")
                if not all(pair):
                    raise ValueError(f"{path}, linha {rows.line_num}: as duas colunas devem estar preenchidas.")
                pairs.add(pair)
    except csv.Error as exc:
        raise ValueError(f"{path}, linha {rows.line_num}: CSV invalido ({exc}).") from exc
    if not pairs:
        raise ValueError(f"{path}: o filtro deve conter pelo menos um par.")
    return frozenset(pairs)
