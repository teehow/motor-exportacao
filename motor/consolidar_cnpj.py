from __future__ import annotations

import argparse

from sqlalchemy import bindparam, text

from importar_validar import TARGET_TABLES, build_engine, get_table_columns
from migracao_cnpj import add_contratante_cnpj_arg, cnpj_storage_values, consolidation_cnpj, parse_cnpjs
from migracao_logging import run_script


def build_statements(engine, table_name, meta):
    quote = engine.dialect.identifier_preparer.quote_identifier
    table = ".".join(quote(part) for part in table_name.split("."))
    usable = {row.COLUMN_NAME: row for row in meta.itertuples(index=False)
              if row.IS_COMPUTED != 1 and row.IS_IDENTITY != 1}
    required = {"contratante_cnpj", "migracao_guid", "migracao_status"}
    if missing := required.difference(usable):
        raise ValueError(f"{table_name}: colunas obrigatorias ausentes: {', '.join(sorted(missing))}.")

    fields = []
    for name, column in usable.items():
        kind = column.DATA_TYPE.lower()
        if name == "contratante_cnpj" or name.startswith("migracao_") or kind in {"timestamp", "rowversion"}:
            continue
        value = f"t.{quote(name)}"
        if kind in {"text", "ntext", "xml"}:
            value = f"CONVERT(nvarchar(max), {value})"
        elif kind == "image":
            value = f"CONVERT(varbinary(max), {value})"
        elif kind in {"real", "float"}:
            value = f"CONVERT(varchar(32), {value}, 3)"
        fields.append(f"{value} AS {quote(f'c{len(fields)}')}")
    if not fields:
        raise ValueError(f"{table_name}: sem colunas de dados para comparar duplicados.")

    # Only a fixed-width signature participates in the sort, even for long document/checklist text.
    payload = ", ".join(fields)
    update = text(f"""
        UPDATE {table} SET contratante_cnpj = :destination
        WHERE contratante_cnpj IN :sources AND contratante_cnpj <> :destination
    """).bindparams(bindparam("sources", expanding=True))
    latest = "t.migracao_data_status DESC, " if "migracao_data_status" in usable else ""
    delete = text(f"""
        WITH assinaturas AS (
            SELECT t.migracao_status, t.migracao_guid, {('t.migracao_data_status, ' if latest else '')}
                   HASHBYTES('SHA2_256',
                       (SELECT {payload} FOR JSON PATH, INCLUDE_NULL_VALUES, WITHOUT_ARRAY_WRAPPER)) AS assinatura
            FROM {table} AS t
            WHERE t.contratante_cnpj IN :destination_values
        ),
        marcados AS (
            SELECT t.migracao_status,
                   ROW_NUMBER() OVER (
                       PARTITION BY t.assinatura
                       ORDER BY CASE WHEN t.migracao_status = 3 THEN 0 ELSE 1 END,
                                {latest}t.migracao_guid
                   ) AS rn
            FROM assinaturas AS t
        )
        DELETE FROM marcados WHERE rn > 1 AND ISNULL(migracao_status, 0) <> 3
    """).bindparams(bindparam("destination_values", expanding=True))
    return update, delete


def consolidate(engine, sources, destination):
    statements = {
        table: build_statements(engine, table, get_table_columns(engine, table))
        for table in TARGET_TABLES.values()
    }
    source_values = cnpj_storage_values(sources)
    destination_values = cnpj_storage_values([destination])
    counts = {table: [0, 0] for table in statements}
    with engine.begin() as conn:
        for table, (update, _) in statements.items():
            print(f"[INFO] {table}: atualizando CNPJ.", flush=True)
            for start in range(0, len(source_values), 2000):
                result = conn.execute(update, {"sources": source_values[start:start + 2000], "destination": destination})
                if result.rowcount < 0:
                    counts[table][0] = None
                elif counts[table][0] is not None:
                    counts[table][0] += result.rowcount
        for table, (_, delete) in reversed(statements.items()):
            print(f"[INFO] {table}: removendo duplicados.", flush=True)
            result = conn.execute(delete, {"destination_values": destination_values})
            counts[table][1] = result.rowcount if result.rowcount >= 0 else None
    return counts


def main():
    parser = argparse.ArgumentParser(description="Consolida os CNPJs nas tabelas de migracao depois da carga.")
    add_contratante_cnpj_arg(parser, "CNPJs de origem.")
    parser.add_argument("--consolidar-cnpj", required=True, help="CNPJ unico de destino.")
    parser.add_argument("--sqlserver-host", required=True)
    parser.add_argument("--sqlserver-port", type=int, default=1433)
    parser.add_argument("--sqlserver-db", required=True)
    parser.add_argument("--sqlserver-user", required=True)
    parser.add_argument("--sqlserver-password", required=True)
    parser.add_argument("--sqlserver-driver", default="ODBC Driver 17 for SQL Server")
    args = parser.parse_args()
    try:
        sources = parse_cnpjs(args.contratante_cnpj)
        destination = consolidation_cnpj(args.consolidar_cnpj, sources)
        if destination is None:
            raise ValueError("Informe o CNPJ de consolidacao.")
    except ValueError as exc:
        parser.error(str(exc))
    print(f"[INFO] Consolidando {', '.join(sources)} em {destination}.", flush=True)
    engine = build_engine(args)
    try:
        counts = consolidate(engine, sources, destination)
    finally:
        engine.dispose()
    for table, (updated, deleted) in counts.items():
        print(f"[OK] {table} | atualizadas={updated} | duplicadas_removidas={deleted}")
    return 0


if __name__ == "__main__":
    raise SystemExit(run_script(main, __file__))
