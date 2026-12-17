#!/usr/bin/env python
# -*- coding: utf-8 -*-

from __future__ import annotations

import argparse
from migracao_cnpj import consolidated_export_query
from contextlib import closing
from migracao_contrato_mapping import apply_contrato_mapping
from migracao_export_dates import adjust_export_datetimes
from migracao_project_filter import (
    CONTRATADAS_CTE, CONTRATADAS_ENTRADA_CTE, add_risk_default_args,
    parse_project_args, parse_risk_default_args, validate_risk_default,
)
from migracao_risco_planilha import (
    RISK_COLUMNS as PARQUET_COLUMN_ORDER, RISK_INTEGER_COLUMNS as INTEGER_COLS,
    add_risk_workbook_arg, load_risk_workbook, normalize_risk_workbook_arg,
)
from migracao_sql_export import iter_project_rows
import logging
import os
from pathlib import Path
from time import perf_counter

import pandas as pd
import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("export_riscos")


STRING_COLS = [col for col in PARQUET_COLUMN_ORDER if col not in INTEGER_COLS]
CNPJ_PUNCTUATION = str.maketrans("", "", "./-")


SQL_PROJETOS_RISCOS = "with " + CONTRATADAS_ENTRADA_CTE + r""",
projetos_base as materialized (
    select PRJ.id, PRJ.name as contrato_numero, CTR.cnpj /* cnpj_consolidavel */ as contratante_cnpj
    from project as PRJ
    inner join company as CTR on CTR.id = PRJ.company_id and CTR.deleted = false
    where PRJ.company_id = %(company_id)s::integer
      and PRJ.deleted = false
      and (%(project_ids)s::integer[] is null or PRJ.id = any(%(project_ids)s::integer[]))
      and (%(project_names)s::text[] is null or PRJ.name = any(%(project_names)s::text[]))
),
contratadas_filtradas as materialized (
    select distinct PC.project_id, PC.company_id
    from projetos_base as PB
    inner join project_company as PC on PC.project_id = PB.id and PC.deleted = false
    inner join company as CPN on CPN.id = PC.company_id and CPN.deleted = false
    inner join contratadas_entrada as F
            on F.project_id = PC.project_id
           and F.cnpj = regexp_replace(CPN.cnpj, '[^0-9]', '', 'g')
)
"""

SQL_ESCOPO_PLANILHA = SQL_PROJETOS_RISCOS + r"""
select distinct PB.id, PB.contrato_numero, ORIG.cnpj, PB.contratante_cnpj, PC.company_id
from projetos_base as PB
inner join company as ORIG on ORIG.id = %(company_id)s
inner join project_company as PC on PC.project_id = PB.id and PC.deleted = false
inner join company as CPN on CPN.id = PC.company_id and CPN.deleted = false
left join contratadas_filtradas as CF on CF.project_id = PB.id and CF.company_id = PC.company_id
where PC.company_id = any(%(planilha_contratada_ids)s::bigint[])
  and (%(contratada_cnpjs)s::text[] is null or CF.company_id is not null)
"""

SQL_RISCOS_CTES = SQL_PROJETOS_RISCOS.rstrip() + r""",
colaboradores_alvo as materialized (
    select distinct CTT.project_id, EMP.id as employee_id, CPN.id as contratada_identificador
    from projetos_base as PB
    inner join contract as CTT on CTT.project_id = PB.id and CTT.deleted = false
    inner join employee as EMP on EMP.id = CTT.employee_id and EMP.deleted = false
    inner join company as CPN on CPN.id = EMP.company_id and CPN.deleted = false
    left join contratadas_filtradas as CF
           on CF.project_id = PB.id and CF.company_id = CPN.id
    where %(contratada_cnpjs)s::text[] is null or CF.company_id is not null
),
agendas_colaboradores as materialized (
    select distinct CA.project_id, CA.employee_id, CA.contratada_identificador,
           RS.id as risk_schedule_id, RS.project_location_id
    from colaboradores_alvo as CA
    inner join risk_schedule as RS on RS.project_id = CA.project_id and RS.deleted = false
    inner join risk_schedule_employee as RSE
            on RSE.risk_schedule_id = RS.id and RSE.employee_id = CA.employee_id
           and RSE.deleted = false
),
atividades_agenda as materialized (
    select distinct A.risk_schedule_id, RA.id as risco_atividade_identificador,
           RA.name as risco_atividade_descricao,
           RAP.system_pendency_id as analise_objeto_identificador
    from (select distinct risk_schedule_id from agendas_colaboradores) as A
    inner join risk_schedule_activity as RSA
            on RSA.risk_schedule_id = A.risk_schedule_id and RSA.deleted = false
    inner join risk_activity as RA on RA.id = RSA.risk_activity_id and RA.deleted = false
    inner join risk_activity_system_pendency as RAP
            on RAP.risk_activity_id = RA.id and RAP.deleted = false
    where (%(pendency_ids)s::integer[] is null or RAP.system_pendency_id = any(%(pendency_ids)s::integer[]))
),
requisitos_risco as materialized (
    select distinct AG.project_id, AG.employee_id, AA.analise_objeto_identificador
    from agendas_colaboradores as AG
    inner join atividades_agenda as AA on AA.risk_schedule_id = AG.risk_schedule_id
    where AA.analise_objeto_identificador is not null
),
pendencias_colaboradores as materialized (
    select RR.project_id, PCY.pendency_id, RR.employee_id
    from requisitos_risco as RR
    inner join pendency as PCY
            on PCY.employee_id = RR.employee_id
           and PCY.project_id = RR.project_id
           and PCY.pendency_id = RR.analise_objeto_identificador
    where (
        PCY.deleted = false
        or (
            PCY.deleted = true and %(considerar_inactive)s
            and PCY.plan_id = 1
            and PCY.active_status in (
                'INACTIVE_BY_MOVEMENT', 'INACTIVE_BY_PROJECT_DEACTIVATION',
                'INACTIVE_BY_PROJECT_COMPANY_INACTIVATION'
            )
        )
    )

    union

    select RR.project_id, PCY.pendency_id, RR.employee_id
    from requisitos_risco as RR
    inner join pendency_employee as PE on PE.employee_id = RR.employee_id and PE.deleted = false
    inner join pendency as PCY
            on PCY.id = PE.pendency_id
           and PCY.project_id = RR.project_id
           and PCY.pendency_id = RR.analise_objeto_identificador
    where (
        PCY.deleted = false
        or (
            PCY.deleted = true and %(considerar_inactive)s
            and PCY.plan_id = 1
            and PCY.active_status in (
                'INACTIVE_BY_MOVEMENT', 'INACTIVE_BY_PROJECT_DEACTIVATION',
                'INACTIVE_BY_PROJECT_COMPANY_INACTIVATION'
            )
        )
    )
)
"""

SQL_RISCOS_REAIS = r"""
select distinct
       PB.contratante_cnpj,
       PB.contrato_numero,
       PB.id as _contrato_project_id,
       AG.contratada_identificador,
       AG.employee_id as colaborador_identificador,
       AA.risco_atividade_identificador,
       AA.risco_atividade_descricao,
       coalesce(FAC.name, 'MF - MOM') as risco_atividade_grupo_descricao,
       AA.analise_objeto_identificador
from agendas_colaboradores as AG
inner join atividades_agenda as AA on AA.risk_schedule_id = AG.risk_schedule_id
inner join projetos_base as PB on PB.id = AG.project_id
left join project_location as PL on PL.id = AG.project_location_id and PL.deleted = false
left join facility as FAC on FAC.id = PL.facility_id and FAC.deleted = false
where exists (
    select 1
    from pendencias_colaboradores as PC
    where PC.project_id = AG.project_id
      and PC.employee_id = AG.employee_id
      and PC.pendency_id = AA.analise_objeto_identificador
)
"""


SQL_SELECT = SQL_RISCOS_CTES + SQL_RISCOS_REAIS

SQL_SELECT_COM_PADRAO = SQL_RISCOS_CTES + ", riscos_reais as materialized (" + SQL_RISCOS_REAIS + r"""
),
colaboradores_elegiveis_para_padrao as (
    select CA.project_id, CA.contratada_identificador, CA.employee_id
    from colaboradores_alvo as CA
    inner join employee as EMP on EMP.id = CA.employee_id and EMP.name is not null
    where exists (
        select 1
        from contract as CTT
        inner join contract_regime as RGM on RGM.id = CTT.contract_regime_id and RGM.deleted = false
        where CTT.project_id = CA.project_id and CTT.employee_id = CA.employee_id
          and CTT.deleted = false
    )
      and exists (
        select 1
        from project_company as PC
        inner join project_company_plan as PCP on PCP.project_company_id = PC.id and PCP.deleted = false
        inner join plan as PLN on PLN.id = PCP.plan_id and PLN.deleted = false
        where PC.project_id = CA.project_id and PC.company_id = CA.contratada_identificador
          and PC.deleted = false
    )
      and (
        %(pendency_ids)s::integer[] is null
        or exists (
            select 1
            from pendency as P
            where P.project_id = CA.project_id and P.employee_id = CA.employee_id
              and P.pendency_id = any(%(pendency_ids)s::integer[])
              and (P.deleted = false or (P.deleted = true and %(considerar_inactive)s
                    and P.plan_id = 1 and P.active_status in (
                        'INACTIVE_BY_MOVEMENT', 'INACTIVE_BY_PROJECT_DEACTIVATION',
                        'INACTIVE_BY_PROJECT_COMPANY_INACTIVATION'
                    )))
        )
        or exists (
            select 1
            from pendency_employee as PE
            inner join pendency as P on P.id = PE.pendency_id
            inner join system_pendency as SYP on SYP.id = P.pendency_id
                and SYP.deleted = false and SYP.internal = false
            where PE.employee_id = CA.employee_id and PE.deleted = false
              and P.project_id = CA.project_id and P.pendency_id = any(%(pendency_ids)s::integer[])
              and (P.deleted = false or (P.deleted = true and %(considerar_inactive)s
                    and P.plan_id = 1 and P.active_status in (
                        'INACTIVE_BY_MOVEMENT', 'INACTIVE_BY_PROJECT_DEACTIVATION',
                        'INACTIVE_BY_PROJECT_COMPANY_INACTIVATION'
                    )))
        )
    )
),
grupos_mapeados as (
    select M.contrato_numero, M.grupo
    from unnest(%(grupo_contratos)s::text[], %(grupo_descricoes)s::text[]) as M(contrato_numero, grupo)
),
grupos_com_risco as (
    select distinct R._contrato_project_id, R.contratada_identificador, R.colaborador_identificador,
           coalesce(M.grupo, btrim(R.risco_atividade_grupo_descricao)) as grupo
    from riscos_reais as R
    left join grupos_mapeados as M on M.contrato_numero = btrim(coalesce(R.contrato_numero, ''))
),
grupos_alvo as (
    select distinct PB.contratante_cnpj, PB.contrato_numero, PB.id as _contrato_project_id,
           CA.contratada_identificador, CA.employee_id as colaborador_identificador,
           coalesce(M.grupo, btrim(coalesce(FAC.name, 'MF - MOM'))) as risco_atividade_grupo_descricao
    from colaboradores_elegiveis_para_padrao as CA
    inner join projetos_base as PB on PB.id = CA.project_id
    left join agendas_colaboradores as AG
           on AG.project_id = CA.project_id and AG.employee_id = CA.employee_id
          and AG.contratada_identificador = CA.contratada_identificador
    left join project_location as PL on PL.id = AG.project_location_id and PL.deleted = false
    left join facility as FAC on FAC.id = PL.facility_id and FAC.deleted = false
    left join grupos_mapeados as M on M.contrato_numero = btrim(coalesce(PB.contrato_numero, ''))
)
select * from riscos_reais
union all
select G.contratante_cnpj, G.contrato_numero, G._contrato_project_id,
       G.contratada_identificador, G.colaborador_identificador,
       0, %(risco_padrao_descricao)s::text, G.risco_atividade_grupo_descricao,
       O.analise_objeto_identificador
from grupos_alvo as G
cross join unnest(%(risco_padrao_analise_ids)s::integer[]) as O(analise_objeto_identificador)
where not exists (
    select 1 from grupos_com_risco as R
    where R._contrato_project_id = G._contrato_project_id
      and R.contratada_identificador = G.contratada_identificador
      and R.colaborador_identificador = G.colaborador_identificador
      and R.grupo = G.risco_atividade_grupo_descricao
)
"""


PROJECT_IDS_BASE_SQL = "with " + CONTRATADAS_CTE + r"""
select PRJ.id
from project as PRJ
where PRJ.company_id = %(company_id)s
  and (%(contratada_cnpjs)s::text[] is null or exists (
      select 1 from contratadas_filtradas as CF where CF.project_id = PRJ.id
  ))
  and (%(project_names)s::text[] is null or PRJ.name = any(%(project_names)s::text[]))
  and PRJ.deleted = false
"""

PROJECT_IDS_SQL_COM_PADRAO = PROJECT_IDS_BASE_SQL + "order by PRJ.id"

PROJECT_IDS_SQL = PROJECT_IDS_BASE_SQL + r"""
  and exists (
      select 1
      from pendency as PCY
      where (%(pendency_ids)s::integer[] is null or PCY.pendency_id = any(%(pendency_ids)s::integer[]))
        and PCY.project_id = PRJ.id
        and (
                PCY.deleted = false
             or (
                    PCY.deleted = true
                and (
                    %(considerar_inactive)s and (
                        PCY.plan_id = 1 and PCY.active_status in (
                            'INACTIVE_BY_MOVEMENT', 'INACTIVE_BY_PROJECT_DEACTIVATION',
                            'INACTIVE_BY_PROJECT_COMPANY_INACTIVATION'
                        )
                    )
                )
             )
        )
  )
  and exists (
      select 1
      from risk_schedule as RSK_SCH
           inner join risk_schedule_activity as RSK_SCH_ACT
                   on RSK_SCH_ACT.risk_schedule_id = RSK_SCH.id
                  and RSK_SCH_ACT.deleted = false
      where RSK_SCH.project_id = PRJ.id
        and RSK_SCH.deleted = false
  )
order by PRJ.id
"""


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Exporta riscos para Parquet.")
    p.add_argument("--company-id", type=int, required=True)

    p.add_argument("--out", required=True, help="Arquivo parquet de saída")
    p.add_argument("--grupos-csv", required=True, help="CSV com de/para de grupo de área")
    p.add_argument("--grupos-encoding", default="utf-8")
    p.add_argument("--grupos-sep", default=";")

    p.add_argument("--host", required=True)
    p.add_argument("--port", type=int, default=5432)
    p.add_argument("--db", dest="dbname", required=True)
    p.add_argument("--user", required=True)
    p.add_argument("--password", default=None)
    p.add_argument("--sslmode", default="require")

    p.add_argument("--chunksize", type=int, default=50000, help="Linhas por chunk")
    p.add_argument(
        "--project-block-size",
        type=int,
        default=int(os.getenv("MIGRACAO_RISCOS_PROJECT_BLOCK_SIZE", "1")),
        help="Quantidade de projetos por bloco (padrao: 1). Use 0 para executar a empresa inteira em uma unica query.",
    )
    p.add_argument("--workers", type=int, choices=range(1, 5), default=1,
                   help="Consultas em paralelo (padrao: 1). Acima de 1 requer projetos por bloco.")
    p.add_argument("--grupos-log-limit", type=int, default=20, help="Quantidade máxima de exemplos sem correspondência por chunk")

    add_risk_default_args(p)
    add_risk_workbook_arg(p)
    args = parse_risk_default_args(p, parse_project_args(p))
    normalize_risk_workbook_arg(p, args)
    return args


def ensure_output_path(path_str: str) -> Path:
    path = Path(path_str).expanduser()
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def _normalize_key_series(series: pd.Series) -> pd.Series:
    return series.astype("string").fillna("").str.strip()


def load_grupos_csv(csv_path: str, sep: str = ";", encoding: str = "latin1") -> pd.DataFrame:
    df_csv = pd.read_csv(
        csv_path,
        sep=sep,
        header=None,
        encoding=encoding,
        dtype="string",
    )

    if df_csv.shape[1] < 2:
        raise ValueError("O CSV de grupos deve possuir ao menos 2 colunas.")

    df_csv = df_csv.iloc[:, :2].copy()
    df_csv.columns = [
        "contrato_numero_csv",
        "novo_risco_atividade_grupo_descricao",
    ]

    for col in df_csv.columns:
        df_csv[col] = _normalize_key_series(df_csv[col])

    df_csv = df_csv.drop_duplicates(
        subset=["contrato_numero_csv"],
        keep="first",
    ).reset_index(drop=True)

    return df_csv


def apply_grupos_mapping(
    chunk: pd.DataFrame,
    grupos_df: pd.DataFrame,
    log_limit: int,
) -> tuple[pd.DataFrame, int, int, int, list[str]]:
    """
    Para cada linha do SQL:
    - procura correspondência no CSV apenas pela coluna contrato_numero
    - se encontrar, substitui risco_atividade_grupo_descricao pela coluna 2 do CSV
    - registra exemplos quando não encontrar no CSV
    - depois remove linhas duplicadas geradas
    """
    out = chunk.copy()

    out["contrato_numero"] = _normalize_key_series(out["contrato_numero"])
    out["risco_atividade_grupo_descricao"] = _normalize_key_series(out["risco_atividade_grupo_descricao"])

    merged = out.merge(
        grupos_df,
        how="left",
        left_on=["contrato_numero"],
        right_on=["contrato_numero_csv"],
    )

    matched_mask = merged["novo_risco_atividade_grupo_descricao"].notna()
    matched = int(matched_mask.sum())
    not_found = int((~matched_mask).sum())

    not_found_examples = (
        merged.loc[~matched_mask, ["contrato_numero", "risco_atividade_grupo_descricao"]]
        .drop_duplicates()
        .head(log_limit)
    )

    example_messages = [
        f"SEM MATCH | contrato_numero={row['contrato_numero']} | grupo_atual={row['risco_atividade_grupo_descricao']}"
        for _, row in not_found_examples.iterrows()
    ]

    merged["risco_atividade_grupo_descricao"] = merged["novo_risco_atividade_grupo_descricao"].fillna(
        merged["risco_atividade_grupo_descricao"]
    )

    merged = merged.drop(
        columns=[
            "contrato_numero_csv",
            "novo_risco_atividade_grupo_descricao",
        ],
        errors="ignore",
    )

    before_dedup = len(merged)
    merged = merged.drop_duplicates().reset_index(drop=True)
    duplicates_removed = before_dedup - len(merged)

    return merged, matched, not_found, duplicates_removed, example_messages



def build_parquet_schema() -> pa.Schema:
    return pa.schema([
        ("contratante_cnpj", pa.string()),
        ("contrato_numero", pa.string()),
        ("contratada_identificador", pa.int64()),
        ("colaborador_identificador", pa.int64()),
        ("risco_atividade_identificador", pa.int64()),
        ("risco_atividade_descricao", pa.string()),
        ("risco_atividade_grupo_descricao", pa.string()),
        ("analise_objeto_identificador", pa.int64()),
    ])


def normalize_batch(df: pd.DataFrame) -> pd.DataFrame:
    missing_cols = [col for col in PARQUET_COLUMN_ORDER if col not in df.columns]
    if missing_cols:
        raise RuntimeError(f"Query nao retornou colunas esperadas: {missing_cols}")

    columns = PARQUET_COLUMN_ORDER + [col for col in ["_contrato_project_id"] if col in df.columns]
    df = df[columns].copy()

    for col in INTEGER_COLS:
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")

    for col in STRING_COLS:
        df[col] = df[col].astype("string")

    return df


def empty_table(schema: pa.Schema) -> pa.Table:
    return pa.Table.from_pydict(
        {field.name: pa.array([], type=field.type) for field in schema},
        schema=schema,
    )


def chunked(values: list[int], size: int):
    for index in range(0, len(values), size):
        yield values[index:index + size]


def build_project_blocks(conn, args: argparse.Namespace, com_padrao=False) -> list[list[int] | None]:
    if args.project_block_size <= 0:
        return [None]

    with conn.cursor() as cur:
        sql = PROJECT_IDS_SQL_COM_PADRAO if com_padrao else PROJECT_IDS_SQL
        cur.execute(sql, {"company_id": args.company_id, "project_names": args.project_names, "pendency_ids": args.pendency_ids, "contratada_cnpjs": args.contratada_cnpjs, "contratada_project_ids": args.contratada_project_ids, "considerar_inactive": args.considerar_inactive})
        project_ids = [row[0] for row in cur.fetchall()]

    if not project_ids:
        return []

    return list(chunked(project_ids, args.project_block_size))


def risk_cnpj_key(value):
    return str(value).strip().translate(CNPJ_PUNCTUATION)


def workbook_risks_in_scope(conn, args, records, params):
    scope_sql, scope_params = consolidated_export_query(SQL_ESCOPO_PLANILHA, args, dict(
        params, project_ids=None, planilha_contratada_ids=sorted({row[2] for row in records}),
    ))
    with conn.cursor() as cur:
        cur.execute(scope_sql, scope_params)
        projects = cur.fetchall()
    mapping = getattr(args, "contrato_numero_mapping", {})
    by_key = {}
    for project_id, original_contract, original_cnpj, export_cnpj, provider in projects:
        if not original_contract:
            continue
        original_contract = original_contract.strip()
        export_contract = mapping.get(project_id, (original_contract,))[0]
        for cnpj in (risk_cnpj_key(original_cnpj), risk_cnpj_key(export_cnpj)):
            for contract in (original_contract, export_contract):
                by_key.setdefault((cnpj, contract, provider), set()).add((export_cnpj, export_contract))

    matched = []
    for row in records:
        destinations = by_key.get(row[:3], set())
        if len(destinations) > 1:
            raise ValueError(f"Contrato da planilha tem mais de um destino: {row[1]} / contratada {row[2]}.")
        if destinations:
            matched.append((*next(iter(destinations)), *row[2:]))
    unique = list(dict.fromkeys(matched))
    logger.info("Planilha: %s linhas lidas; %s no escopo da empresa; %s duplicadas; %s fora do escopo.",
                len(records), len(matched), len(matched) - len(unique), len(records) - len(matched))
    return unique


def risk_row_key(row):
    return (risk_cnpj_key(row[0]), str(row[1]).strip(), *row[2:])


def risk_group_key(row):
    return (*row[:4], row[6])


def remove_risks_covered_by_workbook(chunk, manual_keys, manual_real_groups):
    duplicates = replaced = 0
    keep = []
    for row in chunk.itertuples(index=False, name=None):
        key = risk_row_key(row)
        duplicate = key in manual_keys
        replaced_default = pd.notna(row[4]) and row[4] == 0 and risk_group_key(key) in manual_real_groups
        keep.append(not (duplicate or replaced_default))
        duplicates += duplicate and not replaced_default
        replaced += replaced_default
    return chunk.loc[keep], duplicates, replaced


def write_risk_chunk(writer, chunk, schema):
    table = pa.Table.from_pandas(chunk, schema=schema, preserve_index=False)
    table = adjust_export_datetimes(table)
    writer.write_table(table)


def export_to_parquet(args: argparse.Namespace, out_path: Path):
    started_export = perf_counter()
    if args.chunksize <= 0:
        raise ValueError("--chunksize precisa ser maior que zero.")
    if args.project_block_size < 0:
        raise ValueError("--project-block-size precisa ser maior ou igual a zero.")
    workers = getattr(args, "workers", 1)
    if not 1 <= workers <= 4 or (workers > 1 and not args.project_block_size):
        raise ValueError("--workers deve estar entre 1 e 4; acima de 1 requer --project-block-size maior que zero.")
    descricao, analise_ids = validate_risk_default(args.risco_padrao_descricao, args.risco_padrao_analise_id)
    com_padrao = descricao is not None
    workbook_path = getattr(args, "riscos_inclusao_xlsx", None)
    workbook_rows = load_risk_workbook(workbook_path) if workbook_path else []

    grupos_df = load_grupos_csv(
        csv_path=args.grupos_csv,
        sep=args.grupos_sep,
        encoding=args.grupos_encoding,
    )
    logger.info("CSV grupos carregado: %s registros de de/para", len(grupos_df))

    schema = build_parquet_schema()
    tmp_path = out_path.with_name(f"{out_path.name}.tmp")
    sql_select = (SQL_SELECT_COM_PADRAO if com_padrao else SQL_SELECT).strip().rstrip(";")
    params = {
        "company_id": args.company_id,
        "project_names": args.project_names,
        "pendency_ids": args.pendency_ids,
        "contratada_cnpjs": args.contratada_cnpjs,
        "contratada_project_ids": args.contratada_project_ids,
        "considerar_inactive": args.considerar_inactive,
    }
    if com_padrao:
        params.update({
            "risco_padrao_descricao": descricao,
            "risco_padrao_analise_ids": analise_ids,
            "grupo_contratos": grupos_df["contrato_numero_csv"].tolist(),
            "grupo_descricoes": grupos_df["novo_risco_atividade_grupo_descricao"].tolist(),
        })

    sql_select, params = consolidated_export_query(sql_select, args, params)
    tmp_path.unlink(missing_ok=True)
    total = 0
    total_matched = 0
    total_duplicates_removed = 0
    total_defaults_replaced = 0

    connect_kwargs = dict(host=args.host, port=args.port, dbname=args.dbname, user=args.user,
                          password=args.password, sslmode=args.sslmode)
    try:
        with closing(psycopg2.connect(**connect_kwargs)) as conn:
            if workers > 1:
                conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
            else:
                conn.set_session(readonly=True)
            project_blocks = build_project_blocks(conn, args, com_padrao)
            logger.info(
                "Executando consulta para company_id=%s em %s bloco(s); projetos por bloco=%s; chunks de %s linhas.",
                args.company_id, len(project_blocks), args.project_block_size, args.chunksize,
            )
            if not project_blocks:
                logger.info("Nenhum projeto elegivel encontrado para company_id=%s.", args.company_id)

            manual = workbook_risks_in_scope(conn, args, workbook_rows, params) if workbook_rows else []
            manual_keys = {risk_row_key(row) for row in manual}
            manual_real_groups = {risk_group_key(key) for key in manual_keys if key[4] != 0}
            if manual_real_groups:
                eligible = [row for row in manual if row[4] != 0
                            or risk_group_key(risk_row_key(row)) not in manual_real_groups]
                total_defaults_replaced += len(manual) - len(eligible)
                manual = eligible
            batches = iter_project_rows(
                conn, lambda: psycopg2.connect(connect_timeout=15, **connect_kwargs),
                workers, project_blocks, sql_select, params, args.chunksize, logger,
            )
            with pq.ParquetWriter(tmp_path, schema, compression="snappy") as parquet_writer, closing(batches):
                if manual:
                    manual_frame = normalize_batch(pd.DataFrame.from_records(manual, columns=PARQUET_COLUMN_ORDER))
                    write_risk_chunk(parquet_writer, manual_frame, schema)
                    total += len(manual)
                    logger.info("Registros adicionados pela planilha: %s", len(manual))

                for rows, cols, _ in batches:
                    if not rows:
                        continue

                    sql_rows = len(rows)
                    chunk = pd.DataFrame.from_records(rows, columns=cols)
                    chunk = normalize_batch(chunk)
                    chunk, matched, not_found, duplicates_removed, example_messages = apply_grupos_mapping(
                        chunk, grupos_df, args.grupos_log_limit
                    )
                    chunk = normalize_batch(chunk)

                    logger.info("Linhas do SQL processadas neste chunk: %s", sql_rows)
                    logger.info("Registros com correspond?ncia no CSV neste chunk: %s", matched)
                    logger.info("Registros sem correspond?ncia no CSV neste chunk: %s", not_found)
                    for message in example_messages:
                        logger.info(message)
                    logger.info("Linhas duplicadas removidas antes do parquet neste chunk: %s", duplicates_removed)

                    chunk = apply_contrato_mapping(chunk, args)
                    if manual_keys:
                        chunk, workbook_duplicates, replaced_defaults = remove_risks_covered_by_workbook(
                            chunk, manual_keys, manual_real_groups,
                        )
                        duplicates_removed += workbook_duplicates
                        total_defaults_replaced += replaced_defaults
                    total_duplicates_removed += duplicates_removed
                    total_matched += matched
                    if chunk.empty:
                        continue
                    write_risk_chunk(parquet_writer, chunk, schema)

                    total += len(chunk)
                    logger.info("Registros exportados acumulados: %s", total)

                if total == 0:
                    parquet_writer.write_table(empty_table(schema))
        tmp_path.replace(out_path)
    finally:
        tmp_path.unlink(missing_ok=True)

    logger.info("Arquivo parquet gerado com sucesso: %s", out_path)
    logger.info("Total de registros exportados: %s", total)
    elapsed = perf_counter() - started_export
    logger.info("Vazao media da exportacao: %.0f registros/s em %.3fs.", total / elapsed, elapsed)
    logger.info("Total de correspond?ncias no CSV: %s", total_matched)
    logger.info("Total de linhas duplicadas removidas: %s", total_duplicates_removed)
    if workbook_path:
        logger.info("Total de riscos padrao substituidos pela planilha: %s", total_defaults_replaced)

def main():
    args = parse_args()
    out_path = ensure_output_path(args.out)
    export_to_parquet(args, out_path)


if __name__ == "__main__":
    from migracao_logging import run_script

    raise SystemExit(run_script(main, __file__))
