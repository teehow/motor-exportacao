import json
from collections import Counter
from pathlib import Path
import random
import re
import sqlite3
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
sys.path.insert(0, str(ROOT / 'painel_migracao'))
import exportar_riscos as riscos
import executar_migracao as executor
import core


def sqlite_sql(sql):
    sql = sql.replace(
        'unnest(%(risco_padrao_analise_ids)s::integer[]) as O(analise_objeto_identificador)',
        '(select value as analise_objeto_identificador from json_each(:risco_padrao_analise_ids)) as O',
    )
    sql = re.sub(
        r'unnest\(%\(grupo_contratos\)s::text\[\],\s*%\(grupo_descricoes\)s::text\[\]\) as M\(contrato_numero, grupo\)',
        '(select C.value as contrato_numero, G.value as grupo from json_each(:grupo_contratos) C '
        'join json_each(:grupo_descricoes) G on G.key = C.key) as M', sql,
    ).replace('btrim(', 'trim(')
    sql = re.sub(
        r'unnest\(%\(contratada_cnpjs\)s::text\[\],\s*%\(contratada_project_ids\)s::integer\[\]\)\s+as F\(cnpj, project_id\)',
        '(select C.value as cnpj, P.value as project_id from json_each(:contratada_cnpjs) C '
        'join json_each(:contratada_project_ids) P on P.key = C.key) as F', sql,
    )
    sql = re.sub(r'=\s*any\(%\((\w+)\)s::\w+\[\]\)',
                 lambda m: f'in (select value from json_each(:{m[1]}))', sql)
    sql = sql.replace('= any(PAR.project_ids)',
                      'in (select value from json_each(PAR.project_ids))')
    sql = re.sub(r'%\((\w+)\)s', r':\1', sql)
    return re.sub(r'::(?:integer|text)(?:\[\])?', '', sql)


DDL = '''
create table project(id integer primary key, name text, company_id integer, deleted boolean);
create table company(id integer primary key, cnpj text, deleted boolean);
create table project_company(id integer primary key, project_id integer, company_id integer, deleted boolean);
create table employee(id integer primary key, company_id integer, deleted boolean, name text);
create table contract(project_id integer, employee_id integer, deleted boolean, contract_regime_id integer);
create table contract_regime(id integer primary key, deleted boolean);
create table project_company_plan(project_company_id integer, plan_id integer, deleted boolean);
create table plan(id integer primary key, deleted boolean);
create table system_pendency(id integer primary key, deleted boolean, internal boolean);
create table pendency(id integer primary key, project_id integer, employee_id integer,
    pendency_id integer, deleted boolean, plan_id integer, active_status text);
create table pendency_employee(pendency_id integer, employee_id integer, deleted boolean);
create table risk_schedule(id integer primary key, project_id integer, project_location_id integer, deleted boolean);
create table risk_schedule_employee(risk_schedule_id integer, employee_id integer, deleted boolean);
create table risk_schedule_activity(risk_schedule_id integer, risk_activity_id integer, deleted boolean);
create table risk_activity(id integer primary key, name text, deleted boolean);
create table risk_activity_system_pendency(risk_activity_id integer, system_pendency_id integer, deleted boolean);
create table project_location(id integer primary key, facility_id integer, deleted boolean);
create table facility(id integer primary key, name text, deleted boolean);
'''


def fixture(seed):
    rng = random.Random(seed)
    db = sqlite3.connect(':memory:')
    db.create_function('regexp_replace', 4, lambda s, p, r, flags: None if s is None else re.sub(p, r, s))
    db.executescript(DDL)

    def insert(table, rows):
        rows = list(rows)
        db.executemany(f'insert into {table} values ({",".join("?" for _ in rows[0])})', rows)

    def deleted():
        return rng.choices([0, 1, None], [8, 2, 1])[0]

    insert('company', [(7455, '00000001000100', 0)] + [
        (i, '00.000.000/0001-01' if i == 1 else f'{i:014}', 0 if i < 3 else deleted())
        for i in range(1, 5)
    ])
    insert('project', [(i, f'P{i}', 7455 if i < 4 else 999, 0 if i < 3 else deleted()) for i in range(1, 5)])
    insert('project_company', [(1, 1, 1, 0), (2, 1, 1, 0)] + [
        (3 + i, rng.randint(1, 4), rng.randint(1, 4), deleted()) for i in range(20)
    ])
    insert('employee', [(1, 1, 0, 'E1')] + [(i, rng.randint(1, 4), deleted(), f'E{i}') for i in range(2, 21)])
    insert('contract', [(1, 1, 0, 1), (1, 1, 0, 1)] + [
        (rng.randint(1, 4), rng.randint(1, 20), deleted(), 1) for _ in range(80)
    ])
    statuses = ['INACTIVE_BY_MOVEMENT', 'INACTIVE_BY_PROJECT_DEACTIVATION',
                'INACTIVE_BY_PROJECT_COMPANY_INACTIVATION', 'OTHER', None]
    insert('pendency', [(1, 1, 1, 1, 0, 1, None)] + [
        (i, rng.randint(1, 4), rng.choice([None] + list(range(1, 21))),
         rng.choice([None, 1, 2, 3]), deleted(), rng.choice([None, 1, 2]), rng.choice(statuses))
        for i in range(2, 71)
    ])
    insert('pendency_employee', [(1, 1, 0), (1, 1, 0)] + [
        (rng.randint(1, 70), rng.choice([None] + list(range(1, 21))), deleted()) for _ in range(180)
    ])
    insert('risk_schedule', [(1, 1, None, 0)] + [
        (i, rng.randint(1, 4), rng.choice([None, 1, 2, 3, 999]), deleted()) for i in range(2, 19)
    ])
    insert('risk_schedule_employee', [(1, 1, 0), (1, 1, 0)] + [
        (rng.randint(1, 18), rng.randint(1, 20), deleted()) for _ in range(180)
    ])
    insert('risk_schedule_activity', [(1, 1, 0), (1, 1, 0)] + [
        (rng.randint(1, 18), rng.randint(1, 7), deleted()) for _ in range(80)
    ])
    insert('risk_activity', [(1, 'Atividade1', 0)] + [
        (i, rng.choice([None, 'Atividade1', f'Atividade{i}']), deleted()) for i in range(2, 8)
    ])
    insert('risk_activity_system_pendency', [(1, 1, 0), (1, 1, 0)] + [
        (rng.randint(1, 7), rng.choice([None, 1, 2, 3]), deleted()) for _ in range(24)
    ])
    insert('project_location', [(i, i, deleted()) for i in range(1, 4)])
    insert('facility', [(i, rng.choice([None, 'MF - MOM', 'Grupo']), deleted()) for i in range(1, 4)])
    return db


# Independent projection of the eligibility rules, without optimized CTEs.
REFERENCE_SQL = '''
select distinct CTR.cnpj, PRJ.name, PRJ.id, CPN.id, EMP.id, RA.id, RA.name,
       coalesce(FAC.name, 'MF - MOM'), RAP.system_pendency_id
from project PRJ
join company CTR on CTR.id = PRJ.company_id and CTR.deleted = false
join contract CTT on CTT.project_id = PRJ.id and CTT.deleted = false
join employee EMP on EMP.id = CTT.employee_id and EMP.deleted = false
join company CPN on CPN.id = EMP.company_id and CPN.deleted = false
join risk_schedule RS on RS.project_id = PRJ.id and RS.deleted = false
join risk_schedule_employee RSE on RSE.risk_schedule_id = RS.id
     and RSE.employee_id = EMP.id and RSE.deleted = false
join risk_schedule_activity RSA on RSA.risk_schedule_id = RS.id and RSA.deleted = false
join risk_activity RA on RA.id = RSA.risk_activity_id and RA.deleted = false
join risk_activity_system_pendency RAP on RAP.risk_activity_id = RA.id and RAP.deleted = false
left join project_location PL on PL.id = RS.project_location_id and PL.deleted = false
left join facility FAC on FAC.id = PL.facility_id and FAC.deleted = false
where PRJ.company_id = :company_id and PRJ.deleted = false
  and (:project_ids is null or PRJ.id in (select value from json_each(:project_ids)))
  and (:project_names is null or PRJ.name in (select value from json_each(:project_names)))
  and (:pendency_ids is null or RAP.system_pendency_id in (select value from json_each(:pendency_ids)))
  and (:contratada_cnpjs is null or exists (
      select 1 from project_company PC
      where PC.project_id = PRJ.id and PC.company_id = CPN.id and PC.deleted = false
        and exists (
            select 1 from json_each(:contratada_cnpjs) C
            join json_each(:contratada_project_ids) P on P.key = C.key
            where C.value = regexp_replace(CPN.cnpj, '[^0-9]', '', 'g')
              and P.value = PC.project_id
        )
  ))
  and exists (
      select 1 from pendency P
      where P.project_id = PRJ.id and P.pendency_id = RAP.system_pendency_id
        and (P.deleted = false or (P.deleted = true and :considerar_inactive and P.plan_id = 1
             and P.active_status in ('INACTIVE_BY_MOVEMENT', 'INACTIVE_BY_PROJECT_DEACTIVATION',
                                     'INACTIVE_BY_PROJECT_COMPANY_INACTIVATION')))
        and (P.employee_id = EMP.id or exists (
            select 1 from pendency_employee PE
            where PE.pendency_id = P.id and PE.employee_id = EMP.id and PE.deleted = false
        ))
  )
'''


class RiskSqlTests(unittest.TestCase):
    def test_default_risk_fills_missing_groups_only_for_exportable_project_links(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.create_function('regexp_replace', 4, lambda s, p, r, flags: re.sub(p, r, s))
        db.executescript(DDL + """
            insert into company values (7455,'00000000007455',0),(1,'00000000000001',0),(2,'00000000000002',0);
            insert into project values (1,'P1',7455,0),(2,'P2',7455,0);
            insert into project_company values (1,1,1,0),(2,2,1,0),(3,1,2,0);
            insert into employee values (10,1,0,'A'),(20,1,0,'B'),(30,2,0,'C'),(40,1,1,'D'),
                (50,1,0,'E'),(60,1,0,null);
            insert into contract values (1,10,0,1),(1,20,0,1),(1,30,0,1),(1,40,0,1),(2,10,0,1),
                (1,50,0,2),(1,60,0,1);
            insert into contract_regime values (1,0),(2,1);
            insert into plan values (1,0),(2,1);
            insert into project_company_plan values (1,1,0),(2,1,0),(3,2,0);
            insert into system_pendency values (1,0,0),(2,0,1);
            insert into facility values (1,'Grupo A',0),(2,'Grupo B',0);
            insert into project_location values (1,1,0),(2,2,0);
            insert into risk_schedule values (1,1,1,0),(2,1,2,0),(3,1,2,0);
            insert into risk_schedule_employee values (1,10,0),(2,10,0),(3,10,0);
            insert into risk_schedule_activity values (1,5,0);
            insert into risk_activity values (5,'Risco real',0);
            insert into risk_activity_system_pendency values (5,1,0);
            insert into pendency values (1,1,10,1,0,1,null),(2,1,null,1,0,1,null),
                (3,2,null,2,0,1,null),(4,1,50,1,0,1,null),(5,1,60,1,0,1,null),
                (6,1,30,1,0,1,null),(7,2,10,1,1,1,'INACTIVE_BY_MOVEMENT');
            insert into pendency_employee values (2,20,0),(3,10,0);
        """)
        params = dict(company_id=7455, project_ids=None, project_names='["P1","P2"]',
                      pendency_ids='[1]', contratada_cnpjs='["00000000000001","00000000000001","00000000000002"]',
                      contratada_project_ids='[1,2,1]', considerar_inactive=False,
                      risco_padrao_descricao='Sem risco', risco_padrao_analise_ids='[99]',
                      grupo_contratos='[]', grupo_descricoes='[]')
        sql = sqlite_sql(riscos.SQL_SELECT_COM_PADRAO)
        result = db.execute(sql, params).fetchall()
        self.assertEqual(Counter(row[2:] for row in result), Counter([
            (1, 1, 10, 5, 'Risco real', 'Grupo A', 1),
            (1, 1, 10, 0, 'Sem risco', 'Grupo B', 99),
            (1, 1, 20, 0, 'Sem risco', 'MF - MOM', 99),
        ]))
        multiple = db.execute(sql, dict(params, risco_padrao_analise_ids='[1,2]')).fetchall()
        self.assertCountEqual(multiple, [
            output for row in result for output in
            ([row] if row[5] != 0 else [(*row[:-1], 1), (*row[:-1], 2)])
        ])
        batch = pd.DataFrame(multiple, columns=[
            'contratante_cnpj', 'contrato_numero', '_contrato_project_id', *riscos.PARQUET_COLUMN_ORDER[2:],
        ])
        empty_mapping = pd.DataFrame(columns=['contrato_numero_csv', 'novo_risco_atividade_grupo_descricao'])
        mapped_batch, _, _, dropped, _ = riscos.apply_grupos_mapping(batch, empty_mapping, 0)
        self.assertEqual(dropped, 0)
        self.assertCountEqual(mapped_batch.loc[mapped_batch['risco_atividade_identificador'] == 0,
                                              'analise_objeto_identificador'].tolist(), [1, 1, 2, 2])
        self.assertEqual(db.execute(sqlite_sql(riscos.PROJECT_IDS_SQL), params).fetchall(), [(1,)])
        self.assertEqual(db.execute(sqlite_sql(riscos.PROJECT_IDS_SQL_COM_PADRAO), params).fetchall(), [(1,), (2,)])
        mapped = db.execute(sql, dict(params, grupo_contratos='["P1"]', grupo_descricoes='["Novo grupo"]')).fetchall()
        self.assertEqual(Counter(row[2:] for row in mapped if row[5] == 0), Counter([
            (1, 1, 20, 0, 'Sem risco', 'Novo grupo', 99),
        ]))
        excluded = db.execute(sql, dict(params, pendency_ids='[2]')).fetchall()
        self.assertEqual(excluded, [])
        for extra in (dict(pendency_ids=None), dict(considerar_inactive=True)):
            with self.subTest(extra=extra):
                included = db.execute(sql, dict(params, **extra)).fetchall()
                self.assertEqual(Counter(included) - Counter(result), Counter({
                    ('00000000007455', 'P2', 2, 1, 10, 0, 'Sem risco', 'MF - MOM', 99): 1,
                }))
                self.assertEqual(Counter(result) - Counter(included), Counter())

        # O filtro de elegibilidade nao interfere na consulta de atividades reais.
        db.execute('update plan set deleted = true')
        expected_real = [row for row in result if row[5] != 0]
        self.assertEqual(db.execute(sql, params).fetchall(), expected_real)
        self.assertEqual(db.execute(sqlite_sql(riscos.SQL_SELECT), params).fetchall(), expected_real)

    def test_sql_rules_and_project_by_project_equivalence(self):
        sql = sqlite_sql(riscos.SQL_SELECT)
        for seed in range(60):
            db = fixture(seed)
            self.addCleanup(db.close)
            for variant in range(12):
                with self.subTest(seed=seed, variant=variant):
                    params = dict(company_id=7455, project_ids=None, project_names=None,
                                  pendency_ids=None, contratada_cnpjs=None, contratada_project_ids=None,
                                  considerar_inactive=bool(variant % 2))
                    if variant >= 2:
                        params['contratada_cnpjs'] = ['00000000000101', '00000000000002']
                        params['contratada_project_ids'] = [1, 2]
                    if variant >= 4:
                        params['pendency_ids'] = [1, 2]
                    if variant >= 6:
                        params.update(project_ids=[1, 3], project_names=['P1', 'P2'])
                    if variant in (8, 9):
                        params['contratada_cnpjs'] = []
                        params['contratada_project_ids'] = []
                    if variant in (10, 11):
                        params['pendency_ids'] = []
                    bound = {k: json.dumps(v) if isinstance(v, list) else v for k, v in params.items()}
                    expected = Counter(db.execute(REFERENCE_SQL, bound).fetchall())
                    self.assertEqual(Counter(db.execute(sql, bound).fetchall()), expected)
                    separate = Counter()
                    for project_id in range(1, 5):
                        if params['project_ids'] is None or project_id in params['project_ids']:
                            separate.update(db.execute(sql, dict(bound, project_ids=json.dumps([project_id]))).fetchall())
                    self.assertEqual(separate, expected)

    def test_all_inactivation_statuses_and_indirect_link(self):
        db = fixture(0)
        self.addCleanup(db.close)
        db.execute('delete from pendency')
        db.execute('delete from pendency_employee')
        params = dict(company_id=7455, project_ids='[1]', project_names=None,
                      pendency_ids='[1]', contratada_cnpjs=None, contratada_project_ids=None, considerar_inactive=False)
        sql = sqlite_sql(riscos.SQL_SELECT)
        self.assertEqual(db.execute(sql, params).fetchall(), [])
        for status in ('INACTIVE_BY_MOVEMENT', 'INACTIVE_BY_PROJECT_DEACTIVATION',
                       'INACTIVE_BY_PROJECT_COMPANY_INACTIVATION'):
            with self.subTest(status=status):
                db.execute('delete from pendency')
                db.execute('delete from pendency_employee')
                db.execute('insert into pendency values (1,1,null,1,1,1,?)', (status,))
                db.execute('insert into pendency_employee values (1,1,0)')
                self.assertEqual(db.execute(sql, params).fetchall(), [])
                result = db.execute(sql, dict(params, considerar_inactive=True)).fetchall()
                self.assertTrue(any(row[4] == 1 and row[5] == 1 for row in result))
                db.execute('update pendency_employee set deleted=1')
                self.assertEqual(db.execute(sql, dict(params, considerar_inactive=True)).fetchall(), [])


class RiskExportTests(unittest.TestCase):
    def test_panel_and_executor_pass_default_only_to_risk_exporter(self):
        flags = ['--risco-padrao-descricao', 'Sem risco', '--risco-padrao-analise-id', '1,', '2', '1']
        with patch.object(sys, 'argv', ['executar_migracao.py', '--company-id', '1', *flags]):
            args = executor.parse_args()
        self.assertEqual((args.risco_padrao_descricao, args.risco_padrao_analise_id), ('Sem risco', [1, 2]))
        with patch.object(sys, 'argv', ['executar_migracao.py', '--company-id', '1', *flags[:2]]), patch('sys.stderr'):
            with self.assertRaises(SystemExit):
                executor.parse_args()
        config = core.defaults()
        config.update(company_ids='1', mode='Somente exportacao', groups=['riscos', 'contratos'],
                      risco_padrao=dict(descricao='Sem risco', analise_id='1, 2; 1'))
        for step in core.build_steps(config, ROOT / 'saida'):
            command = step['command']
            if step['group'] == 'riscos':
                with patch.object(sys, 'argv', command[1:]):
                    args = riscos.parse_args()
                self.assertEqual((args.risco_padrao_descricao, args.risco_padrao_analise_id), ('Sem risco', [1, 2]))
            else:
                self.assertFalse(any(value.startswith('--risco-padrao-') for value in command))

    def test_default_risk_ids_reject_invalid_lists_and_keep_single_id_compatibility(self):
        self.assertEqual(riscos.validate_risk_default('Sem risco', 99), ('Sem risco', [99]))
        self.assertEqual(riscos.validate_risk_default(None, None), (None, None))
        for value in ('', ',;', '1, 0', '1, x', '1, -2', '1, 2147483648'):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, 'inteiros positivos'):
                riscos.validate_risk_default('Sem risco', value)

    def test_defaults_and_explicit_block_override(self):
        command = ['exportar_riscos.py', '--company-id', '1', '--out', 'riscos.parquet',
                   '--grupos-csv', 'grupos.csv', '--host', 'origem', '--db', 'teste', '--user', 'leitura']
        with patch.dict('os.environ', {}, clear=True), patch.object(sys, 'argv', command):
            self.assertEqual(riscos.parse_args().project_block_size, 1)
        with patch.dict('os.environ', {}, clear=True), patch.object(sys, 'argv', command + ['--project-block-size', '10']):
            self.assertEqual(riscos.parse_args().project_block_size, 10)
        with patch.dict('os.environ', {}, clear=True), patch.object(sys, 'argv', ['executar_migracao.py', '--company-id', '1']):
            self.assertEqual(executor.parse_args().riscos_project_block_size, 1)
        self.assertEqual(core.defaults()['tuning']['riscos_project_block_size'], 1)

    def export(self, folder, fail=False, projects=(11, 22), com_padrao=False):
        args = SimpleNamespace(company_id=7455, project_names=['P11', 'P22'], pendency_ids=[1],
                               contratada_cnpjs=['00000000000001', '00000000000001'],
                               contratada_project_ids=[11, 22], considerar_inactive=True,
                               risco_padrao_descricao='Sem risco' if com_padrao else None,
                               risco_padrao_analise_id=99 if com_padrao else None,
                               project_block_size=1, chunksize=1, grupos_csv='nao-utilizado.csv',
                               grupos_sep=';', grupos_encoding='utf-8', grupos_log_limit=0,
                               host='teste', port=5432, dbname='teste', user='teste', password='',
                               sslmode='disable', contrato_numero_mapping={11: ('NOVO11', 'OS11')})
        selection = Mock()
        selection.__enter__ = Mock(return_value=selection)
        selection.__exit__ = Mock(return_value=False)
        selection.fetchall.return_value = [(p,) for p in projects]
        connection = Mock()
        cursors = []

        def cursor(name=None):
            if name is None:
                return selection
            index = len(cursors)
            project = projects[index]
            cur = Mock()
            cur.__enter__ = Mock(return_value=cur)
            cur.__exit__ = Mock(return_value=False)
            columns = riscos.PARQUET_COLUMN_ORDER + ['_contrato_project_id']
            cur.description = [(col,) for col in columns]
            activity = (0, 'Sem risco', 'MF - MOM', 99) if com_padrao else (1, 'Atividade', 'MF - MOM', 1)
            row = ('00000001000100', f'P{project}', 1, project, *activity, project)
            cur.fetchmany.side_effect = [[row], []]
            if fail and index == 1:
                cur.execute.side_effect = RuntimeError('falha simulada no segundo projeto')
            cursors.append(cur)
            return cur

        connection.cursor.side_effect = cursor
        groups = pd.DataFrame({'contrato_numero_csv': ['P11', 'P22'],
                               'novo_risco_atividade_grupo_descricao': ['Grupo11', 'Grupo22']})
        out = folder / 'riscos.parquet'
        try:
            with patch.object(riscos.psycopg2, 'connect', return_value=connection), \
                    patch.object(riscos, 'load_grupos_csv', return_value=groups), \
                    self.assertLogs(riscos.logger, level='INFO') as logs:
                riscos.export_to_parquet(args, out)
        finally:
            connection.close.assert_called_once()
        return out, selection, cursors, logs.output

    def test_default_risk_uses_extended_selection_and_writes_zero_to_parquet(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            out, selection, cursors, _ = self.export(Path(folder), com_padrao=True)
            table = pq.read_table(out)
            self.assertEqual(table['risco_atividade_identificador'].to_pylist(), [0, 0])
            self.assertEqual(table['risco_atividade_descricao'].to_pylist(), ['Sem risco'] * 2)
            self.assertEqual(table['analise_objeto_identificador'].to_pylist(), [99, 99])
            self.assertEqual(table['risco_atividade_grupo_descricao'].to_pylist(), ['Grupo11', 'Grupo22'])
        self.assertEqual(selection.execute.call_args.args[0], riscos.PROJECT_IDS_SQL_COM_PADRAO)
        sql, params = cursors[0].execute.call_args.args
        self.assertEqual(sql, riscos.SQL_SELECT_COM_PADRAO.strip())
        self.assertEqual(params['risco_padrao_analise_ids'], [99])
        self.assertEqual(params['grupo_contratos'], ['P11', 'P22'])

    def test_all_projects_share_one_parquet_and_keep_filters_mappings(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            out, selection, cursors, logs = self.export(Path(folder))
            table = pq.read_table(out)
            self.assertEqual(table.num_rows, 2)
            self.assertEqual(table['colaborador_identificador'].to_pylist(), [11, 22])
            self.assertEqual(table['contrato_numero'].to_pylist(), ['NOVO11', 'P22'])
            self.assertEqual(table['risco_atividade_grupo_descricao'].to_pylist(), ['Grupo11', 'Grupo22'])
            self.assertEqual(table.column_names, riscos.PARQUET_COLUMN_ORDER)
            self.assertFalse(out.with_name(out.name + '.tmp').exists())
        selection.execute.assert_called_once()
        for project, cur in zip((11, 22), cursors):
            sql, params = cur.execute.call_args.args
            self.assertEqual(sql, riscos.SQL_SELECT.strip())
            self.assertEqual(params['project_ids'], [project])
            self.assertEqual(params['project_names'], ['P11', 'P22'])
            self.assertEqual(params['pendency_ids'], [1])
            self.assertEqual(params['contratada_cnpjs'], ['00000000000001', '00000000000001'])
            self.assertEqual(params['contratada_project_ids'], [11, 22])
            self.assertTrue(params['considerar_inactive'])
        self.assertTrue(any('Total de registros exportados: 2' in line for line in logs))
        self.assertEqual(sum('concluido: 1 registros em ' in line for line in logs), 2)

    def test_failure_preserves_existing_output_and_removes_partial(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            out = Path(folder) / 'riscos.parquet'
            out.write_bytes(b'arquivo anterior')
            with self.assertRaisesRegex(RuntimeError, 'segundo projeto'):
                self.export(Path(folder), fail=True)
            self.assertEqual(out.read_bytes(), b'arquivo anterior')
            self.assertFalse(out.with_name(out.name + '.tmp').exists())

    def test_no_projects_writes_valid_empty_parquet(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            out, _, cursors, _ = self.export(Path(folder), projects=())
            self.assertEqual(pq.read_table(out).num_rows, 0)
            self.assertEqual(pq.read_schema(out).names, riscos.PARQUET_COLUMN_ORDER)
            self.assertEqual(cursors, [])


if __name__ == '__main__':
    unittest.main()
