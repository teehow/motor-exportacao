from collections import Counter
import json
from pathlib import Path
import re
import sqlite3
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
import exportar_integracoes as integracoes


def sqlite_sql(sql):
    sql = re.sub(
        r'unnest\(%\(contratada_cnpjs\)s::text\[\],\s*%\(contratada_project_ids\)s::integer\[\]\)\s+as F\(cnpj, project_id\)',
        '(select C.value as cnpj, P.value as project_id from json_each(:contratada_cnpjs) C '
        'join json_each(:contratada_project_ids) P on P.key = C.key) as F', sql,
    )
    sql = re.sub(r'=\s*any\(%\((\w+)\)s::\w+\[\]\)',
                 lambda m: f'in (select value from json_each(:{m[1]}))', sql)
    sql = re.sub(r'%\((\w+)\)s', r':\1', sql)
    sql = re.sub(r'(\w+\.\w+)::text\b(?!\[)', r'cast(\1 as text)', sql)
    sql = re.sub(r'::(?:integer|text)(?:\[\])?', '', sql)
    sql = sql.replace('unnest(tcc.week_days)', 'json_each(tcc.week_days)')
    return sql.replace('case diasemana', 'case diasemana.value')


class StringAgg:
    def __init__(self):
        self.values = []
        self.separator = ','

    def step(self, value, separator):
        self.separator = separator
        if value is not None:
            self.values.append(value)

    def finalize(self):
        return self.separator.join(self.values) if self.values else None


class TrainingSelectionTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)
        self.db.create_function('regexp_replace', 4, lambda s, p, r, flags: None if s is None else re.sub(p, r, s))
        self.db.create_function('to_char', 2, lambda value, fmt: None if value is None else value[:5])
        self.db.create_aggregate('string_agg', 2, StringAgg)
        self.db.executescript('''
            create table company(id integer primary key, cnpj text, deleted boolean);
            create table project(id integer primary key, company_id integer, name text, deleted boolean);
            create table employee(id integer primary key, company_id integer, deleted boolean);
            create table contract(id integer primary key, employee_id integer, project_id integer, deleted boolean);
            create table project_company(id integer primary key, project_id integer, company_id integer, deleted boolean);
            create table training_class_config(id integer primary key, short_name text, name text, address text,
                validity_in_months integer, start_hour text, end_hour text, week_days text, deleted boolean);
            create table training_class(id integer primary key, training_class_config_id integer,
                training_date text, vacancy_number integer, deleted boolean);
            create table training_class_employee(id integer primary key, training_class_id integer,
                contract_id integer, provider_id integer, status text, updated_at text, score integer,
                created_at text, deleted boolean);
            create table training_class_action_log(id integer primary key, training_class_id integer,
                affected_employee_id integer, action text, new_employee_status text, editor_account_id integer);
            create table account(id integer primary key, deleted boolean, active boolean, uid text);
            create table account_company(account_id integer, company_id integer, deleted boolean);
            create table project_company_account(account_id integer, project_company_id integer, deleted boolean);
            insert into company values (7455,'00000000007455',0),(1,'00.000.000/0000-01',0),(2,'00000000000002',0);
            insert into project values (7,7455,'P7',0),(8,7455,'P8',0);
            insert into employee values (10,1,0),(11,1,0);
            insert into contract values (100,10,7,0),(101,10,7,0),(102,11,7,0),(103,10,8,0);
            insert into project_company values (1,7,1,0),(2,8,1,0);
            insert into training_class_config values
                (1,'T1','NR10','Endereco1',12,'08:00:00','12:00:00','["MONDAY","FRIDAY"]',0),
                (2,'T2','NR10','Endereco2',24,'09:00:00','13:00:00','["TUESDAY"]',0),
                (3,'T3','NR20','Endereco3',6,'10:00:00','14:00:00','["WEDNESDAY"]',0);
            insert into training_class values
                (1,1,'2026-10-30',20,0),(2,2,'2026-10-30',30,0),
                (3,3,'2026-10-30',40,0),(4,1,'2026-10-31',20,0);
            insert into account values (50,0,1,'autor');
            insert into account_company values (50,7455,0);
            insert into training_class_action_log values
                (1,1,10,'UPDATED_EMPLOYEE_STATUS','APPROVED',50),
                (2,2,10,'UPDATED_EMPLOYEE_STATUS','APPROVED',50);
        ''')
        self.params = dict(company_id=7455, project_names=None, contratada_cnpjs=None, contratada_project_ids=None)
        self.sql = sqlite_sql(integracoes.SQL_SELECT)

    def add(self, identifier, status='APPROVED', created='2026-10-01 08:00:00',
            training_class=1, contract=100, provider=1, deleted=False):
        self.db.execute('insert into training_class_employee values (?,?,?,?,?,?,?,?,?)',
                        (identifier, training_class, contract, provider, status,
                         f'2026-10-{identifier:02} 12:34:56', identifier, created, deleted))

    def result(self, **params):
        return [dict(row) for row in self.db.execute(self.sql, dict(self.params, **params))]

    def test_status_priority_beats_newer_creation(self):
        statuses = ['APPROVED', 'DISAPPROVED', 'ABSENT', 'NOT_EVALUATED']
        expected = [(1, None), (0, 0), (0, 1), (None, None)]
        for offset in range(len(statuses)):
            with self.subTest(best=statuses[offset]):
                self.db.execute('delete from training_class_employee')
                for index, status in enumerate(statuses[offset:], start=1):
                    self.add(index, status, created=f'2026-10-{index:02} 08:00:00')
                rows = self.result()
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]['colaborador_nota'], 1)
                self.assertEqual((rows[0]['colaborador_aprovado'], rows[0]['colaborador_motivo_reprovacao']), expected[offset])

    def test_newest_creation_wins_across_classes_and_configs_with_same_name(self):
        self.add(1, created='2026-10-01 08:00:00')
        self.add(2, created='2026-10-02 08:00:00', training_class=2)
        rows = self.result()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['colaborador_nota'], 2)
        self.assertEqual(rows[0]['treinamento_apelido'], 'T2')
        self.assertEqual(rows[0]['treinamento_endereco'], 'Endereco2')
        self.assertEqual(rows[0]['turma_quantidade_colaborador'], 30)
        self.assertEqual(rows[0]['colaborador_data_aprovacao'], '2026-10-02 12:34:56')
        self.assertEqual(rows[0]['aprovacao_autor_identificador'], '50')
        self.assertEqual(rows[0]['treinamento_dia_semana'], '2')
        self.assertNotIn('_inscricao_ordem', rows[0])

    def test_null_creation_and_equal_creation_have_deterministic_tie_break(self):
        self.add(1, created=None)
        self.add(2, created='2026-10-01 08:00:00')
        self.add(3, created='2026-10-01 08:00:00')
        self.assertEqual([r['colaborador_nota'] for r in self.result()], [3])
        self.db.execute('update training_class_employee set created_at=null')
        self.assertEqual([r['colaborador_nota'] for r in self.result()], [3])

    def test_creation_not_update_or_id_decides_same_status(self):
        self.add(1, created='2026-10-03 08:00:00')
        self.add(2, created='2026-10-02 08:00:00')
        self.assertEqual([r['colaborador_nota'] for r in self.result()], [1])

    def test_partition_keeps_other_contracts_providers_names_dates_and_employees(self):
        self.add(1)
        self.add(2, created='2026-10-02 08:00:00')
        self.add(3, contract=101)
        self.add(4, contract=102)
        self.add(5, provider=2)
        self.add(6, training_class=3)
        self.add(7, training_class=4)
        self.assertEqual(Counter(r['colaborador_nota'] for r in self.result()), Counter([2, 3, 4, 5, 6, 7]))

    def test_deleted_or_null_active_flags_are_excluded_before_ranking(self):
        for table, key in (('training_class_employee', 2), ('training_class', 2), ('training_class_config', 2)):
            for flag in (1, None):
                with self.subTest(table=table, deleted=flag):
                    self.db.execute('delete from training_class_employee')
                    self.add(1, status='DISAPPROVED')
                    self.add(2, training_class=2)
                    self.db.execute(f'update {table} set deleted=? where id=?', (flag, key))
                    self.assertEqual([r['colaborador_nota'] for r in self.result()], [1])
                    self.db.execute(f'update {table} set deleted=0 where id=?', (key,))
        for flag in (1, None):
            self.db.execute('update contract set deleted=? where id=100', (flag,))
            self.assertEqual(self.result(), [])

    def test_project_and_contractor_filters_remain_effective(self):
        self.add(1)
        self.add(2, contract=103)
        self.assertEqual(len(self.result()), 2)
        self.assertEqual([r['colaborador_nota'] for r in self.result(project_names=json.dumps(['P8']))], [2])
        pairs = dict(contratada_cnpjs=json.dumps(['00000000000001', '00000000000001']),
                     contratada_project_ids='[7,8]')
        self.assertEqual(len(self.result(**pairs)), 2)
        self.assertEqual(self.result(contratada_cnpjs=json.dumps(['00000000000002']), contratada_project_ids='[7]'), [])
        self.assertEqual(self.result(project_names='[]'), [])
        self.assertEqual(self.result(company_id=1), [])
        self.db.execute('update project_company set deleted=1')
        self.assertEqual(self.result(**pairs), [])
        self.assertEqual(len(self.result()), 2)

    def test_contractor_pair_does_not_authorize_other_project(self):
        self.add(1)
        self.add(2, contract=103)
        pairs = dict(contratada_cnpjs=json.dumps(['00000000000001', '00000000000002']),
                     contratada_project_ids='[7,8]')
        self.assertEqual([r['colaborador_nota'] for r in self.result(**pairs)], [1])


if __name__ == '__main__':
    unittest.main()
