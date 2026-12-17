import ast
import json
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
sys.path.insert(0, str(ROOT / 'painel_migracao'))
import core
from migracao_project_filter import CONTRATADAS_CTE, load_contratada_data
from test_export_riscos import sqlite_sql


class ContractorCsvTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=ROOT)
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'contratadas.csv'

    def test_pairs_preserve_row_alignment_and_only_deduplicate_whole_rows(self):
        for separator in (';', ',', '\t'):
            for header in ('cnpj;project-id\n', 'company.cnpj;project_id\n', ''):
                with self.subTest(separator=separator, header=header):
                    text = header + '\n00.000.000/0000-01;7\n00000000000001;8\n00000000000002;7\n00000000000001;7\n'
                    self.path.write_text(text.replace(';', separator), encoding='utf-8-sig')
                    self.assertEqual(load_contratada_data(self.path), [
                        ('00000000000001', 7), ('00000000000001', 8), ('00000000000002', 7),
                    ])

    def test_invalid_or_old_single_column_files_fail_closed(self):
        cases = (
            'cnpj\n00000000000001\n',
            'cnpj;project-id\n',
            'cnpj;project-id\n00000000000001;\n',
            'cnpj;project-id\n;7\n',
            'cnpj;project-id\n123;7\n',
            'cnpj;project-id\n00000000000001;0\n',
            'cnpj;project-id\n00000000000001;-1\n',
            'cnpj;project-id\n00000000000001;7.0\n',
            'cnpj;project-id\n00000000000001;2147483648\n',
            'cnpj;projeto_errado\n00000000000001;7\n',
            'cnpj;project-id\n00000000000001;7;extra\n',
        )
        for text in cases:
            with self.subTest(text=text):
                self.path.write_text(text, encoding='utf-8')
                with self.assertRaises(ValueError):
                    load_contratada_data(self.path)

    def test_large_csv_does_not_sniff_a_truncated_last_row(self):
        self.path.write_text('cnpj;project-id\n' + ''.join(f'{i:014d};{i}\n' for i in range(1, 1001)), encoding='utf-8')
        self.assertEqual(load_contratada_data(self.path), [(f'{i:014d}', i) for i in range(1, 1001)])

    def test_all_exporters_parse_same_pairs_and_forward_both_parameters(self):
        self.path.write_text('cnpj;project-id\n00000000000001;7\n00000000000002;8\n00000000000001;9\n', encoding='utf-8')
        config = core.defaults()
        config.update(company_ids='7455', mode='Somente exportacao')
        config['source'].update(database='teste', user='leitura')
        config['filters']['contratada_data'] = str(self.path)
        config['grupos_csv'] = str(ROOT / 'dados/exemplos/grupos.csv')
        config['grupoareas_csv'] = str(ROOT / 'dados/exemplos/grupoAreas.csv')
        core.validate(config)
        steps = core.build_steps(config, Path(self.temp.name) / 'saida')
        self.assertEqual(len(steps), 9)
        for step in steps:
            with self.subTest(group=step['group']):
                command = step['command']
                module = core.module_from(config['script_dir'], Path(command[1]).name)
                with patch.object(sys, 'argv', command[1:]):
                    args = module.parse_args()
                self.assertEqual(args.contratada_cnpjs, ['00000000000001', '00000000000002', '00000000000001'])
                self.assertEqual(args.contratada_project_ids, [7, 8, 9])
                self.assertEqual(module.SQL_SELECT.count('contratadas_entrada as ('), 1)
                self.assertNotRegex(module.SQL_SELECT, r'= any\(%\(contratada_cnpjs\)')
                tree = ast.parse(Path(command[1]).read_text(encoding='utf-8-sig'))
                bindings = [node for node in ast.walk(tree) if isinstance(node, ast.Dict)
                            and any(isinstance(key, ast.Constant) and key.value == 'contratada_cnpjs' for key in node.keys)]
                self.assertTrue(bindings)
                for binding in bindings:
                    self.assertIn('contratada_project_ids', [key.value for key in binding.keys if isinstance(key, ast.Constant)])

    def test_omitted_csv_disables_both_halves_of_filter(self):
        module = core.module_from(ROOT / 'motor', 'exportar_integracoes.py')
        command = ['exportar_integracoes.py', '--company-id', '1', '--out', 'teste.parquet',
                   '--host', 'teste', '--db', 'teste', '--user', 'teste']
        with patch.object(sys, 'argv', command):
            args = module.parse_args()
        self.assertIsNone(args.contratada_cnpjs)
        self.assertIsNone(args.contratada_project_ids)


class ContractorSqlTests(unittest.TestCase):
    def test_shared_and_all_custom_ctes_enforce_pairs_not_cartesian_product(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.create_function('regexp_replace', 4, lambda s, p, r, flags: re.sub(p, r, s))
        db.executescript('''
            create table company(id integer primary key, cnpj text, deleted boolean);
            create table project(id integer primary key, company_id integer, name text,
                start_date text, end_date text, deleted boolean);
            create table project_company(id integer primary key, project_id integer, company_id integer, deleted boolean);
            insert into company values (7455,'00000000007455',0),(1,'00.000.000/0000-01',0),
                (2,'00000000000002',0),(3,'00000000000003',0),(4,'00000000000004',1);
            insert into project values (7,7455,'P7',null,null,0),(8,7455,'P8',null,null,0);
            insert into project_company values (1,7,1,0),(2,7,2,0),(3,8,1,0),(4,8,2,0),(5,7,3,1),(6,7,4,0);
        ''')
        colaboradores = core.module_from(ROOT / 'motor', 'exportar_colaboradores.py')
        analises = core.module_from(ROOT / 'motor', 'exportar_analises.py')
        riscos = core.module_from(ROOT / 'motor', 'exportar_riscos.py')
        prefixes = {
            'compartilhado': 'with ' + CONTRATADAS_CTE,
            'colaboradores': 'with ' + colaboradores.PROJECT_FILTER_CTES,
            'analises': analises.SQL_SELECT.split(',\n\ntipos_atividade_sistema as (')[0],
            'riscos': riscos.SQL_SELECT.split(',\ncolaboradores_alvo as materialized (')[0],
        }
        params = dict(company_id=7455, project_ids=None, project_names=None,
                      contratada_cnpjs=json.dumps(['00000000000001', '00000000000002',
                                                  '00000000000001', '00000000000003', '00000000000004']),
                      contratada_project_ids='[7,8,7,7,7]')
        for name, prefix in prefixes.items():
            with self.subTest(cte=name):
                self.assertTrue(prefix.rstrip().endswith(')'))
                sql = sqlite_sql(prefix + '\nselect project_id, company_id from contratadas_filtradas order by project_id, company_id')
                sql = re.sub(r"\bdate ('[^']*')", r'\1', sql)
                self.assertEqual(db.execute(sql, params).fetchall(), [(7, 1), (8, 2)])
                empty = dict(params, contratada_cnpjs=None, contratada_project_ids=None)
                self.assertEqual(db.execute(sql, empty).fetchall(), [])
                selected = dict(params, project_ids='[8]')
                expected = [(7, 1), (8, 2)] if name == 'compartilhado' else [(8, 2)]
                self.assertEqual(db.execute(sql, selected).fetchall(), expected)


if __name__ == '__main__':
    unittest.main()
