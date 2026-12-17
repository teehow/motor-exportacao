import importlib
import io
import sys
import unittest
from contextlib import contextmanager, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
from sqlalchemy.dialects.mssql import dialect

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'motor'), str(ROOT / 'painel_migracao')]
import consolidar_cnpj as consolidation
import core
import executar_migracao as executor
from migracao_cnpj import consolidated_export_query


class ConsolidarCnpjTests(unittest.TestCase):
    source_a = '00000002000100'
    source_b = '00000003000100'
    destination = '00000001000100'

    def config(self, folder):
        cfg = core.defaults()
        cfg.update(company_ids='2535,2538', cnpj=f'{self.source_a},{self.source_b}',
                   consolidar_cnpj='00.000.001/0001-00', criticas=True, simulate=True,
                   grupoareas_csv=str(ROOT / 'dados' / 'exemplos' / 'grupoAreas.csv'),
                   grupos_csv=str(ROOT / 'dados' / 'exemplos' / 'grupos.csv'), output_dir=str(folder))
        cfg['source'].update(database='origem', user='teste')
        cfg['target'].update(database='destino', user='teste')
        return cfg

    def test_all_exporters_bind_consolidation_and_panel_runs_it_after_all_imports(self):
        cfg = self.config(ROOT)
        core.validate(cfg)
        steps = core.build_steps(cfg, ROOT)
        self.assertEqual([step['phase'] for step in steps[-3:]], ['Importacao', 'Consolidacao', 'Criticas'])
        self.assertEqual([step['cnpj'] for step in steps[-2:]], [self.destination, self.destination])
        self.assertEqual(steps[-1]['criticas_file'], 'criticas.html')
        for step in steps:
            with self.subTest(group=step['group'], phase=step['phase']):
                command = step['command']
                if step['phase'] == 'Importacao':
                    self.assertIn('--adiar-deduplicacao', command)
                    self.assertNotIn('--contratante-cnpj', command)
                if step['phase'] != 'Exportacao':
                    continue
                module = importlib.import_module(Path(command[1]).stem)
                with patch.object(sys, 'argv', command[1:]):
                    args = module.parse_args()
                self.assertEqual(args.consolidar_cnpj, self.destination)
                sql = module.SQL_SELECT
                original_params = {'company_id': int(step['company'])}
                self.assertEqual(consolidated_export_query(sql, SimpleNamespace(), original_params),
                                 (sql, original_params))
                new_sql, bound = consolidated_export_query(sql, args, original_params)
                self.assertEqual(new_sql.count(' THEN %(cnpj_consolidado)s::text ELSE '),
                                 sql.count('/* cnpj_consolidavel */'))
                self.assertGreater(new_sql.count('%(cnpj_consolidado)s'), 0)
                self.assertNotIn(self.destination, new_sql)
                self.assertEqual(bound['company_id'], int(step['company']))
                self.assertEqual(bound['cnpj_consolidado'], self.destination)
                self.assertEqual(bound['cnpjs_consolidacao'][::2], [self.source_a, self.source_b])
        cfg.update(mode='Somente exportacao', criticas=False)
        core.validate(cfg)
        self.assertTrue(all(step['phase'] == 'Exportacao' for step in core.build_steps(cfg, ROOT)))
        with self.assertRaisesRegex(ValueError, 'CNPJs de origem'):
            core.validate(dict(cfg, cnpj=''))

    def test_terminal_schedules_one_final_step_before_criticas(self):
        argv = ['executar_migracao.py', '--company-id', '2535', '2538',
                '--source-db', 'origem', '--source-user', 'teste', '--sqlserver-db', 'destino',
                '--sqlserver-user', 'teste', '--dry-run', '--processar-criticas',
                '--contratante-cnpj', self.source_a, self.source_b, '--consolidar-cnpj', self.destination]
        output = io.StringIO()
        with patch.object(sys, 'argv', argv), patch.object(executor, 'validate_inputs'), redirect_stdout(output):
            self.assertEqual(executor.main(), 0)
        lines = output.getvalue().splitlines()
        self.assertEqual(sum('consolidar_cnpj.py' in line for line in lines), 1)
        self.assertTrue(any('[21/22] Consolidar CNPJ' in line for line in lines))
        self.assertTrue(any(f'[22/22] Processar criticas | CNPJ={self.destination}' in line for line in lines))

    def test_panel_does_not_consolidate_after_partial_import(self):
        with TemporaryDirectory(dir=ROOT) as folder:
            cfg = self.config(Path(folder))
            cfg.update(simulate=False, groups=['operadores'])
            run = core.MigrationRun(cfg, lambda *_: None)

            def script(step, _):
                if step['phase'] == 'Importacao':
                    step['failed_records'] = 1

            with patch.object(run, 'script', side_effect=script) as runner, patch.object(run, 'criticas') as critical:
                run.execute()
            self.assertEqual(run.steps[-2]['status'], 'Erro')
            self.assertEqual(run.steps[-1]['status'], 'Nao executado')
            self.assertNotIn('Consolidacao', [call.args[0]['phase'] for call in runner.call_args_list])
            critical.assert_not_called()

    def meta(self):
        return pd.DataFrame([dict(COLUMN_NAME=name, DATA_TYPE=kind, IS_COMPUTED=0, IS_IDENTITY=0)
                             for name, kind in [('contratante_cnpj', 'varchar'), ('migracao_status', 'int'),
                                                ('migracao_guid', 'uniqueidentifier'), ('migracao_data_status', 'datetime'),
                                                ('migracao_contratante_id', 'int'), ('arquivo', 'varchar'),
                                                ('comentario', 'ntext')]])

    def test_scoped_sql_compares_contents_and_preserves_processed_rows(self):
        engine = MagicMock()
        engine.dialect = dialect()
        update, delete = consolidation.build_statements(engine, 'dbo.migracao_analise', self.meta())
        self.assertIn('WHERE contratante_cnpj IN', str(update))
        self.assertIn('AND contratante_cnpj <> :destination', str(update))
        self.assertIn('WHERE t.contratante_cnpj IN', str(delete))
        self.assertIn('SELECT t.[arquivo] AS [c0], CONVERT(nvarchar(max), t.[comentario])', str(delete))
        self.assertNotIn('migracao_contratante_id', str(delete))
        self.assertIn('CASE WHEN t.migracao_status = 3 THEN 0 ELSE 1 END', str(delete))
        self.assertIn('WHERE rn > 1 AND ISNULL(migracao_status, 0) <> 3', str(delete))

    def test_final_step_builds_all_statements_before_updates_and_rolls_back_on_error(self):
        engine = MagicMock()
        engine.dialect = dialect()
        conn = MagicMock()
        trace = []

        @contextmanager
        def transaction():
            trace.append('begin')
            try:
                yield conn
            except RuntimeError:
                trace.append('rollback')
                raise
            else:
                trace.append('commit')

        def execute(stmt, params):
            if 'sources' in params:
                self.assertEqual(params['sources'][::2], [self.source_a, self.source_b])
                self.assertEqual(params['destination'], self.destination)
                trace.append('update')
                return SimpleNamespace(rowcount=2)
            self.assertEqual(params['destination_values'][0], self.destination)
            trace.append('delete')
            raise RuntimeError('constraint')

        engine.begin.side_effect = transaction
        conn.execute.side_effect = execute
        with patch.object(consolidation, 'get_table_columns', return_value=self.meta()) as get_meta, \
                redirect_stdout(io.StringIO()), self.assertRaisesRegex(RuntimeError, 'constraint'):
            consolidation.consolidate(engine, [self.source_a, self.source_b], self.destination)
        self.assertEqual(get_meta.call_count, 9)
        self.assertEqual(trace, ['begin', *(['update'] * 9), 'delete', 'rollback'])
