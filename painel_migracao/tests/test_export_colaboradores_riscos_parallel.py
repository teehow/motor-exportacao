import sys
import tempfile
import unittest
from contextlib import nullcontext
from datetime import datetime
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg2 import OperationalError

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
import exportar_colaboradores as colaboradores
import exportar_riscos as riscos
import executar_migracao as executor


class ParallelExportsTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=ROOT)
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.args = SimpleNamespace(
            host='teste', port=5432, dbname='teste', user='teste', password='', sslmode='disable',
            company_id=7455, project_names=['P11', 'P22', 'P33'], pendency_ids=[21],
            contratada_cnpjs=['00000000000001'], contratada_project_ids=[11], considerar_inactive=True,
            contrato_numero_mapping={11: ('NOVO11', 'OS11')}, project_block_size=1, workers=1, chunksize=2,
            compression='none', grupos_csv='grupos.csv', grupos_sep=';', grupos_encoding='utf-8', grupos_log_limit=0,
            risco_padrao_descricao='Sem risco', risco_padrao_analise_id=99,
        )
        self.groups = pd.DataFrame({'contrato_numero_csv': ['P11', 'P22'],
                                    'novo_risco_atividade_grupo_descricao': ['Grupo11', 'Grupo22']})

    def connection(self, exporter, barrier=None, fail=False):
        conn = MagicMock()
        conn.__exit__.side_effect = OperationalError('conexao caiu no encerramento (10053)')
        control = MagicMock()
        control.__enter__.return_value = control
        control.fetchall.return_value = [(11,), (22,), (33,)]
        control.fetchone.return_value = ('snapshot-teste',)
        cursors = []

        def cursor(name=None):
            if name is None:
                return control
            cur = MagicMock()
            cur.__enter__.return_value = cur

            def execute(sql, params):
                project, = params['project_ids']
                if barrier is not None and project in (11, 22):
                    barrier.wait(timeout=5)
                if exporter is riscos:
                    self.assertEqual(sql, riscos.SQL_SELECT_COM_PADRAO.strip())
                    self.assertEqual(params['risco_padrao_analise_ids'], [99])
                    row = ('00000001000100', f'P{project}', 1, project, 0, 'Sem risco', 'MF - MOM', 99)
                    cols = riscos.PARQUET_COLUMN_ORDER
                else:
                    self.assertEqual(sql, colaboradores.SQL_SELECT)
                    schema = colaboradores.PARQUET_SCHEMA
                    row = tuple(
                        datetime(2026, 12, 1, 13, 30) if pa.types.is_timestamp(field.type)
                        else 100.0 if pa.types.is_floating(field.type)
                        else project if pa.types.is_integer(field.type) else f'P{project}'
                        for field in schema
                    )
                    cols = schema.names
                self.assertEqual(params['project_names'], self.args.project_names)
                self.assertEqual(params['pendency_ids'], [21])
                self.assertEqual(params['contratada_cnpjs'], ['00000000000001'])
                self.assertEqual(params['contratada_project_ids'], [11])
                self.assertTrue(params['considerar_inactive'])
                cur.description = [(col,) for col in [*cols, '_contrato_project_id']]
                if fail and project == 11:
                    cur.fetchmany.side_effect = [[(*row, project)], OperationalError('falha no fetch')]
                else:
                    cur.fetchmany.side_effect = [[(*row, project)], []] if project != 33 else [[]]
                cursors.append(project)

            cur.execute.side_effect = execute
            return cur

        conn.cursor.side_effect = cursor
        return conn, control, cursors

    def export(self, exporter, output, connections):
        groups = patch.object(exporter, 'load_grupos_csv', return_value=self.groups) if exporter is riscos else nullcontext()
        with groups, patch.object(exporter.psycopg2, 'connect', side_effect=connections), self.assertLogs(exporter.logger):
            exporter.export_to_parquet(self.args, output)

    def test_parallel_uses_shared_snapshot_and_preserves_serial_rows(self):
        for exporter in (colaboradores, riscos):
            with self.subTest(exporter=exporter.__name__):
                serial = self.folder / f'{exporter.__name__}-serial.parquet'
                parallel = self.folder / f'{exporter.__name__}-parallel.parquet'
                self.args.workers = 1
                single, _, _ = self.connection(exporter)
                self.export(exporter, serial, [single])

                self.args.workers = 2
                parent, control, parent_projects = self.connection(exporter)
                barrier = Barrier(2)
                readers = [self.connection(exporter, barrier) for _ in range(2)]
                self.export(exporter, parallel, [parent, *(conn for conn, _, _ in readers)])
                self.assertEqual(parent_projects, [])
                control.execute.assert_called_with('SELECT pg_export_snapshot()')
                parent.set_session.assert_called_once_with(readonly=True, isolation_level='REPEATABLE READ')
                for conn, cur, _ in readers:
                    cur.execute.assert_called_once_with('SET TRANSACTION SNAPSHOT %s', ('snapshot-teste',))
                    conn.set_session.assert_called_once_with(readonly=True, isolation_level='REPEATABLE READ')
                for conn in (parent, *(conn for conn, _, _ in readers)):
                    conn.close.assert_called_once()
                    conn.__exit__.assert_not_called()
                    conn.commit.assert_not_called()
                self.assertCountEqual([project for _, _, projects in readers for project in projects], [11, 22, 33])
                table = pq.read_table(parallel)
                self.assertCountEqual(table.to_pylist(), pq.read_table(serial).to_pylist())
                self.assertCountEqual(table['contrato_numero'].to_pylist(), ['NOVO11', 'P22'])

    def test_read_failure_keeps_previous_parquet(self):
        self.args.workers = 2
        for exporter in (colaboradores, riscos):
            with self.subTest(exporter=exporter.__name__):
                output = self.folder / f'{exporter.__name__}.parquet'
                output.write_bytes(b'anterior')
                readers = [self.connection(exporter, fail=True)[0] for _ in range(2)]
                with self.assertRaisesRegex(OperationalError, 'falha no fetch'):
                    self.export(exporter, output, [self.connection(exporter)[0], *readers])
                self.assertEqual(output.read_bytes(), b'anterior')
                self.assertFalse(output.with_name(output.name + '.tmp').exists())

    def test_cli_accepts_workers_only_with_project_blocks(self):
        for group in ('colaboradores', 'riscos'):
            with self.subTest(group=group):
                base = ['executar_migracao.py', '--company-id', '7455', f'--{group}-workers', '2']
                with patch.object(sys, 'argv', base + [f'--{group}-project-block-size', '1']):
                    self.assertEqual(getattr(executor.parse_args(), f'{group}_workers'), 2)
                with patch.object(sys, 'argv', base + [f'--{group}-project-block-size', '0']), patch('sys.stderr'):
                    with self.assertRaises(SystemExit):
                        executor.parse_args()
