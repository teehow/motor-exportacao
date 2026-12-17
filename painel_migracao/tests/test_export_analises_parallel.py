import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

import pyarrow as pa
import pyarrow.parquet as pq
from psycopg2 import OperationalError

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
import exportar_analises as exporter
import exportar_procedimentos as procedures


class ParallelAnalisesTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=ROOT)
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.args = SimpleNamespace(company_id=7455, project_names=['P1', 'P2', 'P3'], pendency_ids=[21],
                                    contratada_cnpjs=None, contratada_project_ids=None, considerar_inactive=True,
                                    contrato_numero_mapping={10: ('final-10', 'OS10')}, batch_size=3, fetch_size=2,
                                    project_block_size=1, parquet_compression='none', workers=1)
        self.schema = exporter.build_parquet_schema(pa)
        self.stamp = datetime(2026, 12, 1, 13, 30)

    def mock_connection(self, barrier=None, failed_fetch_project=None):
        conn = MagicMock()
        conn.__enter__.return_value = conn
        conn.__exit__.side_effect = OperationalError('conexao coordenadora caiu no encerramento (10053)')
        conn.commit.side_effect = OperationalError('conexao coordenadora caiu no encerramento (10053)')
        control = MagicMock()
        control.__enter__.return_value = control
        control.fetchall.return_value = [(10,), (20,), (30,)]
        control.fetchone.return_value = ('00000003-0000001B-1',)

        def cursor(name=None):
            if name is None:
                return control
            result = MagicMock()
            result.__enter__.return_value = result
            result.description = [(field.name,) for field in self.schema] + [('_contrato_project_id',)]

            def execute(_sql, params):
                project_id, = params['project_ids']
                if barrier is not None and project_id in (10, 20):
                    barrier.wait(timeout=5)
                row = tuple(
                    self.stamp if pa.types.is_timestamp(field.type) else self.stamp.date() if pa.types.is_date(field.type)
                    else project_id if pa.types.is_integer(field.type) else f'P{project_id}' for field in self.schema
                ) + (project_id,)
                if project_id == failed_fetch_project:
                    result.fetchmany.side_effect = [[row, row], OperationalError('conexao caiu durante o fetch (10053)')]
                else:
                    result.fetchmany.side_effect = [[row, row], []] if project_id != 30 else [[]]

            result.execute.side_effect = execute
            return result

        conn.cursor.side_effect = cursor
        return conn, control

    def run_export(self, filename, connections):
        pg = Mock()
        pg.connect.side_effect = connections
        with patch.object(exporter, 'load_psycopg2_module', return_value=pg), \
                patch.object(exporter, 'build_connect_kwargs', return_value={}), self.assertLogs(exporter.logger) as logs:
            exporter.export_to_parquet(self.args, filename)
        return logs.output

    def test_parallel_exports_same_rows_and_imports_snapshot_before_each_reader(self):
        serial = self.root / 'serial.parquet'
        single, single_control = self.mock_connection()
        self.run_export(serial, [single])
        single.set_session.assert_called_once_with(readonly=True)
        self.assertEqual(single_control.execute.call_count, 1)
        parallel = self.root / 'parallel.parquet'
        main, main_control = self.mock_connection()
        barrier = Barrier(2)
        first, first_control = self.mock_connection(barrier)
        second, second_control = self.mock_connection(barrier)
        self.args.workers = 2
        logs = self.run_export(parallel, [main, first, second])

        expected = pq.read_table(serial).to_pylist()
        actual = pq.read_table(parallel).to_pylist()
        self.assertCountEqual(actual, expected)
        self.assertEqual(len(actual), 4)
        self.assertEqual(sorted(row['contrato_numero'] for row in actual), ['P20', 'P20', 'final-10', 'final-10'])
        self.assertEqual([row['analise_data_analise'].hour for row in actual], [10] * 4)
        main_control.execute.assert_called_with('SELECT pg_export_snapshot()')
        main.close.assert_called_once()
        main.__exit__.assert_not_called()
        main.commit.assert_not_called()
        for connection, control in [(first, first_control), (second, second_control)]:
            connection.set_session.assert_called_once_with(readonly=True, isolation_level='REPEATABLE READ')
            control.execute.assert_called_once_with('SET TRANSACTION SNAPSHOT %s', ('00000003-0000001B-1',))
            connection.close.assert_called_once()
            connection.__exit__.assert_not_called()
        self.assertTrue(any('Vazao media da exportacao' in line for line in logs))

    def test_failed_worker_does_not_publish_partial_parquet(self):
        self.args.workers = 2
        self.args.batch_size = 2
        output = self.root / 'analises.parquet'
        output.write_bytes(b'original')
        main = self.mock_connection()[0]
        workers = [self.mock_connection(failed_fetch_project=10)[0] for _ in range(2)]
        with self.assertRaisesRegex(OperationalError, 'durante o fetch'):
            self.run_export(output, [main, *workers])
        self.assertEqual(output.read_bytes(), b'original')
        self.assertFalse(output.with_name('analises.parquet.tmp').exists())

    def test_procedures_parallel_preserves_serial_rows_and_uses_one_snapshot(self):
        self.schema = procedures.build_parquet_schema(pa)
        single, parent = self.mock_connection()
        serial = self.root / 'procedimentos-serial.parquet'
        parallel = self.root / 'procedimentos-paralelo.parquet'
        with patch.object(procedures, 'build_connect_kwargs', return_value={}), \
                patch.object(procedures.psycopg2, 'connect', return_value=single):
            procedures.export_to_parquet(self.args, serial)
        self.assertEqual(parent.execute.call_count, 1)

        main, main_control = self.mock_connection()
        barrier = Barrier(2)
        first, first_control = self.mock_connection(barrier)
        second, second_control = self.mock_connection(barrier)
        self.args.workers = 2
        with patch.object(procedures, 'build_connect_kwargs', return_value={}), \
                patch.object(procedures.psycopg2, 'connect', side_effect=[main, first, second]), \
                self.assertLogs(procedures.logger) as logs:
            procedures.export_to_parquet(self.args, parallel)

        self.assertCountEqual(pq.read_table(parallel).to_pylist(), pq.read_table(serial).to_pylist())
        self.assertEqual(pq.ParquetFile(parallel).metadata.num_rows, 4)
        self.assertTrue(any('Vazao media da exportacao' in line for line in logs.output))
        main_control.execute.assert_called_with('SELECT pg_export_snapshot()')
        main.close.assert_called_once()
        main.__exit__.assert_not_called()
        main.commit.assert_not_called()
        for conn, control in [(first, first_control), (second, second_control)]:
            conn.set_session.assert_called_once_with(readonly=True, isolation_level='REPEATABLE READ')
            control.execute.assert_called_once_with('SET TRANSACTION SNAPSHOT %s', ('00000003-0000001B-1',))
            conn.close.assert_called_once()
            conn.__exit__.assert_not_called()
