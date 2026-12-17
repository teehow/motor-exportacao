import io
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
from sqlalchemy import create_engine, text

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
import executar_migracao as executor
import importar_validar as importer
from migracao_cnpj import parse_cnpjs


class CnpjListTests(unittest.TestCase):
    def test_parser_preserves_zero_and_deduplicates_after_normalization(self):
        self.assertEqual(parse_cnpjs('00.000.001/0001-00, 12345678000100;\n00000001000100'),
                         ['00000001000100', '12345678000100'])
        self.assertEqual(parse_cnpjs(''), [])
        for malformed in ('00.000.001/0001-00, 123', ',;', '0000000100010a',
                          '00000001000100/12345678000100'):
            with self.subTest(malformed=malformed), self.assertRaises(ValueError):
                parse_cnpjs(malformed)

    def test_terminal_passes_list_to_cleanup_once_and_criticas_per_cnpj(self):
        argv = ['executar_migracao.py', '--company-id', '7455', '8440',
                '--source-db', 'origem', '--source-user', 'teste', '--sqlserver-db', 'destino',
                '--sqlserver-user', 'teste', '--dry-run', '--processar-criticas',
                '--contratante-cnpj', '00.000.001/0001-00', '--contratante-cnpj', '12345678000100']
        output = io.StringIO()
        with patch.object(sys, 'argv', argv), patch.object(executor, 'validate_inputs'), redirect_stdout(output):
            self.assertEqual(executor.main(), 0)
        lines = output.getvalue().splitlines()
        load_commands = [line for line in lines if 'importar_validar.py' in line and '--sqlserver-db' in line]
        self.assertEqual(len(load_commands), 2)
        self.assertIn('--contratante-cnpj 00000001000100,12345678000100', load_commands[0])
        self.assertNotIn('--contratante-cnpj', load_commands[1])
        self.assertTrue(any('[21/22] Processar criticas | CNPJ=00000001000100' in line for line in lines))
        self.assertTrue(any('[22/22] Processar criticas | CNPJ=12345678000100' in line for line in lines))

    def test_invalid_cli_scope_fails_even_with_truncate(self):
        argv = ['importar_validar.py', '--company-id', '7455', '--contratos', 'a', '--colaboradores', 'b',
                '--analises', 'c', '--procedimentos', 'd', '--sqlserver-host', 'localhost',
                '--sqlserver-db', 'destino', '--sqlserver-user', 'teste', '--sqlserver-password', '',
                '--truncate', '--contratante-cnpj', ',']
        with patch.object(sys, 'argv', argv), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            importer.parse_args()

    def test_terminal_processes_later_cnpjs_after_critical_failure(self):
        argv = ['executar_migracao.py', '--company-id', '7455', '--source-db', 'origem',
                '--source-user', 'teste', '--sqlserver-db', 'destino', '--sqlserver-user', 'teste',
                '--sqlserver-password', 'teste', '--processar-criticas', '--contratante-cnpj',
                '00000002000100,00000003000100']
        with tempfile.TemporaryDirectory(dir=ROOT) as folder, \
                patch.object(sys, 'argv', [*argv, '--out-dir', folder]), \
                patch.object(executor, 'validate_inputs'), patch.object(executor, 'build_commands', return_value=[]), \
                patch.object(executor, 'processar_migracao_critica',
                             side_effect=[RuntimeError('CNPJ nao configurado'), None]) as criticas, \
                redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            self.assertEqual(executor.main(), 1)
        self.assertEqual([call.args[1] for call in criticas.call_args_list], ['00000002000100', '00000003000100'])

    def test_delete_matches_only_the_list_with_or_without_mask(self):
        engine = create_engine('sqlite://')
        self.addCleanup(engine.dispose)
        with engine.begin() as conn:
            conn.execute(text('create table migracao(contratante_cnpj text)'))
            conn.execute(text('insert into migracao values (:cnpj)'), [
                {'cnpj': cnpj} for cnpj in ('00000001000100', '12.345.678/0001-00', '00000004000100')
            ])
        with patch.object(importer, 'get_table_columns',
                          return_value=pd.DataFrame({'COLUMN_NAME': ['contratante_cnpj']})), redirect_stdout(io.StringIO()):
            importer.delete_by_contratante_cnpj(engine, 'migracao', ['00000001000100', '12345678000100'], False)
        with engine.connect() as conn:
            self.assertEqual(conn.execute(text('select contratante_cnpj from migracao')).scalars().all(), ['00000004000100'])

    def test_scoped_delete_retains_protection_for_migrated_rows(self):
        engine = MagicMock()
        conn = engine.begin.return_value.__enter__.return_value
        conn.execute.return_value.rowcount = 1
        with patch.object(importer, 'get_table_columns',
                          return_value=pd.DataFrame({'COLUMN_NAME': ['contratante_cnpj', 'migracao_status']})), redirect_stdout(io.StringIO()):
            importer.delete_by_contratante_cnpj(engine, 'dbo.migracao_contrato', ['00000001000100'], True)
        stmt, params = conn.execute.call_args.args
        self.assertIn('ISNULL(migracao_status, 0) <> 3', str(stmt))
        self.assertEqual(params, {'cnpjs': ['00000001000100', '00.000.001/0001-00']})
