import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
from sqlalchemy.dialects.mssql import dialect
from sqlalchemy.exc import DataError

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
sys.path.insert(0, str(ROOT / 'painel_migracao'))
import core
import importar_validar as importer


class ColaboradorReferenceTests(unittest.TestCase):
    CNPJ = '00000001000100'
    CNPJ_OTHER = '11111111000111'

    def setUp(self):
        self.out = io.StringIO()
        folder = tempfile.TemporaryDirectory(dir=ROOT)
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.engine = MagicMock()
        self.engine.dialect = dialect()
        self.conn = self.engine.connect.return_value.__enter__.return_value
        self.conn.exec_driver_sql.return_value.__enter__.return_value.rowcount = -1

        def execute(_sql, params):
            result = MagicMock()
            result.__enter__.return_value = iter({
                self.CNPJ: [('IDCT14318', '24198', '323326'), ('B', '44', '5'), ('B', '44', '5')],
                self.CNPJ_OTHER: [('IDCT 14318', '24198', '323326')],
            }.get(params['cnpj'], []))
            return result

        self.conn.execute.side_effect = execute
        self.columns = [*importer.COLABORADOR_REFERENCE_COLUMNS, 'analise_objeto_tipo']
        self.table_meta = pd.DataFrame([
            dict(COLUMN_NAME=column, DATA_TYPE='varchar', CHARACTER_MAXIMUM_LENGTH=250,
                 IS_IDENTITY=0, IS_COMPUTED=0)
            for column in self.columns
        ])
        self.source = pd.DataFrame([
            (self.CNPJ, 'IDCT14318', 24198, 323326, 'Colaborador'),
            (self.CNPJ, 'IDCT 14318', 24198, 323326, 'Colaborador'),
            (self.CNPJ_OTHER, 'IDCT14318', 24198, 323326, 'Colaborador'),
            (self.CNPJ_OTHER, 'IDCT 14318', 24198, 323326, 'Colaborador'),
            (self.CNPJ, 'B', 11, 5, 'Colaborador'),
            (self.CNPJ, 'B', 44, 5, 'Colaborador'),
            (self.CNPJ, 'B', 44, None, 'Empresa'),
            (self.CNPJ, 'B', 44, None, 'Colaborador'),
        ], columns=self.columns)

    def test_groups_skip_outright_without_ref_and_query_once_per_cnpj(self):
        for group in ('analises', 'procedimentos', 'riscos'):
            with self.subTest(group=group), redirect_stdout(self.out):
                self.conn.execute.reset_mock()
                self.conn.exec_driver_sql.reset_mock()
                path = self.root / f'{group}.parquet'
                self.source.to_parquet(path)
                with patch.object(importer, 'get_table_columns', return_value=self.table_meta), \
                        patch.object(importer, 'get_json_batch_types',
                                     return_value={column: 'nvarchar(max)' for column in self.columns}), \
                        patch.object(importer, 'print_diagnostics'), \
                        patch.object(pd.DataFrame, 'to_sql', autospec=True) as to_sql:
                    stats = importer.process_one(self.engine, group, path, 7455, 2, False, self.root)
                expected = [0, 3, 5] + ([] if group == 'riscos' else [6])
                self.assertEqual((stats.read_rows, stats.prepared_rows, stats.inserted_rows, stats.missing_colaborador_rows),
                                 (8, len(expected), len(expected), 8 - len(expected)))
                self.assertEqual(stats.failed_rows, 0)
                self.assertEqual(self.conn.execute.call_count, 2)
                for query in self.conn.execute.call_args_list:
                    self.assertIn('FROM dbo.migracao_colaborador', str(query.args[0]))
                    self.assertEqual(set(query.args[1]), {'cnpj'})
                if group == 'riscos':
                    inserted = [r for call in to_sql.call_args_list for r in call.args[0]['contrato_numero']]
                else:
                    to_sql.assert_not_called()
                    inserted = [r[1] for call in self.conn.exec_driver_sql.call_args_list
                                for r in json.loads(call.args[1][0])]
                self.assertEqual(inserted, self.source.iloc[expected]['contrato_numero'].tolist())
                importer.print_summary([stats])
                self.assertIn(f'sem_colaborador={8 - len(expected)}', self.out.getvalue())

    def test_filtered_rows_do_not_enter_fallback(self):
        self.conn.exec_driver_sql.side_effect = DataError('INSERT teste', None, ValueError('22007', 'data invalida'))
        with patch.object(pd.DataFrame, 'to_sql', autospec=True) as to_sql, redirect_stdout(self.out):
            stats = importer.insert_dataframe(
                self.engine, importer.TARGET_TABLES['analises'], 'analises.parquet',
                self.source.iloc[:2], 100, True, self.root, table_meta=self.table_meta, show_diagnostics=False,
                json_batch_types={column: 'nvarchar(max)' for column in self.columns},
            )
        self.assertTrue(stats.json_legacy_fallback)
        to_sql.assert_called_once()
        self.assertEqual(to_sql.call_args.args[0]['contrato_numero'].tolist(), ['IDCT14318'])
        self.assertEqual((stats.inserted_rows, stats.missing_colaborador_rows), (1, 1))

    def test_missing_reference_is_reported_without_counting_as_insert_failure(self):
        step = {'phase': 'Importacao', 'records': 0}
        core.update_counts(step, 'riscos.parquet -> dbo.migracao_risco | lidas=8 | preparadas=3 | inseridas=3 | falhas=0 | sem_colaborador=5')
        self.assertEqual((step['records'], step['failed_records'], step['missing_colaborador_records']), (3, 0, 5))
