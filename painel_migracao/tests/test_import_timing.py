import io
import json
import sys
import unittest
from contextlib import redirect_stdout
from datetime import date, datetime
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import pandas as pd
from sqlalchemy.dialects.mssql import dialect
from sqlalchemy.exc import DataError

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
import importar_validar as importer


class ImportTimingTests(unittest.TestCase):
    def test_delivery_review_fields_survive_analysis_mapping_and_schema_preparation(self):
        dates = pd.to_datetime(['2026-11-25 09:15:36.123', None])
        source = pd.DataFrame({'entrega_data_baixa': dates,
                               'entrega_autor_baixa_identificador': ['operador@example.com', None]})
        mapped = importer.map_analises(source, 7455)
        meta = pd.DataFrame([
            dict(COLUMN_NAME='entrega_data_baixa', DATA_TYPE='datetime', CHARACTER_MAXIMUM_LENGTH=None,
                 IS_IDENTITY=0, IS_COMPUTED=0),
            dict(COLUMN_NAME='entrega_autor_baixa_identificador', DATA_TYPE='varchar', CHARACTER_MAXIMUM_LENGTH=254,
                 IS_IDENTITY=0, IS_COMPUTED=0),
        ])
        prepared = importer.prepare_for_insert(mapped, meta)
        self.assertEqual(prepared['entrega_data_baixa'].iat[0], dates[0])
        self.assertEqual(prepared['entrega_autor_baixa_identificador'].iat[0], 'operador@example.com')
        self.assertTrue(pd.isna(prepared['entrega_data_baixa'].iat[1]))
        self.assertTrue(pd.isna(prepared['entrega_autor_baixa_identificador'].iat[1]))
        legacy = importer.map_analises(pd.DataFrame({'contrato_numero': ['legado']}), 7455)
        self.assertTrue(legacy[['entrega_data_baixa', 'entrega_autor_baixa_identificador']].isna().all().all())

    def test_missing_destination_delivery_fields_fail_before_insert(self):
        source = pd.DataFrame({'entrega_data_baixa': [pd.Timestamp('2026-11-25 09:15')],
                               'entrega_autor_baixa_identificador': ['operador@example.com']})
        with redirect_stdout(io.StringIO()), patch.object(pd.DataFrame, 'to_sql') as save, \
                self.assertRaisesRegex(ValueError, 'coluna entrega_data_baixa ausente'):
            importer.insert_dataframe(Mock(), 'dbo.migracao_analise', 'analises.parquet', source,
                                      5000, False, ROOT, pd.DataFrame({'COLUMN_NAME': ['contrato_numero']}), False)
        save.assert_not_called()

    def mock_analysis_engine(self):
        engine = MagicMock()
        engine.dialect = dialect()
        conn = engine.connect.return_value.__enter__.return_value
        conn.exec_driver_sql.return_value.__enter__.return_value.rowcount = -1
        return engine, conn

    def test_timing_flushes_start_and_end_even_on_error(self):
        totals = {}
        with patch('builtins.print') as output, patch.object(importer, 'perf_counter', side_effect=[2, 5]):
            with self.assertRaisesRegex(RuntimeError, 'falha simulada'):
                with importer.import_timing('teste', totals, 'etapa'):
                    raise RuntimeError('falha simulada')
        self.assertEqual(totals, {'etapa': 3})
        self.assertIn('| INICIO | teste', output.call_args_list[0].args[0])
        self.assertIn('| FIM | teste | INTERROMPIDA | 3.000s', output.call_args_list[1].args[0])
        self.assertTrue(all(call.kwargs.get('flush') for call in output.call_args_list))

    def test_streaming_uses_configured_batch_size_and_summarizes_timings(self):
        for group in ('analises', 'procedimentos'):
            with self.subTest(group=group):
                batches = [pd.DataFrame({'id': range(size)}) for size in (5000, 2001)]
                output = io.StringIO()
                engine, conn = self.mock_analysis_engine()

                with redirect_stdout(output), \
                        patch.object(importer, 'iter_parquet_batches', return_value=iter(batches)), \
                        patch.object(importer, 'get_table_columns', return_value=Mock()), \
                        patch.object(importer, 'get_json_batch_types', return_value={'id': 'int'}), \
                        patch.object(importer, 'print_diagnostics'), \
                        patch.object(importer, 'map_analises', side_effect=lambda frame, _: frame), \
                        patch.object(importer, 'map_procedimentos', side_effect=lambda frame, _: frame), \
                        patch.object(importer, 'prepare_for_insert', side_effect=lambda frame, _: frame), \
                        patch.object(importer.ColaboradorImportFilter, 'apply', side_effect=lambda frame, _: frame), \
                        patch.object(importer, 'validate_temporal_columns_by_table'), \
                        patch.object(pd.DataFrame, 'to_sql') as to_sql:
                    stats = importer.process_parquet_streaming(
                        engine, group, Path(group + '.parquet'), 7455, 5000, False, ROOT,
                    )
                self.assertEqual((stats.read_rows, stats.prepared_rows, stats.inserted_rows, stats.failed_rows),
                                 (7001, 7001, 7001, 0))
                expected = {'metadados', 'leitura', 'mapeamento', 'preparacao', 'validacao', 'vinculo_colaborador'}
                to_sql.assert_not_called()
                self.assertEqual([len(json.loads(call.args[1][0])) for call in conn.exec_driver_sql.call_args_list],
                                 [5000, 2001])
                self.assertEqual(conn.begin.return_value.commit.call_count, 2)
                table = importer.TARGET_TABLES[group].split('.')[1]
                self.assertIn(f'INSERT INTO [dbo].[{table}] ([id])', conn.exec_driver_sql.call_args.args[0])
                self.assertEqual(set(stats.timings), expected | {'json', 'insert', 'commit', 'conexao_lote'})
                self.assertEqual(engine.connect.call_count, 1 if group == 'procedimentos' else 2)
                self.assertIn('totais da carga', output.getvalue())

    def test_json_preserves_dates_nulls_and_long_unicode_text(self):
        body = '\u00e7 " \\ \n' * 1000
        stamp = datetime(2026, 10, 10, 14, 13, 12, 123456)
        frame = pd.DataFrame({'d': [date(2026, 10, 10), None], 't': [stamp, pd.NaT],
                              'id': [9007199254740993, pd.NA], 'body': [body, '']})
        result = json.loads(importer.encode_json_batch(frame))
        self.assertEqual(result, [['2026-10-10', '2026-10-10T14:13:12.123456', 9007199254740993, body],
                                  [None, None, None, '']])

    def test_json_uses_milliseconds_for_legacy_sqlserver_datetime_only(self):
        frame = pd.DataFrame({
            'legacy': [pd.Timestamp('2026-11-12 20:20:57.043'), pd.NaT],
            'precise': [pd.Timestamp('2026-11-12 20:20:57.043285'), pd.NaT],
            'date_only': [date(2026, 11, 12), None],
        })
        payload = importer.encode_json_batch(frame, {
            'legacy': 'datetime', 'precise': 'datetime2(7)', 'date_only': 'date',
        })
        self.assertEqual(json.loads(payload), [['2026-11-12T20:20:57.043', '2026-11-12T20:20:57.043285', '2026-11-12'],
                                              [None, None, None]])

    def test_openjson_date_error_rolls_back_and_switches_remaining_batches_to_legacy(self):
        engine, conn = self.mock_analysis_engine()
        conn.exec_driver_sql.side_effect = DataError('INSERT teste', None, ValueError('22007', 'data invalida'))
        batches = [pd.DataFrame({'id': [1]}), pd.DataFrame({'id': [2]})]
        order = []
        conn.begin.return_value.rollback.side_effect = lambda: order.append('rollback')
        conn.begin.return_value.commit.side_effect = lambda: order.append('commit')

        def save(frame, **kwargs):
            order.append(frame['id'].iat[0])

        with redirect_stdout(io.StringIO()), \
                patch.object(importer, 'iter_parquet_batches', return_value=iter(batches)), \
                patch.object(importer, 'get_table_columns'), \
                patch.object(importer, 'get_json_batch_types', return_value={'id': 'int'}), \
                patch.object(importer, 'map_procedimentos', side_effect=lambda frame, _: frame), \
                patch.object(importer, 'print_diagnostics'), \
                patch.object(importer, 'prepare_for_insert', side_effect=lambda frame, _: frame), \
                patch.object(importer.ColaboradorImportFilter, 'apply', side_effect=lambda frame, _: frame), \
                patch.object(importer, 'validate_temporal_columns_by_table'), \
                patch.object(pd.DataFrame, 'to_sql', autospec=True, side_effect=save):
            stats = importer.process_parquet_streaming(engine, 'procedimentos', Path('procedimentos.parquet'), 7455, 1, False, ROOT)

        conn.exec_driver_sql.assert_called_once()
        self.assertEqual(order, ['rollback', 1, 'commit', 2, 'commit'])
        self.assertEqual((stats.inserted_rows, stats.failed_rows), (2, 0))

    def test_trigger_or_low_compatibility_keeps_legacy_insert(self):
        engine, conn = self.mock_analysis_engine()
        for reason in ('trigger de INSERT ativo', 'compatibilidade SQL Server inferior a 130 ou nao visivel'):
            with self.subTest(reason=reason), redirect_stdout(io.StringIO()):
                conn.execute.return_value.scalar_one.return_value = reason
                types = importer.get_json_batch_types(engine, 'dbo.migracao_analise', pd.DataFrame())
                self.assertEqual(types, {})
                self.assertIn('sys.trigger_events', str(conn.execute.call_args.args[0]))
        frame = pd.DataFrame({'id': [1]})
        with redirect_stdout(io.StringIO()), patch.object(pd.DataFrame, 'to_sql') as to_sql:
            timings = {}
            importer.insert_streaming_batch(engine, 'dbo', 'migracao_analise', frame, None, 'teste', timings)
        to_sql.assert_called_once()
        self.assertIs(to_sql.call_args.kwargs['con'], conn)
        conn.exec_driver_sql.assert_not_called()
        conn.begin.return_value.commit.assert_called_once()
        self.assertEqual(set(timings), {'to_sql', 'commit', 'conexao_lote'})

    def test_mismatched_insert_count_rolls_back(self):
        engine, conn = self.mock_analysis_engine()
        conn.exec_driver_sql.return_value.__enter__.return_value.rowcount = 1
        with redirect_stdout(io.StringIO()), self.assertRaisesRegex(RuntimeError, 'esperado: 2'):
            importer.insert_streaming_batch(engine, 'dbo', 'migracao_analise', pd.DataFrame({'id': [1, 2]}),
                                            'INSERT teste', 'teste', {})
        conn.begin.return_value.rollback.assert_called_once()
        conn.begin.return_value.commit.assert_not_called()

    def test_ambiguous_commit_does_not_retry_with_row_fallback(self):
        engine, conn = self.mock_analysis_engine()
        conn.begin.return_value.commit.side_effect = RuntimeError('conexao perdida')
        with redirect_stdout(io.StringIO()), \
                patch.object(importer, 'prepare_for_insert', side_effect=lambda frame, _: frame), \
                patch.object(importer.ColaboradorImportFilter, 'apply', side_effect=lambda frame, _: frame), \
                patch.object(importer, 'validate_temporal_columns_by_table'), \
                patch.object(pd.DataFrame, 'to_sql') as to_sql, \
                self.assertRaises(importer.BatchCommitError):
            importer.insert_dataframe(engine, 'dbo.migracao_analise', 'analises.parquet', pd.DataFrame({'id': [1]}),
                                      5000, True, ROOT, pd.DataFrame(), False, {'id': 'int'})
        conn.exec_driver_sql.assert_called_once()
        to_sql.assert_not_called()
