import csv
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
sys.path.insert(0, str(ROOT / 'painel_migracao'))
import core
import executar_migracao as executor
import importar_validar as importer
from migracao_import_filter import load_import_contract_filter


class ImportContractFilterTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=ROOT)
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.csv = self.root / 'pares.csv'
        self.csv.write_text('contratada_identificador;contrato_numero\n11;X\n22;"IDCT13062"""\n', encoding='utf-8-sig')
        self.pairs = load_import_contract_filter(self.csv)

    def test_csv_accepts_delimiters_and_preserves_quoted_values(self):
        for delimiter in (';', ',', '\t'):
            with self.subTest(delimiter=delimiter):
                with self.csv.open('w', newline='', encoding='utf-8-sig') as output:
                    csv.writer(output, delimiter=delimiter).writerows([
                        ('11', 'A' + delimiter + 'B'), ('22', 'IDCT13062"'), ('22', 'IDCT13062"'),
                    ])
                self.assertEqual(load_import_contract_filter(self.csv), {('11', 'A' + delimiter + 'B'), ('22', 'IDCT13062"')})

    def test_invalid_csv_does_not_turn_into_an_unfiltered_import(self):
        for data in ('', 'contratada_identificador;contrato_numero\n', 'contrato_numero;contratada_identificador\nX;11\n',
                     '11;\n', ';X\n', '11;X;extra\n', '11;"texto sem fechamento\n'):
            with self.subTest(data=data):
                self.csv.write_text(data, encoding='utf-8')
                with self.assertRaises(ValueError):
                    load_import_contract_filter(self.csv)

    def test_exact_pairs_do_not_cross_and_do_not_lose_quotes(self):
        frame = pd.DataFrame({'contratada_identificador': [11, 22, 22, 11, 22, None],
                              'contrato_numero': ['X', 'IDCT13062"', 'X', 'IDCT13062"', 'IDCT13062""', 'X']})
        self.assertEqual(importer.filter_import_contracts(frame, self.pairs).index.tolist(), [0, 1])
        with self.assertRaisesRegex(ValueError, 'contratada_identificador'):
            importer.filter_import_contracts(frame.drop(columns='contratada_identificador'), self.pairs)

    def test_all_groups_filter_before_mapping_except_operadores_and_blacklist(self):
        def record_insert(**kwargs):
            group = kwargs['table_name']
            rows = len(kwargs['df'])
            return importer.ImportStats(group, kwargs['parquet_name'], prepared_rows=rows, inserted_rows=rows)

        for group in core.GROUPS:
            with self.subTest(group=group):
                exempt = group in ('operadores', 'blacklist')
                filename = self.root / f'{group}.parquet'
                frame = pd.DataFrame({'row': [1, 2, 3, 4]})
                if not exempt:
                    frame['contratada_identificador'] = [11, 22, 11, 22]
                    frame['contrato_numero'] = ['outro', 'X', 'X', 'IDCT13062"']
                frame.to_parquet(filename)
                engine = Mock()
                engine.connect.return_value.__enter__ = Mock(return_value=Mock())
                engine.connect.return_value.__exit__ = Mock(return_value=False)
                with patch.object(importer, f'map_{group}', side_effect=lambda df, _: df) as mapper, \
                     patch.object(importer, 'insert_dataframe', side_effect=record_insert) as insert, \
                     patch.object(importer, 'get_table_columns'), patch.object(importer, 'get_json_batch_types'), \
                     patch.object(importer, 'filter_existing_contratos', side_effect=lambda _, __, df: df), \
                     patch.object(importer, 'filter_existing_colaboradores', side_effect=lambda _, __, df: df), \
                     patch.object(importer, 'filter_existing_operadores', side_effect=lambda _, __, df: df), \
                     patch.object(importer, 'filter_existing_operadores_vinculos', side_effect=lambda _, __, df: df), \
                     redirect_stdout(io.StringIO()):
                    stats = importer.process_one(engine, group, filename, 7455, 2, False, self.root, self.pairs)
                expected = [1, 2, 3, 4] if exempt else [3, 4]
                self.assertEqual([value for call in mapper.call_args_list for value in call.args[0]['row']], expected)
                self.assertEqual([value for call in insert.call_args_list for value in call.kwargs['df']['row']], expected)
                self.assertEqual((stats.read_rows, stats.inserted_rows), (4, len(expected)))

    def config(self):
        cfg = core.defaults()
        cfg.update(company_ids='7455', mode='Completa', groups=['contratos'], simulate=True)
        cfg['source'].update(database='teste', user='leitura')
        cfg['target'].update(database='teste', user='migracao')
        cfg['grupoareas_csv'] = str(ROOT / 'dados' / 'exemplos' / 'grupoAreas.csv')
        cfg['filters']['import_contract_data'] = str(self.csv)
        return cfg

    def test_panel_persists_filter_and_sends_only_to_imports(self):
        cfg = self.config()
        core.validate(cfg)
        profile = self.root / 'perfil.json'
        profile.write_text(json.dumps(core.public_config(cfg)), encoding='utf-8')
        self.assertEqual(core.load_profile(profile)['filters']['import_contract_data'], str(self.csv))
        export, load = core.build_steps(cfg, self.root)
        self.assertNotIn('--import-contract-data', export['command'])
        self.assertIn('--import-contract-data', load['command'])
        with patch.object(sys, 'argv', load['command'][1:]):
            self.assertEqual(importer.parse_args().import_contract_pairs, self.pairs)
        cfg['mode'] = 'Somente importacao'
        cfg['import_dir'] = str(self.root)
        self.assertIn('--import-contract-data', core.build_steps(cfg, self.root)[0]['command'])
        cfg['cleanup'] = True
        with self.assertRaisesRegex(ValueError, 'Desmarque a limpeza'):
            core.validate(cfg)

    def test_command_line_blocks_cleanup_before_execution(self):
        cfg = self.config()
        _, load = core.build_steps(cfg, self.root)
        for flags in (['--truncate'], ['--contratante-cnpj', '00000001000100']):
            with self.subTest(flags=flags), patch.object(sys, 'argv', load['command'][1:] + flags), \
                 redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                importer.parse_args()
        with patch.object(sys, 'argv', ['executar_migracao.py', '--company-id', '7455',
                                      '--import-contract-data', str(self.csv)]):
            self.assertEqual(executor.parse_args().import_contract_data, self.csv)

    def test_missing_parquet_keys_fail_before_opening_sql_server(self):
        cfg = self.config()
        _, load = core.build_steps(cfg, self.root)
        path = Path(load['parquet'])
        path.parent.mkdir(parents=True)
        pd.DataFrame({'contrato_numero': ['X']}).to_parquet(path)
        with patch.object(sys, 'argv', load['command'][1:]), patch.object(importer, 'build_engine') as engine, \
             self.assertRaisesRegex(ValueError, 'contratada_identificador'):
            importer.main()
        engine.assert_not_called()

    def test_filtered_load_does_not_delete_existing_records_globally(self):
        _, load = core.build_steps(self.config(), self.root)
        path = Path(load['parquet'])
        path.parent.mkdir(parents=True)
        pd.DataFrame({'contratada_identificador': [11], 'contrato_numero': ['X']}).to_parquet(path)
        with patch.object(sys, 'argv', load['command'][1:]), patch.object(importer, 'build_engine') as engine, \
             patch.object(importer, 'process_one', return_value=importer.ImportStats('dbo.migracao_contrato', path.name)) as process, \
             patch.object(importer, 'delete_contratos_status_diferente_3_duplicados_com_status3') as deduplicate, \
             redirect_stdout(io.StringIO()):
            engine.return_value.connect.return_value.__enter__ = Mock(return_value=Mock())
            engine.return_value.connect.return_value.__exit__ = Mock(return_value=False)
            self.assertEqual(importer.main(), 0)
        self.assertEqual(process.call_args.kwargs['contract_filter'], self.pairs)
        deduplicate.assert_not_called()
        engine.return_value.begin.assert_not_called()
