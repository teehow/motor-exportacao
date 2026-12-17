import csv
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
import importar_validar as importer
from migracao_contrato_mapping import apply_contrato_mapping, load_contrato_mapping
from migracao_project_filter import load_project_data


class ContractCsvQuotesTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=ROOT)
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def write_csv(self, filename, header, rows, separator=';'):
        path = self.root / filename
        with path.open('w', encoding='utf-8-sig', newline='') as file:
            writer = csv.writer(file, delimiter=separator)
            writer.writerow(header)
            writer.writerows(rows)
        self.assertNotIn('""', path.read_text(encoding='utf-8-sig')[:8192])
        return path

    def test_mapping_decodes_quotes_outside_the_dialect_sample(self):
        for separator in (';', ',', '\t'):
            with self.subTest(separator=separator):
                path = self.write_csv('contratoNumero.csv', ['project_id', 'contrato_numero', 'project.name'], [
                    *((i, 'IDCT' + str(i), 'Nome de projeto longo ' * 4) for i in range(1, 151)),
                    (17607, 'IDCT13062"', 'OS "com aspas"'),
                    (17608, 'IDCT13062""', 'OS sem aspas'),
                ], separator)
                mapping = load_contrato_mapping(path)
                self.assertEqual(mapping[17607], ('IDCT13062"', 'OS "com aspas"'))
                self.assertEqual(mapping[17608], ('IDCT13062""', 'OS sem aspas'))

    def test_project_filter_preserves_literal_quotes_beyond_the_sample(self):
        path = self.write_csv('projetos.csv', ['id', 'project.name'], [
            *((i, f'Projeto {i} ' + 'nome longo ' * 6) for i in range(1, 151)),
            (17607, 'Projeto com "aspas"'),
        ])
        self.assertEqual(load_project_data(path)[-1], 'Projeto com "aspas"')

    def test_parquet_and_all_contract_import_mappers_preserve_quotes(self):
        kwargs = {'contrato_numero_mapping': {1: ('IDCT13062"', 'OS "1"'), 2: ('IDCT13062""', 'OS "2"')}}
        raw = pd.DataFrame({'_contrato_project_id': [1, 2, 3], 'contrato_numero': ['A', 'B', 'C"'],
                            'contrato_numero_ordem_servico': ['A', 'B', 'C"']})
        path = self.root / 'contratos.parquet'
        apply_contrato_mapping(raw, SimpleNamespace(**kwargs)).to_parquet(path, index=False)
        from_parquet = pd.read_parquet(path)
        expected = ['IDCT13062"', 'IDCT13062""', 'C"']
        metadata = pd.DataFrame([dict(COLUMN_NAME='contrato_numero', DATA_TYPE='varchar',
                                      CHARACTER_MAXIMUM_LENGTH=250, IS_IDENTITY=0, IS_COMPUTED=0)])
        for group in ('contratos', 'colaboradores', 'analises', 'procedimentos', 'riscos', 'integracoes', 'operadores_vinculos'):
            with self.subTest(group=group):
                mapped = getattr(importer, f'map_{group}')(from_parquet, 7455)
                ready = importer.prepare_for_insert(mapped, metadata)
                self.assertEqual(ready['contrato_numero'].tolist(), expected)
                if group in ('analises', 'procedimentos'):
                    self.assertEqual(json.loads(importer.encode_json_batch(ready)), [[value] for value in expected])
                if group == 'contratos':
                    self.assertEqual(mapped['contrato_numero_ordem_servico'].tolist(), ['OS "1"', 'OS "2"', 'C"'])
