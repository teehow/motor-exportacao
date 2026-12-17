import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
import exportar_contratos as exporter


class ExportContratosTests(unittest.TestCase):
    def test_principal_uses_final_contract_across_chunks_and_only_for_configured_cnpjs(self):
        cols = ['contratante_cnpj', '_contrato_project_id', 'contrato_numero', 'contratada_identificador',
                'contratada_cnpj', 'contratada_tipo']
        rows = [
            ('12.345.678/0001-00', 1, 'origem1', '10', '00000000000001', 'Contratada'),
            ('12345678000100', 2, 'origem2', '1', '00000000000002', 'Subcontratada'),
            ('12345678000100', 3, 'origem3', '1', '00000000000003', 'Subcontratada'),
            ('99999999000199', 4, 'origem2', '1', '00000000000004', 'Subcontratada'),
            ('12345678000100', 5, 'origem5', '2', '00000000000005', 'Subcontratada'),
            ('12345678000100', 3, 'origem3', '2', '00000000000006', 'Contratada'),
            ('11111111000111', 6, 'fora do escopo', '1', '00000000000007', 'Subcontratada'),
        ]
        args = SimpleNamespace(company_id=7455, contratante_cnpj='12.345.678/0001-00;99999999000199',
                               host='teste', port=5432, dbname='origem', user='leitura', password='', sslmode='require',
                               grupoareas_csv='teste.csv', grupoareas_encoding='utf-8', grupoareas_sep=';',
                               grupoareas_log_limit=0, chunksize=3, project_names=None, contratada_cnpjs=None,
                               contratada_project_ids=None, contrato_numero_mapping={
                                   1: ('final', 'OS1', '11111111111111'), 5: ('final', 'OS5'),
                                   2: ('preservar', 'OS2'), 3: ('preservar', 'OS3'), 4: ('preservar', 'OS4'),
                               })
        chunks = [pd.DataFrame(batch, columns=cols).assign(contrato_objeto_contratual=None)
                  for batch in (rows[:3], rows[3:] + rows[:1])]
        with tempfile.TemporaryDirectory(dir=ROOT) as folder, \
                patch.object(exporter, 'load_grupoareas_mapping'), \
                patch.object(exporter, 'apply_grupoareas_mapping', side_effect=lambda frame, *_: frame), \
                patch.object(exporter.psycopg2, 'connect', return_value=Mock()), \
                patch.object(exporter, 'iter_sql_chunks', return_value=iter(chunks)):
            out = Path(folder) / 'contratos.parquet'
            exporter.export_to_parquet(args, out)
            result = pd.read_parquet(out).set_index('contratada_cnpj')

        self.assertEqual(len(result), 7)
        self.assertEqual(result['contratada_tipo'].to_dict(), {
            '00000000000001': 'Subcontratada', '00000000000002': 'Subcontratada',
            '00000000000003': 'Subcontratada', '00000000000004': 'CONTRATADA',
            '00000000000005': 'CONTRATADA', '00000000000006': 'Contratada', '00000000000007': 'Subcontratada',
        })

    def test_scope_remains_text_when_first_chunk_is_null(self):
        args = SimpleNamespace(company_id=7455, contratante_cnpj=None,
                               host='teste', port=5432, dbname='origem', user='leitura', password='', sslmode='require',
                               grupoareas_csv='teste.csv', grupoareas_encoding='utf-8', grupoareas_sep=';',
                               grupoareas_log_limit=0, chunksize=1, project_names=None, contratada_cnpjs=None,
                               contratada_project_ids=None, contrato_numero_mapping={})
        chunks = [pd.DataFrame({'contrato_numero': [str(i)], 'contrato_objeto_contratual': [scope]})
                  for i, scope in enumerate((None, 'Instalação e manutenção'))]
        with tempfile.TemporaryDirectory(dir=ROOT) as folder, \
                patch.object(exporter, 'load_grupoareas_mapping'), \
                patch.object(exporter, 'apply_grupoareas_mapping', side_effect=lambda frame, *_: frame), \
                patch.object(exporter.psycopg2, 'connect', return_value=Mock()), \
                patch.object(exporter, 'iter_sql_chunks', return_value=iter(chunks)) as query:
            out = Path(folder) / 'contratos.parquet'
            exporter.export_to_parquet(args, out)
            result = pd.read_parquet(out)['contrato_objeto_contratual']

        self.assertRegex(query.call_args.args[0], r'PRJ\.scope\s+as contrato_objeto_contratual')
        self.assertTrue(pd.isna(result.iloc[0]))
        self.assertEqual(result.iloc[1], 'Instalação e manutenção')
