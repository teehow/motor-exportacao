import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow.parquet as pq
from openpyxl import Workbook

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'motor'), str(ROOT / 'painel_migracao')]
import core
import executar_migracao as executor
import exportar_riscos as riscos
from migracao_risco_planilha import RISK_COLUMNS, load_risk_workbook


class RiskWorkbookTests(unittest.TestCase):
    original = '00000003000100'
    final = '00000002000100'
    manual_row = (final, 'CONTRATO FINAL', 20, 30, 32, 'Vigilante', 'Mobilizacao', 138)

    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=ROOT)
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.workbook = self.folder / 'Riscos extras.xlsx'

    def make_workbook(self, rows, header=RISK_COLUMNS):
        workbook = Workbook()
        workbook.active.append(header)
        for row in rows:
            workbook.active.append(row)
        workbook.save(self.workbook)
        workbook.close()

    def test_load_ignores_extra_columns_preserves_cnpj_and_rejects_missing_data(self):
        row = (int(self.original), *self.manual_row[1:])
        self.make_workbook([(*row, 'ignorar'), [None]], [*RISK_COLUMNS, 'migracao_guid'])
        self.assertEqual(load_risk_workbook(self.workbook), [(self.original, *row[1:])])
        self.make_workbook([row[:-1]])
        with self.assertRaisesRegex(ValueError, 'linha 2, analise_objeto_identificador'):
            load_risk_workbook(self.workbook)
        self.make_workbook([], RISK_COLUMNS[:-1])
        with self.assertRaisesRegex(ValueError, 'colunas obrigatorias ausentes'):
            load_risk_workbook(self.workbook)

    def test_writes_extra_rows_then_removes_only_overlapping_duplicates_and_defaults(self):
        default_in_sheet = (*self.manual_row[:4], 0, 'Sem risco', 'Mobilizacao', 70)
        other_company = ('99999999000199', *self.manual_row[1:])
        self.make_workbook([self.manual_row, self.manual_row, default_in_sheet, other_company])
        args = SimpleNamespace(
            host='teste', port=5432, dbname='origem', user='teste', password='', sslmode='disable',
            company_id=2538, project_names=['PROJETO ORIGEM'], pendency_ids=[80], contratada_cnpjs=['00000000000001'],
            contratada_project_ids=[11], considerar_inactive=True, riscos_inclusao_xlsx=self.workbook,
            risco_padrao_descricao='Sem risco', risco_padrao_analise_id=[70, 80],
            project_block_size=1, chunksize=4, grupos_csv='grupos.csv', grupos_sep=';', grupos_encoding='utf-8',
            grupos_log_limit=0, contrato_numero_mapping={11: ('CONTRATO FINAL', 'OS')},
            consolidar_cnpj=self.final, contratante_cnpj=self.original,
        )
        prefix = (self.final, 'PROJETO ORIGEM', 20, 30)
        regular = [
            (*prefix, 0, 'Sem risco', 'Mobilizacao', 70, 11),
            (*prefix, 0, 'Sem risco', 'Mobilizacao', 80, 11),
            (*prefix, 32, 'Vigilante', 'Mobilizacao', 138, 11),
            (*prefix, 0, 'Sem risco', 'Outro grupo', 80, 11),
            (*prefix, 1, 'Outro risco', 'Mobilizacao', 80, 11),
            (self.final, 'PROJETO ORIGEM', 21, 30, 0, 'Sem risco', 'Mobilizacao', 70, 11),
        ]
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [(11, 'PROJETO ORIGEM', self.original, self.final, 20)]
        columns = [*RISK_COLUMNS, '_contrato_project_id']
        groups = pd.DataFrame(columns=['contrato_numero_csv', 'novo_risco_atividade_grupo_descricao'])
        out = self.folder / 'riscos.parquet'
        with patch.object(riscos.psycopg2, 'connect', return_value=connection), \
                patch.object(riscos, 'load_grupos_csv', return_value=groups), \
                patch.object(riscos, 'build_project_blocks', return_value=[[11]]), \
                patch.object(riscos, 'iter_project_rows',
                             return_value=(batch for batch in [(regular[:4], columns, 0), (regular[4:], columns, 0)])), \
                self.assertLogs(riscos.logger) as logs:
            riscos.export_to_parquet(args, out)
        data = pq.read_table(out).to_pylist()
        self.assertEqual([row['contrato_numero'] for row in data], ['CONTRATO FINAL'] * 4)
        self.assertEqual(tuple(data[0][column] for column in RISK_COLUMNS), self.manual_row)
        self.assertEqual(Counter((row['contratada_identificador'], row['risco_atividade_identificador'],
                                  row['risco_atividade_grupo_descricao']) for row in data),
                         Counter([(20, 32, 'Mobilizacao'), (20, 0, 'Outro grupo'), (20, 1, 'Mobilizacao'),
                                  (21, 0, 'Mobilizacao')]))
        self.assertEqual(cursor.execute.call_args.args[1]['planilha_contratada_ids'], [20])
        self.assertTrue(any('Total de riscos padrao substituidos pela planilha: 3' in line for line in logs.output))

    def test_optional_file_is_forwarded_only_to_risk_export(self):
        self.make_workbook([self.manual_row])
        argv = ['executar_migracao.py', '--company-id', '2535', '--riscos-inclusao-xlsx', str(self.workbook)]
        with patch.object(sys, 'argv', argv):
            self.assertEqual(executor.parse_args().riscos_inclusao_xlsx, self.workbook)
        cfg = core.defaults()
        cfg.update(company_ids='2535', mode='Completa', groups=['riscos', 'contratos'],
                   riscos_inclusao_xlsx=str(self.workbook))
        steps = core.build_steps(cfg, self.folder)
        self.assertEqual([(step['phase'], step['group']) for step in steps
                          if '--riscos-inclusao-xlsx' in step['command']], [('Exportacao', 'riscos')])
        with patch.object(sys, 'argv', steps[1]['command'][1:]):
            self.assertEqual(riscos.parse_args().riscos_inclusao_xlsx, self.workbook)
