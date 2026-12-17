import sqlite3
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
from exportar_procedimentos import SQL_DATAS_ANALISE, SQL_SELECT


class ProcedimentoPendenciaTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.executescript('''
            create table pendencias_base (
                pendencia_id integer, projeto_id integer, employee_id integer,
                analise_data text, pendencia_criada_em text
            );
            create table document (pendency_id integer, created_at text, deleted boolean);
            create table pendency_history (
                pendency_id integer, created_at text, message text, description text, item_name text, deleted boolean
            );
            create table pendency_employee (pendency_id integer, employee_id integer, deleted boolean);
            insert into pendencias_base values
                (7, 11, 42, null, '2026-10-02 13:39:12'),
                (8, 11, 42, '2026-10-20 10:19:24', '2026-10-02 13:39:12'),
                (9, 99, 42, null, '2026-10-03 07:30:00');
            insert into document values
                (7, '2026-10-04 16:12:12', false), (7, null, false),
                (7, '2026-10-05 12:00:00', true), (8, '2026-10-06 11:00:00', false);
            insert into pendency_history values
                (7, '2026-10-04 16:12:12', 'Data repetida', '', null, false),
                (7, '2026-10-07 09:08:17', 'Outra postagem', null, null, false),
                (9, '2026-10-10 10:00:00', 'Evento', 'Mudou status', null, false),
                (9, '2026-10-10 10:01:00', 'Irregularidade', '', 'Item', false),
                (9, '2026-10-10 10:02:00', '', '', null, false),
                (9, '2026-10-10 10:03:00', 'Apagado', '', null, true);
        ''')

    def test_dates_keep_the_same_priority_distinct_fallbacks_and_time(self):
        result = self.db.execute(f'with {SQL_DATAS_ANALISE} select * from datas_analise order by 1, 2').fetchall()
        self.assertEqual(result, [
            (7, '2026-10-02 13:39:12'), (7, '2026-10-04 16:12:12'), (7, '2026-10-07 09:08:17'),
            (8, '2026-10-20 10:19:24'), (9, '2026-10-03 07:30:00'),
        ])
        self.assertIn('inner join datas_analise as DAT on DAT.pendencia_id = PA.pendencia_id', SQL_SELECT)

    def test_contract_lookup_keys_are_unique_by_project_and_employee(self):
        self.db.executescript('''
            insert into pendency_employee values
                (7, 42, false), (7, 43, false), (7, 43, false), (8, 43, false),
                (7, 44, true), (9, 43, false), (9, null, false), (10, 45, false);
        ''')
        ctes = SQL_SELECT[SQL_SELECT.index('pendencias_colaboradores as materialized ('):
                          SQL_SELECT.index('contratos_colaborador as materialized (')].rstrip(',\n ')
        rows = self.db.execute(f'with {ctes} select * from alvos_contrato order by 1, 2').fetchall()
        self.assertEqual(rows, [(11, 42), (11, 43), (99, 42), (99, 43)])
        self.assertEqual(SQL_SELECT.count('from contract as CTT'), 1)
        self.assertEqual(SQL_SELECT.count('inner join contratos_colaborador as CTT'), 2)


class ProcedimentoRespostaTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.create_function('split_part', 3, lambda text, sep, n: None if text is None else
                                (text.split(sep)[n - 1] if len(text.split(sep)) >= n else ''))
        self.db.executescript('''
            create table pendencias_base (pendencia_id integer, analise_objeto_identificador integer);
            create table pendencias_alvo (
                pendencia_id integer, analise_objeto_identificador integer, analise_objeto_tipo_entrega text
            );
            create table system_checklist (
                id integer, system_pendency_id integer, checklist_order integer, deleted boolean
            );
            create table pendency_checklist (
                pendency_id integer, system_checklist_id integer, status text, invalid_description text, deleted boolean
            );
            insert into pendencias_base values (7, 21);
            insert into pendencias_alvo values (7, 21, 'SEM ENTREGA');
            insert into system_checklist values (11, 21, 2, false), (12, 21, 1, false), (13, 21, 3, false);
        ''')
        ctes = SQL_SELECT[SQL_SELECT.index('checklists_priorizados as'):SQL_SELECT.index('pendencias_alvo as (')].rstrip(',\n ')
        output = SQL_SELECT.split('SYS_CKL.id as procedimento_identificador,', 1)[1].split('from pendencias_alvo as PA', 1)[0]
        joins = SQL_SELECT.split('     inner join checklists_priorizados as SYS_CKL', 1)[1].split('     cross join lateral (', 1)[0]
        original = SQL_SELECT.rsplit('select case PCY_CKL.status', 1)[1].split('end as procedimento_conforme', 1)[0]
        exists_check = SQL_SELECT.split('        exists (', 1)[1].split(') as possui_resposta_checklist', 1)[0]
        exists_check = ('exists (' + exists_check + ')').replace('PCY.pendency_id', 'PA.analise_objeto_identificador')
        exists_check = exists_check.replace('PCY.id', 'PA.pendencia_id')
        aliases = {
            'CALC.procedimento_conforme': 'R.conforme_original',
            'PA.possui_resposta_checklist': 'R.possui_resposta_checklist',
            'SYS_CKL.procedimento_principal': 'R.procedimento_principal',
            'PA.analise_objeto_tipo_entrega': 'R.analise_objeto_tipo_entrega',
            'PCY_CKL.invalid_description': 'R.invalid_description',
        }
        for source, target in aliases.items():
            output = output.replace(source, target)
        output = output.replace('%%', '%')
        self.sql = f'''with {ctes}, linhas as (
            select PA.analise_objeto_tipo_entrega, SYS_CKL.id as procedimento_identificador,
                   SYS_CKL.procedimento_principal, {exists_check} as possui_resposta_checklist,
                   PCY_CKL.invalid_description, case PCY_CKL.status {original} end as conforme_original
            from pendencias_alvo PA
            inner join checklists_priorizados as SYS_CKL {joins}
        )
        select R.procedimento_identificador, {output}
        from linhas R order by R.procedimento_identificador'''

    def test_answers_use_indexable_table_join_and_flag_is_propagated_to_all_targets(self):
        self.assertNotIn('respostas_checklist as materialized', SQL_SELECT)
        self.assertNotIn('left join respostas_checklist', SQL_SELECT)
        self.assertIn('left join pendency_checklist as PCY_CKL', SQL_SELECT)
        self.assertEqual(SQL_SELECT.count('PB.possui_resposta_checklist,'), 3)

    def rows(self, delivery='SEM ENTREGA'):
        self.db.execute('update pendencias_alvo set analise_objeto_tipo_entrega = ?', (delivery,))
        return [dict(row) for row in self.db.execute(self.sql)]

    def assert_no_answers(self, delivery):
        rows = self.rows(delivery)
        self.assertEqual([(r['procedimento_identificador'], r['procedimento_conforme']) for r in rows],
                         [(11, 'N/A'), (12, 'NÃO'), (13, 'N/A')])
        principal = rows[1]
        if delivery == 'SEM ENTREGA':
            self.assertEqual(principal['procedimento_comentario'], 'O documento não foi apresentado (Migração BexUp).')
            self.assertEqual(principal['procedimento_recomendacao'], 'Deverá ser apresentado o documento.')
        else:
            self.assertEqual(principal['procedimento_comentario'],
                             'Confirmamos o recebimento do(s) documento(s) e/ou justificativa(s) (Migração BexUp).')
            self.assertEqual(principal['procedimento_recomendacao'],
                             'Este apontamento não é uma reprovação. Caso todos os documentos do colaborador tenham sido enviados, a análise entrará na fila de verificação da equipe Bernhoeft')
        for other in (rows[0], rows[2]):
            self.assertIsNone(other['procedimento_comentario'])
            self.assertIsNone(other['procedimento_recomendacao'])

    def test_no_delivery_or_presented_files_and_justifications_without_answers(self):
        for delivery in ('SEM ENTREGA', 'ARQUIVO', 'JUSTIFICATIVA'):
            with self.subTest(delivery=delivery):
                self.assert_no_answers(delivery)

    def test_null_or_unrecognized_responses_are_unanswered(self):
        self.db.executescript('''
            insert into pendency_checklist values (7, 11, null, null, false),
                (7, 12, 'NOT_EVALUATED', null, false), (7, 13, '', null, false);
        ''')
        self.assert_no_answers('ARQUIVO')

    def test_any_valid_answer_prevents_automatic_point_on_unanswered_principal(self):
        for status, expected in (('OK', 'SIM'), ('NOT_APPLICABLE', 'N/A'), ('INVALID', 'NÃO')):
            for delivery in ('SEM ENTREGA', 'ARQUIVO', 'JUSTIFICATIVA'):
                with self.subTest(status=status, delivery=delivery):
                    self.db.execute('delete from pendency_checklist')
                    self.db.execute('insert into pendency_checklist values (7, 11, ?, ?, false)',
                                    (status, 'Original RECOMENDAÇÃO:Orientacao original'))
                    rows = self.rows(delivery)
                    self.assertEqual([r['procedimento_conforme'] for r in rows], [expected, 'N/A', 'N/A'])
                    self.assertEqual(rows[0]['procedimento_comentario'], 'Original')
                    self.assertEqual(rows[0]['procedimento_recomendacao'], 'Orientacao original')
                    self.assertIsNone(rows[1]['procedimento_comentario'])
                    self.assertIsNone(rows[1]['procedimento_recomendacao'])

    def test_all_existing_answers_and_texts_are_preserved(self):
        self.db.executescript('''
            insert into pendency_checklist values
                (7, 11, 'OK', 'Sim', false),
                (7, 12, 'INVALID', 'Nao RECOMENDAÇÃO:Corrigir', false),
                (7, 13, 'NOT_APPLICABLE', 'Nao se aplica', false);
        ''')
        for delivery in ('SEM ENTREGA', 'ARQUIVO', 'JUSTIFICATIVA'):
            with self.subTest(delivery=delivery):
                rows = self.rows(delivery)
                self.assertEqual([r['procedimento_conforme'] for r in rows], ['SIM', 'NÃO', 'N/A'])
                self.assertEqual([r['procedimento_comentario'] for r in rows], ['Sim', 'Nao', 'Nao se aplica'])
                self.assertEqual(rows[1]['procedimento_recomendacao'], 'Corrigir')

    def test_deleted_foreign_or_inactive_template_answers_do_not_block_rule(self):
        self.db.executescript('''
            insert into system_checklist values (14, 21, 1, true), (15, 22, 1, false);
            insert into pendency_checklist values
                (7, 11, 'OK', null, true), (8, 11, 'OK', null, false),
                (7, 14, 'OK', null, false), (7, 15, 'OK', null, false);
        ''')
        self.assert_no_answers('JUSTIFICATIVA')

    def test_without_order_one_uses_smallest_active_checklist_id(self):
        self.db.execute('update system_checklist set checklist_order = 4 where id = 12')
        for delivery in ('SEM ENTREGA', 'ARQUIVO', 'JUSTIFICATIVA'):
            with self.subTest(delivery=delivery):
                rows = self.rows(delivery)
                self.assertEqual([r['procedimento_conforme'] for r in rows], ['NÃO', 'N/A', 'N/A'])
                self.assertIsNotNone(rows[0]['procedimento_recomendacao'])
                self.assertIsNone(rows[1]['procedimento_recomendacao'])

    def test_no_active_system_checklist_does_not_invent_identifiers(self):
        self.db.execute('update system_checklist set deleted = true')
        self.assertEqual(self.rows(), [])
