import re
import sqlite3
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'motor'))
from exportar_analises import SQL_AUTORES_ENTREGAS, SQL_ENTREGAS_PENDENCIA, SQL_SELECT


MIGRATION_EMAIL = 'migracao@bernhoeft.com.br'


class JustificativaTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.create_function('least', 2, lambda a, b: min((x for x in (a, b) if x is not None), default=None))
        self.db.executescript("""
            create table document (
                id integer, pendency_id integer, deleted boolean,
                filename text, bucket_doc_id integer, size integer,
                issue_date text, created_at text, document_review text,
                updated_at text
            );
            create table document_action_log (
                id integer, document_id integer, action text, deleted boolean,
                created_at text, editor_account_current_email text
            );
            create table pendency_history (
                id integer, pendency_id integer, deleted boolean,
                message text, description text, item_name text, created_at text
            );
            create table pendency_checklist_log (pendency_id integer, created_at text, deleted boolean);
            create table pendencias_alvo (
                pendencia_id integer, _contrato_project_id integer, contratada_identificador integer,
                pendencia_criada_em text, colaborador_identificador integer
            );
            insert into pendencias_alvo values (7, 11, 22, '2026-11-10 07:00:00', 1),
                (8, 99, 22, '2026-11-10 07:00:00', 1), (9, 11, 99, '2026-11-10 07:00:00', 1);
            create table pendency_comment (
                id integer, pendency_id integer, deleted boolean,
                message text, created_at text, project_owner boolean, email text, author text, updated_at text
            );
            create table account (id integer, name text, email text, deleted boolean, active boolean, uid text);
            create table account_company (account_id integer, company_id integer, deleted boolean);
            create table project_company_account (
                account_id integer, project_id integer, provider_id integer, deleted boolean
            );
            insert into account values
                (1, 'Autor cliente', 'cliente@example.com', false, true, '1'),
                (2, 'Autor fornecedor', 'cadastro.fornecedor@example.com', false, true, '2');
            insert into account_company values (1, 7455, false);
            insert into project_company_account values (2, 11, 22, false);
            insert into pendency_comment values
                (201, 7, false, 'Comentario original', '2026-11-11 09:00:00', true, 'cliente@example.com', 'Autor cliente', '2026-11-11 09:15:00'),
                (202, 7, false, 'Outro comentario', '2026-11-12 10:00:00', false, 'fornecedor@example.com', 'Autor fornecedor', '2026-11-12 10:00:00'),
                (203, 7, true, 'Comentario excluido', '2026-11-12 11:00:00', true, 'excluido@example.com', 'Autor excluido', null),
                (204, 8, false, 'Outra pendencia', '2026-11-12 11:00:00', true, 'outro@example.com', 'Outro autor', null);
            insert into pendency_history values
                (1, 7, false, 'Justificativa original', null, null, '2026-11-11 09:00:00'),
                (2, 7, false, 'Outra justificativa', '', null, '2026-11-12 10:00:00'),
                (3, 7, false, 'Mudou o status', 'Evento de sistema', null, '2026-11-12 11:00:00'),
                (4, 7, false, 'Irregularidade', '', 'Item', '2026-11-12 11:00:00'),
                (5, 7, false, '', '', null, '2026-11-12 11:00:00'),
                (6, 7, false, null, '', null, '2026-11-12 11:00:00'),
                (7, 7, true, 'Excluida', '', null, '2026-11-12 11:00:00'),
                (8, 8, false, 'Outra pendencia', '', null, '2026-11-12 11:00:00');
        """)
        baixa = SQL_SELECT.split('    AUT.justificativa_autor_identificador,\n', 1)[1].split('\nfrom pendencias_alvo as PA', 1)[0]
        dados_entregas = (SQL_AUTORES_ENTREGAS + ',' + SQL_ENTREGAS_PENDENCIA).replace('%%', '%').replace(
            "COM.created_at + interval '1 minute'", "datetime(COM.created_at, '+1 minute')",
        )
        dados_entregas = re.sub(r'::(?:integer|text|timestamp|date)\b', '', dados_entregas)
        joins = SQL_SELECT.split('\nfrom pendencias_alvo as PA', 1)[1]
        self.sql = f"""
            with parametros as (select 7455 as company_id, :usuario as usuario_migracao, '2022-10-18' as data_corte),
                 {dados_entregas}
            select RES.*, PA.colaborador_identificador, AUT.justificativa_autor_identificador,
                   coalesce(DAT.analise_data, RES.data_postagem_resposta, PA.pendencia_criada_em) as analise_data_analise,
                   {baixa}
            from pendencias_alvo as PA {joins}
            where PA.pendencia_id = :pendencia_id
        """
        self.params = {'pendencia_id': 7, 'usuario': MIGRATION_EMAIL}

    def result(self):
        return list(self.db.execute(self.sql, self.params))

    def test_all_active_comments_replace_history_as_delivery_source(self):
        rows = self.result()
        self.assertEqual(
            {(row['analise_objeto_tipo_entrega'], row['justificativa_identificador'],
              row['justificativa_texto'], row['justificativa_data_postagem']) for row in rows},
            {('JUSTIFICATIVA', 201, 'Comentario original', '2026-11-11 09:00:00'),
             ('JUSTIFICATIVA', 202, 'Outro comentario', '2026-11-12 10:00:00')},
        )
        self.assertEqual({row['justificativa_identificador']: row['justificativa_autor_identificador'] for row in rows},
                         {201: '1', 202: '2'})

    def test_files_and_justifications_keep_their_own_types_without_multiplying_rows(self):
        self.db.executescript("""
            insert into document (id, pendency_id, deleted, filename, bucket_doc_id, size,
                                  issue_date, created_at, document_review) values
                (101, 7, false, 'arquivo', null, 1, null, '2026-11-10 08:00:00', null),
                (102, 7, false, 'outro arquivo', null, 1, null, '2026-11-10 10:00:00', 'OK'),
                (103, 7, true, 'excluido', null, 1, null, '2026-11-10 12:00:00', null);
        """)
        rows = self.result()
        self.assertCountEqual(
            [(row['analise_objeto_tipo_entrega'], row['documento_identificador'], row['justificativa_identificador'],
              row['justificativa_texto'], row['justificativa_data_postagem']) for row in rows],
            [('ARQUIVO', 101, None, None, None), ('ARQUIVO', 102, None, None, None),
             ('JUSTIFICATIVA', None, 201, 'Comentario original', '2026-11-11 09:00:00'),
             ('JUSTIFICATIVA', None, 202, 'Outro comentario', '2026-11-12 10:00:00')],
        )
        conformidade = SQL_SELECT.split('PA.analise_objeto_descricao,\n    ', 1)[1].split(' as analise_objeto_conforme', 1)[0]
        conformidade = self.db.execute(
            f'select documento_identificador, justificativa_identificador, {conformidade} as conforme '
            f'from ({self.sql}) as RES', self.params,
        )
        self.assertCountEqual([tuple(row) for row in conformidade],
                              [(101, None, 'NIL'), (102, None, 'N/A'), (None, 201, 'N/A'), (None, 202, 'N/A')])

    def test_deleted_file_does_not_change_justification_type(self):
        self.db.execute("insert into document (id, pendency_id, deleted) values (101, 7, true)")
        self.assertEqual([row['analise_objeto_tipo_entrega'] for row in self.result()], ['JUSTIFICATIVA', 'JUSTIFICATIVA'])

    def test_without_active_comments_keeps_no_delivery_despite_history(self):
        self.db.execute('update pendency_comment set deleted = true')
        self.assertEqual([row['analise_objeto_tipo_entrega'] for row in self.result()], ['SEM ENTREGA'])

    def test_shared_pendency_emits_each_delivery_once_per_target_with_latest_review_time(self):
        self.db.executescript("""
            insert into pendencias_alvo values (7, 11, 22, '2026-11-10 07:00:00', 2);
            insert into pendency_checklist_log values
                (7, '2026-11-13 10:00:00', false), (7, '2026-11-13 11:00:00', true),
                (7, '2026-11-13 09:00:00', false), (8, '2026-11-13 12:00:00', false);
        """)
        result = self.result()
        self.assertCountEqual([(row['colaborador_identificador'], row['justificativa_identificador']) for row in result],
                              [(1, 201), (1, 202), (2, 201), (2, 202)])
        self.assertEqual({row['analise_data_analise'] for row in result}, {'2026-11-13 10:00:00'})

    def test_empty_message_does_not_exclude_active_comments(self):
        self.db.executescript("""
            insert into pendency_comment values
                (205, 7, false, '', '2026-11-13 12:00:00', false, null, null, null),
                (206, 7, false, null, '2026-11-14 12:00:00', false, null, null, null);
        """)
        self.assertEqual({row['justificativa_identificador'] for row in self.result()}, {201, 202, 205, 206})

    def test_review_is_calculated_for_each_comment(self):
        self.db.executescript("""
            insert into pendency_comment values
                (205, 7, false, 'Depois da baixa', '2026-11-13 12:00:00', false, 'segundo@example.com', 'Segundo autor', null);
            insert into pendency_history values
                (20, 7, false, '', 'Mudou o status para: Em aberto', null, '2026-11-12 10:00:00'),
                (21, 7, true, '', 'Mudou o status para: Concluído', null, '2026-11-12 10:01:00'),
                (22, 8, false, '', 'Mudou o status para: Concluído', null, '2026-11-12 10:02:00'),
                (23, 7, false, '', 'Outro evento', null, '2026-11-12 10:03:00'),
                (24, 7, false, '', 'Mudou o status para: Não se aplica', null, '2026-11-12 10:04:00'),
                (25, 7, false, '', 'Mudou o status para: Pré-reprovado', null, '2026-11-12 10:05:00');
        """)
        rows = {row['justificativa_identificador']: row for row in self.result()}
        self.assertEqual(len(rows), 3)
        self.assertEqual((rows[201]['entrega_data_baixa'], rows[201]['entrega_autor_baixa_identificador']),
                         ('2026-11-12 10:00:00', '1'))
        self.assertEqual((rows[202]['entrega_data_baixa'], rows[202]['entrega_autor_baixa_identificador']),
                         ('2026-11-12 10:04:00', MIGRATION_EMAIL))
        self.assertEqual(rows[202]['justificativa_data_postagem'], '2026-11-12 10:00:00')
        self.assertIsNone(rows[205]['entrega_data_baixa'])
        self.assertIsNone(rows[205]['entrega_autor_baixa_identificador'])

    def test_external_comment_without_history_is_unreviewed_regardless_of_owner(self):
        for row in self.result():
            self.assertIsNone(row['entrega_data_baixa'])
            self.assertIsNone(row['entrega_autor_baixa_identificador'])

    def test_internal_comment_without_history_adds_minute_to_posting_case_insensitively(self):
        for domain in ('BeRnHoEfT.com.br', 'BeXuP.com.br'):
            with self.subTest(domain=domain):
                email = f'time@{domain}'
                self.db.execute('update account set email = ? where id = 1', (email,))
                self.db.execute('update pendency_comment set email = ?, project_owner = false where id = 201', (email,))
                row = next(row for row in self.result() if row['justificativa_identificador'] == 201)
                self.assertEqual(row['entrega_data_baixa'], '2026-11-11 09:01:00')
                self.assertEqual(row['entrega_autor_baixa_identificador'], '1')
                self.assertEqual(row['justificativa_data_postagem'], '2026-11-11 09:00:00')

    def test_internal_comment_prefers_history_and_falls_back_when_operator_does_not_exist(self):
        self.db.execute("update pendency_comment set email = 'desconhecido@BexUp.com.br' where id = 201")
        row = next(row for row in self.result() if row['justificativa_identificador'] == 201)
        self.assertEqual((row['entrega_data_baixa'], row['entrega_autor_baixa_identificador']),
                         ('2026-11-11 09:01:00', MIGRATION_EMAIL))
        self.db.execute("""
            insert into pendency_history values
                (20, 7, false, '', 'Mudou o status para: Concluído', null, '2026-11-11 12:00:00')
        """)
        row = next(row for row in self.result() if row['justificativa_identificador'] == 201)
        self.assertEqual((row['entrega_data_baixa'], row['entrega_autor_baixa_identificador']),
                         ('2026-11-11 12:00:00', MIGRATION_EMAIL))

    def test_unrelated_operators_and_inactive_links_fall_back_to_migration(self):
        self.db.executescript("""
            delete from account_company;
            insert into account_company values (1, 99, false), (1, 7455, true);
            insert into project_company_account values
                (1, 99, 22, false), (1, 11, 99, false), (1, 11, 22, true);
            insert into pendency_history values
                (20, 7, false, '', 'Mudou o status para: Concluído', null, '2026-11-11 12:00:00');
        """)
        row = next(row for row in self.result() if row['justificativa_identificador'] == 201)
        self.assertEqual(row['justificativa_autor_identificador'], MIGRATION_EMAIL)
        self.assertEqual(row['entrega_autor_baixa_identificador'], MIGRATION_EMAIL)

    def test_review_author_matches_email_independently_of_comment_author_name(self):
        self.db.executescript("""
            update pendency_comment set author = 'Nome desconhecido', email = 'cadastro.fornecedor@example.com' where id = 202;
            insert into pendency_history values
                (20, 7, false, '', 'Mudou o status para: Pré-reprovado', null, '2026-11-12 14:00:00');
        """)
        row = next(row for row in self.result() if row['justificativa_identificador'] == 202)
        self.assertEqual(row['justificativa_autor_identificador'], MIGRATION_EMAIL)
        self.assertEqual(row['entrega_autor_baixa_identificador'], '2')

    def test_operator_name_collision_prefers_matching_email_without_duplicating_delivery(self):
        self.db.executescript("""
            insert into account values (0, 'Autor cliente', 'homonimo@example.com', false, true, '0');
            insert into account_company values (0, 7455, false), (1, 7455, false);
        """)
        rows = [row for row in self.result() if row['justificativa_identificador'] == 201]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['justificativa_autor_identificador'], '1')

    def test_repeated_comment_keys_are_resolved_within_each_project_and_provider(self):
        self.db.executescript("""
            insert into pendency_comment values
                (205, 7, false, 'Mesmo autor', '2026-11-13 12:00:00', true,
                 'cadastro.fornecedor@example.com', 'Autor fornecedor', '2026-11-13 12:30:00'),
                (206, 8, false, 'Outro projeto', '2026-11-13 12:00:00', true,
                 'cadastro.fornecedor@example.com', 'Autor fornecedor', '2026-11-13 12:30:00'),
                (207, 9, false, 'Outra contratada', '2026-11-13 12:00:00', true,
                 'cadastro.fornecedor@example.com', 'Autor fornecedor', '2026-11-13 12:30:00');
            insert into pendency_history values
                (20, 7, false, '', 'Mudou o status para: Em aberto', null, '2026-11-14 12:00:00'),
                (21, 8, false, '', 'Mudou o status para: Em aberto', null, '2026-11-14 12:00:00'),
                (22, 9, false, '', 'Mudou o status para: Em aberto', null, '2026-11-14 12:00:00');
        """)
        for pendencia, comentario, autor in [(7, 205, '2'), (8, 206, MIGRATION_EMAIL), (9, 207, MIGRATION_EMAIL)]:
            with self.subTest(pendencia=pendencia):
                rows = [row for row in self.db.execute(self.sql, {**self.params, 'pendencia_id': pendencia})
                        if row['justificativa_identificador'] == comentario]
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]['justificativa_autor_identificador'], autor)
                self.assertEqual(rows[0]['entrega_autor_baixa_identificador'], autor)

    def test_document_review_uses_latest_eligible_log_or_updated_at(self):
        self.db.executescript("""
            delete from pendency_comment;
            insert into account values
                (3, 'Ultimo operador', 'ultimo@example.com', false, true, '3'),
                (4, 'Outra contratada', 'outro@example.com', false, true, '4'),
                (5, 'Operador da contratada', 'pendente@example.com', false, true, '5');
            insert into account_company values (3, 7455, false);
            insert into project_company_account values (4, 11, 99, false), (5, 11, 22, false);
            insert into document (id, pendency_id, deleted, document_review, updated_at) values
                (101, 7, false, 'APPROVED', '2026-11-20 17:00:00'),
                (102, 7, false, 'REJECTED', '2023-11-20 17:00:00'),
                (103, 7, false, 'PENDING', '2026-11-20 17:00:00'),
                (104, 7, false, '', '2026-11-20 17:00:00'),
                (105, 7, false, null, '2026-11-20 17:00:00'),
                (106, 7, false, 'APPROVED', '2026-11-20 17:00:00'),
                (107, 7, false, 'REJECTED', '2026-11-20 17:00:00'),
                (108, 7, false, 'PENDING', '2026-11-20 17:00:00'),
                (109, 7, false, 'PENDING', '2026-11-20 17:00:00');
            insert into document_action_log values
                (1, 101, 'CHANGE_REVIEW_TO_APPROVED', false, '2026-11-20 12:00:00', 'primeiro@example.com'),
                (2, 101, 'CHANGE_REVIEW_TO_PENDING', false, '2026-11-20 13:00:00', 'ultimo@example.com'),
                (3, 101, 'CHANGE_REVIEW_TO_APPROVED', true, '2026-11-20 14:00:00', 'excluido@example.com'),
                (4, 101, 'DOWNLOAD', false, '2026-11-20 15:00:00', 'download@example.com'),
                (5, 999, 'CHANGE_REVIEW_TO_APPROVED', false, '2026-11-20 16:00:00', 'outro@example.com'),
                (6, 103, 'CHANGE_REVIEW_TO_APPROVED', false, '2026-11-20 16:00:00', 'antigo@example.com'),
                (7, 106, 'CHANGE_REVIEW_TO_APPROVED', false, '2026-11-20 16:00:00', 'outro@example.com'),
                (8, 107, 'CHANGE_REVIEW_TO_REJECTED', false, '2026-11-20 16:00:00', 'cadastro.fornecedor@example.com'),
                (9, 103, 'CHANGE_REVIEW_TO_PENDING', false, '2026-11-20 16:30:00', 'pendente@example.com'),
                (10, 104, 'CHANGE_REVIEW_TO_PENDING', false, '2026-11-20 16:30:00', 'vazio@example.com'),
                (11, 105, 'CHANGE_REVIEW_TO_APPROVED', false, '2026-11-20 16:30:00', 'nulo@example.com'),
                (12, 108, 'CHANGE_REVIEW_TO_PENDING', true, '2026-11-20 16:30:00', 'excluido@example.com'),
                (13, 109, 'CHANGE_REVIEW_TO_PENDING', false, '2026-11-20 16:30:00', null);
        """)
        rows = {row['documento_identificador']: row for row in self.result() if row['documento_identificador']}
        self.assertEqual(len(rows), 9)
        self.assertEqual((rows[101]['entrega_data_baixa'], rows[101]['entrega_autor_baixa_identificador']),
                         ('2026-11-20 13:00:00', '3'))
        self.assertEqual((rows[102]['entrega_data_baixa'], rows[102]['entrega_autor_baixa_identificador']),
                         ('2023-11-20 17:00:00', MIGRATION_EMAIL))
        self.assertEqual((rows[103]['entrega_data_baixa'], rows[103]['entrega_autor_baixa_identificador']),
                         ('2026-11-20 16:30:00', '5'))
        self.assertEqual((rows[106]['entrega_data_baixa'], rows[106]['entrega_autor_baixa_identificador']),
                         ('2026-11-20 16:00:00', MIGRATION_EMAIL))
        self.assertEqual((rows[107]['entrega_data_baixa'], rows[107]['entrega_autor_baixa_identificador']),
                         ('2026-11-20 16:00:00', '2'))
        self.assertEqual((rows[108]['entrega_data_baixa'], rows[108]['entrega_autor_baixa_identificador']),
                         ('2026-11-20 17:00:00', MIGRATION_EMAIL))
        self.assertEqual((rows[109]['entrega_data_baixa'], rows[109]['entrega_autor_baixa_identificador']),
                         ('2026-11-20 16:30:00', MIGRATION_EMAIL))
        for key in (104, 105):
            self.assertIsNone(rows[key]['entrega_data_baixa'])
            self.assertIsNone(rows[key]['entrega_autor_baixa_identificador'])
