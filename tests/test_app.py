import datetime
import os
import unittest
from unittest.mock import Mock, patch

from botocore.exceptions import ClientError
from slack_bolt.request import BoltRequest
from slack_sdk.errors import SlackApiError
from slack_sdk.web import SlackResponse, WebClient


# Import the actual Bolt application without contacting Slack or AWS.
with patch.dict(os.environ, {
    'SLACK_BOT_TOKEN': 'xoxb-test', 'SLACK_SIGNING_SECRET': 'test',
    'DYNAMODB_TABLE': 'test', 'GOOGLE_SHEET_NAME': 'test',
    'WARDEN_WORKER_NAME': 'test-worker', 'WARDEN_TIMEZONE': 'America/Los_Angeles',
}), patch('boto3.resource'), patch('slack_sdk.WebClient.auth_test', return_value=SlackResponse(
    client=WebClient(token='xoxb-test'), http_verb='POST', api_url='https://slack.com/api/auth.test',
    req_args={}, data={'ok': True, 'user_id': 'BOT', 'bot_id': 'B1', 'team_id': 'T1'},
    headers={}, status_code=200,
)):
    import app as warden


class AttendanceTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.client.users_info.return_value = {'user': {'real_name': 'Member'}}
        self.ref = {'subgroup_id': 'g', 'week_start': '2026-11-30', 'active_days': ['Tuesday']}
        self.sg = {'name': 'Group', 'vp': 'VP'}
        self.shift = datetime.datetime(2026, 12, 1, 17, tzinfo=warden.TIMEZONE)
        self.event = {'type': 'reaction_added', 'user': 'U1', 'reaction': 'tuesday',
                      'item': {'type': 'message', 'channel': 'C1', 'ts': '123.45'}}
        self.event['event_ts'] = str((self.shift - datetime.timedelta(hours=2)).timestamp())

    def process(self, event_id='E1'):
        return warden.process_reaction(self.event, event_id, self.client)

    def test_signup_and_cancel_use_same_shift_date(self):
        with patch.object(warden, 'get_message_ref', return_value=self.ref) as lookup, \
                patch.object(warden, 'get_subgroup_by_id', return_value=self.sg), \
                patch.object(warden, 'update_sheet') as sheet, patch.object(warden, 'run_once') as once:
            self.process()
            self.event['type'] = 'reaction_removed'
            self.process('E2')
            self.assertEqual(sheet.call_args_list[0].args[2], '2026-12-01 (Tuesday)')
            self.assertEqual(sheet.call_args_list[1].args[2], '2026-12-01 (Tuesday)')
            self.assertEqual(once.call_args.args[:2], ('E2', 'alert'))
            lookup.assert_called_with('123.45', 'C1')

    def test_no_alert_for_past_or_24_hour_boundary(self):
        self.event['type'] = 'reaction_removed'
        with patch.object(warden, 'get_message_ref', return_value=self.ref), \
                patch.object(warden, 'get_subgroup_by_id', return_value=self.sg), \
                patch.object(warden, 'update_sheet'), patch.object(warden, 'run_once') as once:
            for hours in (-1, 0, 24, 25):
                with self.subTest(hours=hours):
                    self.event['event_ts'] = str((self.shift - datetime.timedelta(hours=hours)).timestamp())
                    self.process()
            once.assert_not_called()

    def test_alert_attempted_when_sheet_unavailable(self):
        self.event['type'] = 'reaction_removed'
        with patch.object(warden, 'get_message_ref', return_value=self.ref), \
                patch.object(warden, 'get_subgroup_by_id', return_value=self.sg), \
                patch.object(warden, 'update_sheet', side_effect=RuntimeError('sheet unavailable')), \
                patch.object(warden, 'run_once') as once:
            with self.assertRaises(RuntimeError):
                self.process()
            once.assert_called_once()

    def test_inactive_day_and_non_message_ignored(self):
        with patch.object(warden, 'get_message_ref', return_value=self.ref), \
                patch.object(warden, 'get_subgroup_by_id', return_value=self.sg), \
                patch.object(warden, 'update_sheet') as sheet:
            self.event['reaction'] = 'wednesday'
            self.process()
            self.event['reaction'] = 'tuesday'
            self.event['item']['type'] = 'file'
            self.process()
            sheet.assert_not_called()


class PersistenceTests(unittest.TestCase):
    def test_duplicate_claim_skips_external_operation(self):
        conflict = ClientError({'Error': {'Code': 'ConditionalCheckFailedException'}}, 'PutItem')
        operation = Mock()
        with patch.object(warden, 'table') as table:
            table.put_item.side_effect = [None, conflict]
            self.assertTrue(warden.run_once('E1', 'sheet', operation))
            self.assertFalse(warden.run_once('E1', 'sheet', operation))
            operation.assert_called_once()
            self.assertEqual(table.put_item.call_args.kwargs['ConditionExpression'], 'attribute_not_exists(pk)')

    def test_rate_limit_releases_claim_for_retry(self):
        response = Mock(status_code=429)
        operation = Mock(side_effect=SlackApiError('rate limited', response))
        with patch.object(warden, 'table') as table:
            with self.assertRaises(SlackApiError):
                warden.run_once('E1', 'alert', operation)
            table.delete_item.assert_called_once_with(Key={'pk': 'EFFECT', 'sk': 'E1:alert'})

    def test_ambiguous_write_failure_keeps_claim(self):
        operation = Mock(side_effect=TimeoutError('unknown outcome'))
        with patch.object(warden, 'table') as table:
            with self.assertRaises(TimeoutError):
                warden.run_once('E1', 'sheet', operation)
            table.delete_item.assert_not_called()
            self.assertEqual(table.update_item.call_args.kwargs['ExpressionAttributeValues'], {':status': 'failed'})

    def test_legacy_message_channel_and_expiry(self):
        record = {'channel': 'C1', 'expire': warden.expires_in(1)}
        with patch.object(warden, 'table') as table:
            table.get_item.side_effect = [{}, {'Item': record}]
            self.assertEqual(warden.get_message_ref('123', 'C1'), record)
            table.get_item.side_effect = [{}, {'Item': record}]
            self.assertIsNone(warden.get_message_ref('123', 'C2'))
            table.get_item.side_effect = [{'Item': {'channel': 'C1', 'expire': 1}}, {}]
            self.assertIsNone(warden.get_message_ref('123', 'C1'))

    def test_subgroup_update_does_not_replace_item(self):
        with patch.object(warden, 'table') as table:
            warden.update_subgroup('g', {'ping': 'true'})
            table.put_item.assert_not_called()
            self.assertEqual(table.update_item.call_args.kwargs['ConditionExpression'], 'attribute_exists(pk)')

    def test_paginated_subgroups(self):
        with patch.object(warden, 'table') as table:
            table.query.side_effect = [{'Items': [{'sk': '1'}], 'LastEvaluatedKey': {'sk': '1'}},
                                       {'Items': [{'sk': '2'}]}]
            self.assertEqual(warden.get_subgroups(), [{'sk': '1'}, {'sk': '2'}])
            self.assertEqual(table.query.call_args.kwargs['ExclusiveStartKey'], {'sk': '1'})


class WorkflowTests(unittest.TestCase):
    def test_bolt_dispatches_both_reaction_events(self):
        for kind in ('reaction_added', 'reaction_removed'):
            with self.subTest(kind=kind), patch.object(warden, 'enqueue_work') as queue:
                event = {'type': kind, 'user': 'U1', 'reaction': 'tuesday',
                         'item': {'type': 'message', 'channel': 'C1', 'ts': '123.45'},
                         'event_ts': '123.46'}
                body = {'type': 'event_callback', 'event_id': 'E1', 'team_id': 'T1', 'event': event}
                response = warden.app.dispatch(BoltRequest(body=body, mode='socket_mode'))
                self.assertEqual(response.status, 200)
                queue.assert_called_once_with({'kind': 'reaction', 'event_id': 'E1', 'event': event})

    def test_reversed_holiday_range(self):
        view = {'state': {'values': {'s': {'i': {'selected_date': '2026-12-02'}},
                                     'e': {'i': {'selected_date': '2026-12-01'}}}}}
        ack = Mock()
        with patch.object(warden, 'set_config') as save:
            warden.view_save_range(ack, view)
            save.assert_not_called()
            self.assertEqual(ack.call_args.kwargs['response_action'], 'errors')

    def test_force_post_queues_without_posting(self):
        ack = Mock()
        body = {'actions': [{'action_id': 'force_post', 'action_ts': '123.45'}],
                'view': {'id': 'V1', 'hash': 'H1'}}
        with patch.object(warden, 'enqueue_work') as queue, patch.object(warden, 'send_schedule_post') as post:
            warden.queue_admin_work(ack, body)
            ack.assert_called_once()
            post.assert_not_called()
            self.assertEqual(queue.call_args.args[0]['job_id'], 'V1:123.45')

    def test_connection_checks_google_api(self):
        event = {'kind': 'test_conn', 'view_id': 'V1'}
        with patch.object(warden, 'get_workbook') as workbook, patch.object(warden, 'WebClient') as slack:
            warden.worker(event, None)
            workbook.return_value.worksheets.assert_called_once()
            self.assertIn('successful', str(slack.return_value.views_update.call_args))
            workbook.side_effect = RuntimeError('unavailable')
            warden.worker(event, None)
            self.assertIn('failed', str(slack.return_value.views_update.call_args))

    def test_skip_next_is_not_consumed_twice_on_retry(self):
        sg = {'sk': 'g', 'channel': 'C1', 'skip_next': 'true', 'days_cfg': '["Tuesday"]'}
        client = Mock()
        with patch.object(warden, 'local_now', return_value=datetime.datetime(2026, 11, 28, tzinfo=warden.TIMEZONE)), \
                patch.object(warden, 'get_subgroups', return_value=[sg]), \
                patch.object(warden, 'get_config', side_effect=lambda key, default: 'true' if key == 'build_season_active' else default), \
                patch.object(warden, 'claim_effect', side_effect=[True, False]), \
                patch.object(warden, 'effect_status', return_value='skipped'), \
                patch.object(warden, 'finish_effect'), patch.object(warden, 'update_subgroup') as update:
            warden.send_schedule_post(client)
            sg['skip_next'] = 'false'
            warden.send_schedule_post(client)
            update.assert_called_once_with('g', {'skip_next': 'false'})
            client.chat_postMessage.assert_not_called()


if __name__ == '__main__':
    unittest.main()
