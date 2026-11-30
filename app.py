try:
    import unzip_requirements
except ImportError:
    pass

import os
import logging
import json
import datetime
import re
from zoneinfo import ZoneInfo
import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError
from slack_bolt import App
from slack_bolt.adapter.aws_lambda import SlackRequestHandler
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError
import gspread
from gspread.exceptions import APIError, WorksheetNotFound

# --- SETUP ---
logger = logging.getLogger()
logger.setLevel(logging.INFO)

SLACK_BOT_TOKEN = os.environ.get("SLACK_BOT_TOKEN")
SLACK_SIGNING_SECRET = os.environ.get("SLACK_SIGNING_SECRET")
TABLE_NAME = os.environ.get("DYNAMODB_TABLE")
GOOGLE_SHEET_NAME = os.environ.get("GOOGLE_SHEET_NAME")
TIMEZONE = ZoneInfo(os.environ.get("WARDEN_TIMEZONE", "America/Los_Angeles"))


def local_now():
    return datetime.datetime.now(TIMEZONE)


def expires_in(days):
    return int((datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=days)).timestamp())

dynamodb = boto3.resource('dynamodb')
table = dynamodb.Table(TABLE_NAME)

app = App(token=SLACK_BOT_TOKEN, signing_secret=SLACK_SIGNING_SECRET, process_before_response=True)
handler_wrapper = SlackRequestHandler(app)

# Defaults
DEFAULT_MSG_TEMPLATE = (
    "*Shift Sign-up for Week of {date}*\n"
    "Please react with the emoji corresponding to the days you plan to attend.\n\n"
    "*Rules:*\n"
    "1. React to sign up.\n"
    "2. Notify your VP if you are absent.\n"
    "3. Un-reacting within 24h of a shift triggers an alert."
)
DEFAULT_POST_DAY = "Saturday"

# STRICT ORDER for sorting
DAY_ORDER = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
FALLBACK_DAYS = ["Tuesday", "Wednesday", "Thursday", "Saturday", "Sunday"]

EMOJI_MAP = {
    "Monday": "monday", "Tuesday": "tuesday", "Wednesday": "wednesday",
    "Thursday": "thursday", "Friday": "friday", "Saturday": "saturday", "Sunday": "sunday"
}


# --- DATABASE LAYER ---

def get_config(key, default=None):
    item = table.get_item(Key={'pk': 'CONFIG', 'sk': key}, ConsistentRead=True).get('Item')
    return item['value'] if item else default

def set_config(key, value):
    table.put_item(Item={'pk': 'CONFIG', 'sk': key, 'value': str(value)})


def add_subgroup(id, name, channel, vp):
    table.put_item(Item={
        'pk': 'SUBGROUP', 'sk': id, 'name': name, 'channel': channel, 'vp': vp,
        'active': 'true', 'skip_next': 'false', 'custom_msg': 'NONE',
        'days_cfg': 'GLOBAL', 'ping': 'false'
    })


def get_subgroups():
    kwargs = {'KeyConditionExpression': Key('pk').eq('SUBGROUP'), 'ConsistentRead': True}
    items = []
    while True:
        response = table.query(**kwargs)
        items.extend(response['Items'])
        if not response.get('LastEvaluatedKey'):
            return items
        kwargs['ExclusiveStartKey'] = response['LastEvaluatedKey']


def get_subgroup_by_id(sk):
    return table.get_item(Key={'pk': 'SUBGROUP', 'sk': sk}, ConsistentRead=True).get('Item')


def update_subgroup(sk, updates):
    names = {f'#k{i}': key for i, key in enumerate(updates)}
    values = {f':v{i}': value for i, value in enumerate(updates.values())}
    table.update_item(
        Key={'pk': 'SUBGROUP', 'sk': sk},
        UpdateExpression='SET ' + ', '.join(f'#k{i} = :v{i}' for i in range(len(updates))),
        ExpressionAttributeNames=names, ExpressionAttributeValues=values,
        ConditionExpression='attribute_exists(pk)',
    )


def toggle_subgroup(sk, field, default):
    # Compare and swap so simultaneous clicks cannot lose a toggle.
    for _ in range(5):
        item = get_subgroup_by_id(sk)
        if not item:
            raise ValueError('Subgroup no longer exists')
        current = item.get(field, default)
        try:
            table.update_item(
                Key={'pk': 'SUBGROUP', 'sk': sk},
                UpdateExpression='SET #field = :new',
                ConditionExpression='attribute_exists(pk) AND (#field = :old OR attribute_not_exists(#field))',
                ExpressionAttributeNames={'#field': field},
                ExpressionAttributeValues={':old': current, ':new': 'false' if current == 'true' else 'true'},
            )
            return
        except ClientError as error:
            if error.response['Error']['Code'] != 'ConditionalCheckFailedException':
                raise
    raise RuntimeError('Subgroup changed repeatedly; please retry')

def delete_subgroup(sk):
    table.delete_item(Key={'pk': 'SUBGROUP', 'sk': sk})


def save_message_ref(ts, channel, subgroup_id, week_start, active_days):
    table.put_item(Item={
        'pk': 'MSG', 'sk': f'{channel}:{ts}', 'channel': channel,
        'subgroup_id': subgroup_id, 'week_start': str(week_start),
        'active_days': active_days, 'expire': expires_in(14),
    })


def get_message_ref(ts, channel):
    for key in (f'{channel}:{ts}', str(ts)):
        item = table.get_item(Key={'pk': 'MSG', 'sk': key}, ConsistentRead=True).get('Item')
        if item and item.get('channel') == channel:
            if item.get('expire', 0) > datetime.datetime.now(datetime.timezone.utc).timestamp():
                return item
    return None


def claim_effect(event_id, effect):
    # Claim before external writes. An ambiguous network failure must not cause
    # a duplicate append or notification on a Slack/Lambda retry.
    try:
        table.put_item(
            Item={'pk': 'EFFECT', 'sk': f'{event_id}:{effect}', 'expire': expires_in(14), 'status': 'claimed'},
            ConditionExpression='attribute_not_exists(pk)',
        )
        return True
    except ClientError as error:
        if error.response['Error']['Code'] == 'ConditionalCheckFailedException':
            return False
        raise


def finish_effect(event_id, effect, status):
    table.update_item(Key={'pk': 'EFFECT', 'sk': f'{event_id}:{effect}'},
                      UpdateExpression='SET #status = :status',
                      ExpressionAttributeNames={'#status': 'status'},
                      ExpressionAttributeValues={':status': status})


def effect_status(event_id, effect):
    item = table.get_item(Key={'pk': 'EFFECT', 'sk': f'{event_id}:{effect}'},
                          ConsistentRead=True).get('Item')
    return item.get('status') if item else None


def run_once(event_id, effect, operation):
    if not claim_effect(event_id, effect):
        return False
    try:
        operation()
    except Exception as error:
        # A rate-limit response explicitly rejects the request, so it is safe
        # to retry. Other failures may occur after the service applied it.
        if isinstance(error, (SlackApiError, APIError)) and error.response.status_code == 429:
            table.delete_item(Key={'pk': 'EFFECT', 'sk': f'{event_id}:{effect}'})
            raise
        finish_effect(event_id, effect, 'failed')
        logger.error('External effect failed: %s %s (%s); reconcile before replaying',
                     event_id, effect, type(error).__name__)
        raise
    finish_effect(event_id, effect, 'completed')
    return True


# --- GOOGLE SHEETS LAYER ---
def get_workbook():
    secret_id = os.environ.get('GOOGLE_SERVICE_ACCOUNT_SECRET_ID')
    if secret_id:
        secret = boto3.client('secretsmanager').get_secret_value(SecretId=secret_id)
        client = gspread.service_account_from_dict(json.loads(secret['SecretString']))
    elif not os.environ.get('AWS_LAMBDA_FUNCTION_NAME'):
        client = gspread.service_account(filename='service_account.json')
    else:
        raise RuntimeError('Google service account secret is not configured')
    return client.open(GOOGLE_SHEET_NAME)


def update_sheet(user, uid, day, sg_name, action, event_id):
    if effect_status(event_id, 'sheet'):
        return False
    wb = get_workbook()
    safe_name = re.sub(r'[\\/*?:\[\]]', '_', str(sg_name))[:100]
    try:
        sheet = wb.worksheet(safe_name)
    except WorksheetNotFound:
        try:
            sheet = wb.add_worksheet(title=safe_name, rows=1000, cols=10)
        except APIError:
            # Another invocation may have created the worksheet concurrently.
            sheet = wb.worksheet(safe_name)
    # Idempotent header write, including worksheets created by earlier versions.
    if not sheet.row_values(1):
        sheet.update(range_name='A1:D1', values=[['Timestamp', 'Action', 'Day', 'User']])
    timestamp = local_now().strftime('%Y-%m-%d %H:%M:%S')
    return run_once(event_id, 'sheet', lambda: sheet.append_row(
        [timestamp, action.upper(), day, f'{user} ({uid})']))

# --- BUSINESS LOGIC ---

def get_active_days(sg_item=None):
    configured = sg_item.get('days_cfg', 'GLOBAL') if sg_item else 'GLOBAL'
    if configured == 'GLOBAL':
        configured = get_config('global_days', 'NONE')
    days = FALLBACK_DAYS if configured == 'NONE' else json.loads(configured)
    return [day for day in DAY_ORDER if day in days]


def get_next_week_start(today=None):
    today = today or local_now().date()
    return today + datetime.timedelta(days=7 - today.weekday())

def send_schedule_post(client, force=False, target_sg_id=None, job_id=None):
    today = local_now().date()
    if not force and not target_sg_id:
        if get_config("build_season_active", "false") != "true":
            return "Skipped (Inactive)"

        today_str = today.isoformat()
        skip_list = json.loads(get_config("skip_dates", "[]"))
        if today_str in skip_list:
            return "Skipped (Holiday)"

        target_day = get_config("post_day", DEFAULT_POST_DAY)
        if today.strftime("%A") != target_day:
            return f"Skipped (Not {target_day})"

    sgs = get_subgroups()
    if target_sg_id:
        sgs = [sg for sg in sgs if sg['sk'] == target_sg_id]

    if not sgs: return "No Subgroups"

    next_monday = get_next_week_start(today)
    start_str = next_monday.strftime("%Y-%m-%d")
    global_template = get_config("msg_template", DEFAULT_MSG_TEMPLATE)

    count = 0
    failures = 0
    for sg in sgs:
        if not force and sg.get('active', 'true') != 'true':
            continue

        custom = sg.get('custom_msg', 'NONE')
        template = custom if custom != 'NONE' else global_template
        msg_text = template.replace("{date}", start_str)

        if sg.get('ping', 'false') == 'true':
            msg_text = f"<!channel> {msg_text}"

        active_days = get_active_days(sg)
        effect_id = job_id or f'schedule:{start_str}'
        effect = f'post:{sg["sk"]}'
        if (not force or job_id) and not claim_effect(effect_id, effect):
            status = effect_status(effect_id, effect)
            count += status == 'completed'
            failures += status in ('failed', 'claimed')
            continue
        try:
            if not force and sg.get('skip_next', 'false') == 'true':
                update_subgroup(sg['sk'], {'skip_next': 'false'})
                finish_effect(effect_id, effect, 'skipped')
                continue
            resp = client.chat_postMessage(channel=sg['channel'], text=msg_text)
            try:
                save_message_ref(resp['ts'], sg['channel'], sg['sk'], start_str, active_days)
            except Exception:
                # Avoid leaving a visible signup that the bot cannot track.
                try:
                    client.chat_delete(channel=sg['channel'], ts=resp['ts'])
                except Exception as cleanup_error:
                    logger.error('Untracked signup needs cleanup for subgroup %s: %s',
                                 sg['sk'], type(cleanup_error).__name__)
                raise
            count += 1
            for day in active_days:
                try:
                    client.reactions_add(channel=sg['channel'], timestamp=resp['ts'], name=EMOJI_MAP[day])
                except Exception as error:
                    failures += 1
                    logger.warning('Could not seed %s reaction for subgroup %s: %s', day, sg['sk'], type(error).__name__)
            if not force or job_id:
                finish_effect(effect_id, effect, 'completed')
        except Exception as error:
            failures += 1
            if not force or job_id:
                finish_effect(effect_id, effect, 'failed')
            logger.error('Post failed for subgroup %s: %s', sg['sk'], type(error).__name__)

    return f'Posted to {count} subgroups ({failures} errors)'

# --- EVENT HANDLERS ---
def enqueue_work(payload):
    response = boto3.client('lambda').invoke(
        FunctionName=os.environ['WARDEN_WORKER_NAME'], InvocationType='Event',
        Payload=json.dumps(payload).encode('utf-8'),
    )
    if response['StatusCode'] != 202:
        raise RuntimeError('Worker invocation was not accepted')


@app.event('reaction_added')
@app.event('reaction_removed')
def queue_reaction(body, event, context, ack):
    if event.get('user') == context.bot_user_id:
        ack()
        return
    item = event.get('item', {})
    if item.get('type') == 'message' and event.get('reaction') in EMOJI_MAP.values():
        enqueue_work({'kind': 'reaction', 'event_id': body['event_id'], 'event': event})
    ack()


def process_reaction(event, event_id, client):
    item = event.get('item', {})
    if item.get('type') != 'message' or not item.get('channel') or not item.get('ts'):
        return
    day_name = next((day for day, emoji in EMOJI_MAP.items() if emoji == event.get('reaction')), None)
    if not day_name:
        return
    msg_ref = get_message_ref(item['ts'], item['channel'])
    if not msg_ref:
        return
    sg = get_subgroup_by_id(msg_ref['subgroup_id'])
    if not sg:
        return
    days = msg_ref.get('active_days')
    if day_name not in (days if days is not None else get_active_days(sg)):
        return
    week_start = datetime.date.fromisoformat(msg_ref['week_start'])
    shift_date = week_start + datetime.timedelta(days=DAY_ORDER.index(day_name))
    user_id = event['user']
    user = client.users_info(user=user_id)['user']
    user_name = user.get('real_name') or user.get('name') or user_id
    action = 'cancel' if event['type'] == 'reaction_removed' else 'signup'
    try:
        update_sheet(user_name, user_id, f'{shift_date} ({day_name})', sg['name'], action, event_id)
    finally:
        # An unavailable spreadsheet must not suppress a time-sensitive alert.
        if action == 'cancel' and sg.get('vp'):
            shift_hour = 10 if day_name in ('Saturday', 'Sunday') else 17
            shift_start = datetime.datetime.combine(shift_date, datetime.time(shift_hour), TIMEZONE)
            event_time = datetime.datetime.fromtimestamp(float(event['event_ts']), datetime.timezone.utc)
            until_shift = shift_start.astimezone(datetime.timezone.utc) - event_time
            if datetime.timedelta(0) < until_shift < datetime.timedelta(hours=24):
                alert = (f':warning: *Attendance Alert*\n*{user_name}* removed their signup for '
                         f'*{day_name}* ({shift_date}) less than 24h before start.')
                run_once(event_id, 'alert', lambda: client.chat_postMessage(channel=sg['vp'], text=alert))

# --- UI LOGIC ---

def consolidate_dates(dates):
    if not dates: return []
    try:
        sorted_dates = sorted([datetime.datetime.strptime(d, "%Y-%m-%d") for d in dates])
    except (TypeError, ValueError):
        logger.warning('Invalid dates in holiday configuration')
        return []

    if not sorted_dates: return []
    ranges = []
    current_start = sorted_dates[0]
    current_end = sorted_dates[0]

    for i in range(1, len(sorted_dates)):
        if sorted_dates[i] == current_end + datetime.timedelta(days=1):
            current_end = sorted_dates[i]
        else:
            ranges.append((current_start, current_end))
            current_start = sorted_dates[i]
            current_end = sorted_dates[i]
    ranges.append((current_start, current_end))
    return ranges


def build_main_menu():
    is_active = get_config("build_season_active", "false") == "true"
    status_emoji = "🟢" if is_active else "🔴"
    btn_style = "danger" if is_active else "primary"
    btn_text = "Stop Season" if is_active else "Start Season"
    post_day = get_config("post_day", DEFAULT_POST_DAY)

    return [
        {"type": "header", "text": {"type": "plain_text", "text": "Jeff Control"}},
        {"type": "section",
         "text": {"type": "mrkdwn", "text": f"*Global Status:* {status_emoji} (Posting on {post_day}s)"}, "accessory": {
            "type": "button", "text": {"type": "plain_text", "text": btn_text}, "style": btn_style,
            "action_id": "toggle_season"
        }},
        {"type": "divider"},
        {"type": "section", "text": {"type": "mrkdwn", "text": "*Subgroup Management*"}},
        {"type": "actions", "elements": [
            {"type": "button", "text": {"type": "plain_text", "text": "👥 Manage Subgroups"},
             "action_id": "list_sg_btn"},
            {"type": "button", "text": {"type": "plain_text", "text": "📅 Holidays / Breaks"}, "action_id": "open_skips"}
        ]},
        {"type": "divider"},
        {"type": "section", "text": {"type": "mrkdwn", "text": "*Global Tools*"}},
        {"type": "actions", "elements": [
            {"type": "button", "text": {"type": "plain_text", "text": "⚙️ Global Settings"},
             "action_id": "open_settings"},
            {"type": "button", "text": {"type": "plain_text", "text": "🚀 Force Post ALL"}, "action_id": "force_post",
             "style": "danger"},
            {"type": "button", "text": {"type": "plain_text", "text": "📊 Test Connection"}, "action_id": "test_conn"}
        ]}
    ]


def build_holiday_menu():
    skips = json.loads(get_config("skip_dates", "[]"))
    ranges = consolidate_dates(skips)

    blocks = [{"type": "header", "text": {"type": "plain_text", "text": "Manage Holidays"}}]

    if not ranges:
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "_No holidays configured._"}})
    else:
        for r_start, r_end in ranges:
            s_str = r_start.strftime("%Y-%m-%d")
            e_str = r_end.strftime("%Y-%m-%d")

            label = f"• {s_str}"
            if s_str != e_str:
                label = f"• {s_str}  to  {e_str}"

            val = f"{s_str}|{e_str}"
            blocks.append({
                "type": "section",
                "text": {"type": "mrkdwn", "text": label},
                "accessory": {"type": "button", "text": {"type": "plain_text", "text": "🗑 Remove"}, "value": val,
                              "action_id": "remove_holiday_range"}
            })

    blocks.append({"type": "divider"})
    blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "*Add Dates:*"}})
    blocks.append({"type": "actions", "elements": [
        {"type": "button", "text": {"type": "plain_text", "text": "➕ Add Date Range"},
         "action_id": "open_range_picker"},
        {"type": "datepicker", "action_id": "toggle_date_val",
         "placeholder": {"type": "plain_text", "text": "Toggle Single Date"}}
    ]})
    blocks.append({"type": "actions", "elements": [
        {"type": "button", "text": {"type": "plain_text", "text": "🗑 Clear All"}, "action_id": "clear_all_holidays",
         "style": "danger", "confirm": {"title": {"type": "plain_text", "text": "Confirm"},
                                        "text": {"type": "plain_text",
                                                 "text": "Are you sure you want to clear ALL holidays?"},
                                        "confirm": {"type": "plain_text", "text": "Yes"},
                                        "deny": {"type": "plain_text", "text": "No"}}}
    ]})

    return blocks


def build_sg_detail_menu(sg_id):
    sg = get_subgroup_by_id(sg_id)
    if not sg: return [{"type": "section", "text": {"type": "mrkdwn", "text": "Error: Group not found."}}]

    is_active = sg.get('active', 'true') == 'true'
    act_emoji = "🟢" if is_active else "🔴"
    act_btn = "Pause" if is_active else "Activate"
    act_style = "danger" if is_active else "primary"

    ping_active = sg.get('ping', 'false') == 'true'
    ping_emoji = "🔔" if ping_active else "🔕"
    ping_btn = "Disable Ping" if ping_active else "Enable Ping"

    skip_next = sg.get('skip_next', 'false') == 'true'
    skip_emoji = "⏭️" if skip_next else "▶️"
    skip_btn = "Unskip" if skip_next else "Skip Next"

    custom_msg = sg.get('custom_msg', 'NONE')
    msg_preview = "Global Template" if custom_msg == 'NONE' else "Custom Message"

    days_cfg = sg.get('days_cfg', 'GLOBAL')
    if days_cfg == 'GLOBAL':
        days_prev = "Global Settings"
    else:
        days_prev = ", ".join([d[:3] for d in json.loads(days_cfg)])

    return [
        {"type": "header", "text": {"type": "plain_text", "text": f"Manage: {sg['name']}"}},
        {"type": "section", "fields": [
            {"type": "mrkdwn", "text": f"*Channel:*\n<#{sg['channel']}>"},
            {"type": "mrkdwn", "text": f"*VP:*\n<@{sg.get('vp')}>"}
        ]},
        {"type": "divider"},
        {"type": "section", "text": {"type": "mrkdwn", "text": f"*Status:* {act_emoji}"},
         "accessory": {"type": "button", "text": {"type": "plain_text", "text": act_btn}, "style": act_style,
                       "value": sg_id, "action_id": "sg_toggle_active"}},
        {"type": "section", "text": {"type": "mrkdwn", "text": f"*Ping Channel:* {ping_emoji}"},
         "accessory": {"type": "button", "text": {"type": "plain_text", "text": ping_btn}, "value": sg_id,
                       "action_id": "sg_toggle_ping"}},
        {"type": "section", "text": {"type": "mrkdwn", "text": f"*Next Week:* {skip_emoji}"},
         "accessory": {"type": "button", "text": {"type": "plain_text", "text": skip_btn}, "value": sg_id,
                       "action_id": "sg_toggle_skip"}},
        {"type": "section", "text": {"type": "mrkdwn", "text": f"*Msg:* {msg_preview}"},
         "accessory": {"type": "button", "text": {"type": "plain_text", "text": "✏️ Edit"}, "value": sg_id,
                       "action_id": "sg_edit_msg"}},
        {"type": "section", "text": {"type": "mrkdwn", "text": f"*Days:* {days_prev}"},
         "accessory": {"type": "button", "text": {"type": "plain_text", "text": "📅 Edit Days"}, "value": sg_id,
                       "action_id": "sg_edit_days"}},
        {"type": "divider"},
        {"type": "actions", "elements": [
            {"type": "button", "text": {"type": "plain_text", "text": "🚀 Force Post"}, "value": sg_id,
             "action_id": "sg_force_post", "style": "danger"},
            {"type": "button", "text": {"type": "plain_text", "text": "⬅ Back"}, "action_id": "list_sg_btn"},
            {"type": "button", "text": {"type": "plain_text", "text": "🗑 Delete"}, "value": sg_id,
             "action_id": "del_sg", "style": "danger"}
        ]}
    ]


# --- UI HANDLERS ---

@app.command("/jeff-config")
def cmd_conf(ack, body, client):
    ack()
    user_id = body["user_id"]
    try:
        user_info = client.users_info(user=user_id)
        if not (user_info["user"]["is_admin"] or user_info["user"]["is_owner"]):
            client.chat_postEphemeral(channel=body['channel_id'], user=user_id, text=":no_entry: Admins only.")
            return
    except Exception as error:
        logger.warning('Could not verify Slack admin role: %s', type(error).__name__)
        return
    client.views_open(trigger_id=body["trigger_id"],
                      view={"type": "modal", "callback_id": "main", "title": {"type": "plain_text", "text": "Jeff"},
                            "blocks": build_main_menu()})


@app.action("toggle_season")
def act_toggle(ack, body, client):
    ack()
    curr = get_config("build_season_active", "false")
    set_config("build_season_active", "false" if curr == "true" else "true")
    client.views_update(view_id=body['view']['id'],
                        view={"type": "modal", "callback_id": "main", "title": {"type": "plain_text", "text": "Jeff"},
                              "blocks": build_main_menu()})


@app.action('force_post')
@app.action('sg_force_post')
@app.action('test_conn')
def queue_admin_work(ack, body):
    action = body['actions'][0]
    view = body['view']
    enqueue_work({
        'kind': action['action_id'], 'job_id': f'{view["id"]}:{action["action_ts"]}',
        'view_id': view['id'], 'view_hash': view.get('hash'), 'subgroup_id': action.get('value'),
    })
    ack()

@app.action("list_sg_btn")
def act_list(ack, body, client):
    ack()
    sgs = get_subgroups()
    blocks = [{"type": "header", "text": {"type": "plain_text", "text": "Select a Subgroup"}}]
    for sg in sgs:
        status = "🟢" if sg.get('active', 'true') == 'true' else "🔴"
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": f"{status} *{sg['name']}* <#{sg['channel']}>"},
            "accessory": {"type": "button", "text": {"type": "plain_text", "text": "Manage"}, "value": sg['sk'],
                          "action_id": "manage_sg"}
        })
    blocks.append({"type": "divider"})
    blocks.append({"type": "actions", "elements": [
        {"type": "button", "text": {"type": "plain_text", "text": "Add Subgroup"}, "action_id": "add_sg_btn"}]})

    # NAVIGATION LOGIC (SWAP VS PUSH)
    if body.get('view', {}).get('callback_id') == 'sg_detail':
        client.views_update(view_id=body['view']['id'], view={"type": "modal", "callback_id": "sg_list",
                                                              "title": {"type": "plain_text", "text": "Groups"},
                                                              "blocks": blocks})
    elif body.get('view', {}).get('callback_id') == 'main':
        client.views_push(trigger_id=body["trigger_id"], view={"type": "modal", "callback_id": "sg_list",
                                                               "title": {"type": "plain_text", "text": "Groups"},
                                                               "blocks": blocks})
    else:
        client.views_update(view_id=body['view']['id'], view={"type": "modal", "callback_id": "sg_list",
                                                              "title": {"type": "plain_text", "text": "Groups"},
                                                              "blocks": blocks})


@app.action("manage_sg")
def act_manage(ack, body, client):
    ack()
    sg_id = body['actions'][0]['value']
    # CRITICAL FIX: Use Update here to avoid push limit
    client.views_update(view_id=body['view']['id'], view={
        "type": "modal", "callback_id": "sg_detail", "title": {"type": "plain_text", "text": "Manage Group"},
        "private_metadata": sg_id,
        "blocks": build_sg_detail_menu(sg_id)
    })


def refresh_sg_detail(client, view_id, sg_id):
    client.views_update(view_id=view_id, view={
        "type": "modal", "callback_id": "sg_detail", "title": {"type": "plain_text", "text": "Manage Group"},
        "private_metadata": sg_id,
        "blocks": build_sg_detail_menu(sg_id)
    })


@app.action("sg_toggle_active")
def act_sg_toggle_active(ack, body, client):
    ack()
    sg_id = body['actions'][0]['value']
    toggle_subgroup(sg_id, 'active', 'true')
    refresh_sg_detail(client, body['view']['id'], sg_id)


@app.action("sg_toggle_ping")
def act_sg_toggle_ping(ack, body, client):
    ack()
    sg_id = body['actions'][0]['value']
    toggle_subgroup(sg_id, 'ping', 'false')
    refresh_sg_detail(client, body['view']['id'], sg_id)


@app.action("sg_toggle_skip")
def act_sg_toggle_skip(ack, body, client):
    ack()
    sg_id = body['actions'][0]['value']
    toggle_subgroup(sg_id, 'skip_next', 'false')
    refresh_sg_detail(client, body['view']['id'], sg_id)




# --- EDIT MSG ---
@app.action("sg_edit_msg")
def act_sg_edit_msg(ack, body, client):
    ack()
    sg_id = body['actions'][0]['value']
    sg = get_subgroup_by_id(sg_id)
    curr = sg.get('custom_msg', 'NONE')
    if curr == 'NONE': curr = ""
    client.views_update(view_id=body['view']['id'], view={
        "type": "modal", "callback_id": "save_sg_msg", "title": {"type": "plain_text", "text": "Edit Message"},
        "submit": {"type": "plain_text", "text": "Save"},
        "private_metadata": sg_id,
        "blocks": [
            {"type": "section", "text": {"type": "mrkdwn", "text": "Enter custom message. Leave empty for Global."}},
            {"type": "input", "block_id": "msg", "label": {"type": "plain_text", "text": "Message"}, "optional": True,
             "element": {"type": "plain_text_input", "multiline": True, "initial_value": curr, "action_id": "i"}},
            {"type": "actions", "elements": [
                {"type": "button", "text": {"type": "plain_text", "text": "Cancel"}, "action_id": "cancel_edit_msg",
                 "value": sg_id}]}
        ]
    })


@app.view("save_sg_msg")
def view_save_sg_msg(ack, view):
    sg_id = view['private_metadata']
    val = view['state']['values']['msg']['i']['value']
    update_subgroup(sg_id, {'custom_msg': val if val else 'NONE'})
    ack(response_action="update",
        view={"type": "modal", "callback_id": "sg_detail", "title": {"type": "plain_text", "text": "Manage Group"},
              "private_metadata": sg_id, "blocks": build_sg_detail_menu(sg_id)})


# --- EDIT DAYS ---
@app.action("sg_edit_days")
def act_sg_edit_days(ack, body, client):
    ack()
    sg_id = body['actions'][0]['value']
    sg = get_subgroup_by_id(sg_id)
    opts = []
    for d in DAY_ORDER:
        opts.append({"text": {"type": "plain_text", "text": d}, "value": d})

    initials = [o for o in opts if o['value'] in get_active_days(sg)]

    client.views_update(view_id=body['view']['id'], view={
        "type": "modal", "callback_id": "save_sg_days", "title": {"type": "plain_text", "text": "Edit Days"},
        "submit": {"type": "plain_text", "text": "Save"},
        "private_metadata": sg_id,
        "blocks": [
            {"type": "section", "text": {"type": "mrkdwn", "text": "Select attendance days for this group."}},
            {"type": "actions", "elements": [
                {"type": "button", "text": {"type": "plain_text", "text": "Reset to Global"},
                 "action_id": "reset_days_global", "value": sg_id}]},
            {"type": "input", "block_id": "days", "label": {"type": "plain_text", "text": "Days"},
             "element": {"type": "checkboxes", "options": opts, "initial_options": initials, "action_id": "i"}},
            {"type": "actions", "elements": [
                {"type": "button", "text": {"type": "plain_text", "text": "Cancel"}, "action_id": "cancel_edit_msg",
                 "value": sg_id}]}
        ]
    })


@app.action("reset_days_global")
def act_reset_days(ack, body, client):
    sg_id = body['actions'][0]['value']
    update_subgroup(sg_id, {'days_cfg': 'GLOBAL'})
    ack()
    client.views_update(view_id=body['view']['id'], view={"type": "modal", "callback_id": "sg_detail",
                                                          "title": {"type": "plain_text", "text": "Manage Group"},
                                                          "private_metadata": sg_id,
                                                          "blocks": build_sg_detail_menu(sg_id)})


@app.view("save_sg_days")
def view_save_sg_days(ack, view):
    sg_id = view['private_metadata']
    sel_opts = view['state']['values']['days']['i']['selected_options']
    vals = [o['value'] for o in sel_opts]
    update_subgroup(sg_id, {'days_cfg': json.dumps(vals)})
    ack(response_action="update",
        view={"type": "modal", "callback_id": "sg_detail", "title": {"type": "plain_text", "text": "Manage Group"},
              "private_metadata": sg_id, "blocks": build_sg_detail_menu(sg_id)})


@app.action("cancel_edit_msg")
def act_cancel_edit(ack, body, client):
    ack()
    sg_id = body['actions'][0]['value']
    refresh_sg_detail(client, body['view']['id'], sg_id)


@app.action("del_sg")
def act_del(ack, body, client):
    delete_subgroup(body['actions'][0]['value'])
    act_list(ack, body, client)


@app.action("add_sg_btn")
def act_add(ack, body, client):
    ack()
    client.views_push(trigger_id=body["trigger_id"], view={
        "type": "modal", "callback_id": "save_sg", "title": {"type": "plain_text", "text": "New"},
        "submit": {"type": "plain_text", "text": "Save"},
        "blocks": [
            {"type": "input", "block_id": "name", "label": {"type": "plain_text", "text": "Name"},
             "element": {"type": "plain_text_input", "action_id": "i"}},
            {"type": "input", "block_id": "ch", "label": {"type": "plain_text", "text": "Channel"},
             "element": {"type": "channels_select", "action_id": "i"}},
            {"type": "input", "block_id": "vp", "label": {"type": "plain_text", "text": "VP"},
             "element": {"type": "users_select", "action_id": "i"}}
        ]
    })


@app.view("save_sg")
def view_save_sg(ack, view):
    ack()
    v = view['state']['values']
    import uuid
    add_subgroup(str(uuid.uuid4()), v['name']['i']['value'], v['ch']['i']['selected_channel'],
                 v['vp']['i']['selected_user'])


# --- HOLIDAYS / SETTINGS ---
@app.action("open_settings")
def act_settings(ack, body, client):
    ack()
    curr_day = get_config("post_day", DEFAULT_POST_DAY)
    curr_msg = get_config("msg_template", DEFAULT_MSG_TEMPLATE)

    saved_global = get_config("global_days", "NONE")

    day_opts = [{"text": {"type": "plain_text", "text": d}, "value": d} for d in DAY_ORDER]
    initial_post_day = next((o for o in day_opts if o['value'] == curr_day), day_opts[5])

    initial_att_days = []
    if saved_global != "NONE":
        saved_list = json.loads(saved_global)
        initial_att_days = [o for o in day_opts if o['value'] in saved_list]
    else:
        initial_att_days = [o for o in day_opts if o['value'] in FALLBACK_DAYS]

    client.views_push(trigger_id=body["trigger_id"], view={
        "type": "modal", "callback_id": "save_settings", "title": {"type": "plain_text", "text": "Settings"},
        "submit": {"type": "plain_text", "text": "Save"},
        "blocks": [
            {"type": "input", "block_id": "day", "label": {"type": "plain_text", "text": "Auto-Post Schedule Day"},
             "element": {"type": "static_select", "options": day_opts, "initial_option": initial_post_day,
                         "action_id": "i"}},
            {"type": "input", "block_id": "att_days", "label": {"type": "plain_text", "text": "Global Attendance Days"},
             "element": {"type": "checkboxes", "options": day_opts, "initial_options": initial_att_days,
                         "action_id": "i"}},
            {"type": "input", "block_id": "msg", "label": {"type": "plain_text", "text": "Global Message Template"},
             "element": {"type": "plain_text_input", "multiline": True, "initial_value": curr_msg, "action_id": "i"}},
            {"type": "divider"},
            {"type": "actions", "elements": [
                {"type": "button", "text": {"type": "plain_text", "text": "♻️ Reset Global Defaults"},
                 "action_id": "reset_defaults", "style": "danger"}]}
        ]
    })


@app.view("save_settings")
def view_save_sets(ack, view):
    ack()
    v = view['state']['values']
    set_config("post_day", v['day']['i']['selected_option']['value'])
    set_config("msg_template", v['msg']['i']['value'])
    sel_days = v['att_days']['i']['selected_options']
    day_vals = [o['value'] for o in sel_days]
    set_config("global_days", json.dumps(day_vals))


@app.action("reset_defaults")
def act_reset_defaults(ack, body, client):
    ack()
    set_config("post_day", DEFAULT_POST_DAY)
    set_config("msg_template", DEFAULT_MSG_TEMPLATE)
    set_config("global_days", "NONE")

    client.views_update(view_id=body['view']['id'], view={
        "type": "modal", "title": {"type": "plain_text", "text": "Reset Complete"},
        "blocks": [
            {"type": "section",
             "text": {"type": "mrkdwn", "text": "✅ Global settings have been reset to default values."}},
            {"type": "actions", "elements": [{"type": "button", "text": {"type": "plain_text", "text": "Back to Main"},
                                              "action_id": "back_to_main"}]}
        ]
    })


@app.action("back_to_main")
def act_back_main(ack, body, client):
    ack()
    client.views_update(view_id=body['view']['id'],
                        view={"type": "modal", "callback_id": "main", "title": {"type": "plain_text", "text": "Jeff"},
                              "blocks": build_main_menu()})


@app.action("open_skips")
def act_skips(ack, body, client):
    ack()
    client.views_push(trigger_id=body["trigger_id"], view={
        "type": "modal", "callback_id": "add_skip", "title": {"type": "plain_text", "text": "Holidays"},
        "blocks": build_holiday_menu()
    })


def refresh_holiday_menu(client, view_id):
    client.views_update(view_id=view_id, view={
        "type": "modal", "callback_id": "add_skip", "title": {"type": "plain_text", "text": "Holidays"},
        "blocks": build_holiday_menu()
    })


@app.action("remove_holiday_range")
def act_remove_holiday(ack, body, client):
    ack()
    val = body['actions'][0]['value']
    s_str, e_str = val.split("|")
    start = datetime.datetime.strptime(s_str, "%Y-%m-%d")
    end = datetime.datetime.strptime(e_str, "%Y-%m-%d")

    skips = json.loads(get_config("skip_dates", "[]"))

    curr = start
    while curr <= end:
        ds = curr.strftime("%Y-%m-%d")
        if ds in skips: skips.remove(ds)
        curr += datetime.timedelta(days=1)

    set_config("skip_dates", json.dumps(skips))
    refresh_holiday_menu(client, body['view']['id'])


@app.action("toggle_date_val")
def act_toggle_date(ack, body, client):
    ack()
    date_val = body['actions'][0]['selected_date']
    skips = json.loads(get_config("skip_dates", "[]"))
    if date_val in skips:
        skips.remove(date_val)
    else:
        skips.append(date_val)
    set_config("skip_dates", json.dumps(skips))
    refresh_holiday_menu(client, body['view']['id'])


@app.action("clear_all_holidays")
def act_clear_all(ack, body, client):
    ack()
    set_config("skip_dates", "[]")
    refresh_holiday_menu(client, body['view']['id'])


@app.action("open_range_picker")
def act_range(ack, body, client):
    ack()
    # Pushing new view (Stack 3)
    client.views_push(trigger_id=body["trigger_id"], view={
        "type": "modal", "callback_id": "save_range", "title": {"type": "plain_text", "text": "Add Range"},
        "submit": {"type": "plain_text", "text": "Add"},
        "blocks": [
            {"type": "input", "block_id": "s", "label": {"type": "plain_text", "text": "Start Date"},
             "element": {"type": "datepicker", "action_id": "i"}},
            {"type": "input", "block_id": "e", "label": {"type": "plain_text", "text": "End Date"},
             "element": {"type": "datepicker", "action_id": "i"}}
        ]
    })


@app.view("save_range")
def view_save_range(ack, view):
    s = view['state']['values']['s']['i']['selected_date']
    e = view['state']['values']['e']['i']['selected_date']
    if not s or not e or s > e:
        ack(response_action='errors', errors={'e': 'Choose an end date on or after the start date.'})
        return

    start = datetime.datetime.strptime(s, "%Y-%m-%d")
    end = datetime.datetime.strptime(e, "%Y-%m-%d")

    skips = json.loads(get_config("skip_dates", "[]"))
    curr = start
    while curr <= end:
        ds = curr.strftime("%Y-%m-%d")
        if ds not in skips: skips.append(ds)
        curr += datetime.timedelta(days=1)

    set_config("skip_dates", json.dumps(skips))

    # Return to Stack 2 (Holidays List)
    ack(response_action="update", view={
        "type": "modal", "callback_id": "add_skip", "title": {"type": "plain_text", "text": "Holidays"},
        "blocks": build_holiday_menu()
    })


def worker(event, context):
    client = WebClient(token=SLACK_BOT_TOKEN)
    kind = event['kind']
    if kind == 'reaction':
        process_reaction(event['event'], event['event_id'], client)
        return
    if kind == 'test_conn':
        try:
            get_workbook().worksheets()
            result = 'Google Sheets connection successful.'
        except Exception as error:
            logger.error('Google Sheets connection failed: %s', type(error).__name__)
            result = 'Google Sheets connection failed. Check the configured secret and spreadsheet access.'
    elif kind in ('force_post', 'sg_force_post'):
        result = send_schedule_post(client, force=True,
                                    target_sg_id=event['subgroup_id'] if kind == 'sg_force_post' else None,
                                    job_id=event['job_id'])
    else:
        raise ValueError('Unknown worker operation')
    back = {'type': 'button', 'text': {'type': 'plain_text', 'text': 'Back to Main'}, 'action_id': 'back_to_main'}
    if kind == 'sg_force_post':
        back.update(text={'type': 'plain_text', 'text': 'Back to Group'},
                    action_id='cancel_edit_msg', value=event['subgroup_id'])
    kwargs = {'view_id': event['view_id'], 'view': {
        'type': 'modal', 'title': {'type': 'plain_text', 'text': 'Result'},
        'blocks': [{'type': 'section', 'text': {'type': 'plain_text', 'text': result}},
                   {'type': 'actions', 'elements': [back]}],
    }}
    if event.get('view_hash'):
        kwargs['hash'] = event['view_hash']
    client.views_update(**kwargs)

# --- LAMBDA HANDLERS ---
def handler(event, context):
    return handler_wrapper.handle(event, context)


def scheduled_manager(event, context):
    client = WebClient(token=SLACK_BOT_TOKEN)
    result = send_schedule_post(client, force=False)
    print(f"Daily Check Result: {result}")
