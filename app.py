try:
    import unzip_requirements
except ImportError:
    pass

import os
import logging
import json
import datetime
import re
import boto3
from boto3.dynamodb.conditions import Key
from slack_bolt import App
from slack_bolt.adapter.aws_lambda import SlackRequestHandler
from slack_sdk import WebClient
import gspread
from oauth2client.service_account import ServiceAccountCredentials

# --- SETUP ---
logger = logging.getLogger()
logger.setLevel(logging.INFO)

SLACK_BOT_TOKEN = os.environ.get("SLACK_BOT_TOKEN")
SLACK_SIGNING_SECRET = os.environ.get("SLACK_SIGNING_SECRET")
TABLE_NAME = os.environ.get("DYNAMODB_TABLE")
GOOGLE_SHEET_NAME = os.environ.get("GOOGLE_SHEET_NAME")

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
    try:
        resp = table.query(KeyConditionExpression=Key('pk').eq('CONFIG') & Key('sk').eq(key))
        return resp['Items'][0]['value'] if resp['Items'] else default
    except Exception as e:
        logger.error(f"DB Read Error: {e}")
        return default


def set_config(key, value):
    table.put_item(Item={'pk': 'CONFIG', 'sk': key, 'value': str(value)})


def add_subgroup(id, name, channel, vp):
    table.put_item(Item={
        'pk': 'SUBGROUP', 'sk': id, 'name': name, 'channel': channel, 'vp': vp,
        'active': 'true', 'skip_next': 'false', 'custom_msg': 'NONE',
        'days_cfg': 'GLOBAL', 'ping': 'false'
    })


def get_subgroups():
    resp = table.query(KeyConditionExpression=Key('pk').eq('SUBGROUP'))
    return resp['Items']


def get_subgroup_by_id(sk):
    resp = table.query(KeyConditionExpression=Key('pk').eq('SUBGROUP') & Key('sk').eq(sk))
    return resp['Items'][0] if resp['Items'] else None


def update_subgroup(sk, updates):
    try:
        item = get_subgroup_by_id(sk)
        if not item: return
        item.update(updates)
        table.put_item(Item=item)
    except Exception as e:
        logger.error(f"Update SG Error: {e}")


def delete_subgroup(sk):
    table.delete_item(Key={'pk': 'SUBGROUP', 'sk': sk})


def save_message_ref(ts, channel, subgroup_id, week_start):
    ts_str = str(ts).strip()
    try:
        expire_ts = int((datetime.datetime.now() + datetime.timedelta(days=14)).timestamp())
        table.put_item(Item={
            'pk': 'MSG', 'sk': ts_str, 'channel': str(channel).strip(),
            'subgroup_id': str(subgroup_id).strip(), 'week_start': str(week_start), 'expire': expire_ts
        })
        return True
    except Exception as e:
        logger.error(f"DB Write Error: {e}")
        return False


def get_message_ref(ts):
    ts_str = str(ts).strip()
    resp = table.query(KeyConditionExpression=Key('pk').eq('MSG') & Key('sk').eq(ts_str))
    return resp['Items'][0] if resp.get('Items') else None


# --- GOOGLE SHEETS LAYER ---
def update_sheet(user, uid, day, sg_name, action):
    if not os.path.exists("service_account.json"): return
    try:
        scope = ['https://spreadsheets.google.com/feeds', 'https://www.googleapis.com/auth/drive']
        creds = ServiceAccountCredentials.from_json_keyfile_name("service_account.json", scope)
        client = gspread.authorize(creds)
        wb = client.open(GOOGLE_SHEET_NAME)
        safe_name = re.sub(r'[\\/*?:\[\]]', '_', str(sg_name))[:100]

        try:
            sheet = wb.worksheet(safe_name)
        except gspread.WorksheetNotFound:
            sheet = wb.add_worksheet(title=safe_name, rows="1000", cols="10")
            sheet.append_row(["Timestamp", "Action", "Day", "User"])

        timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        sheet.append_row([timestamp, action.upper(), day, f"{user} ({uid})"])
    except Exception as e:
        if "200" in str(e): return
        logger.error(f"Sheet Error: {e}")


# --- BUSINESS LOGIC ---

def get_active_days(sg_item=None):
    days = []
    if sg_item and sg_item.get('days_cfg', 'GLOBAL') != 'GLOBAL':
        days = json.loads(sg_item['days_cfg'])
    elif get_config("global_days", "NONE") != "NONE":
        days = json.loads(get_config("global_days"))
    else:
        days = FALLBACK_DAYS

    days.sort(key=lambda d: DAY_ORDER.index(d) if d in DAY_ORDER else 99)
    return days


def get_next_week_start():
    today = datetime.date.today()
    days_ahead = 7 - today.weekday()
    if days_ahead <= 0: days_ahead += 7
    return today + datetime.timedelta(days=days_ahead)


def send_schedule_post(client, force=False, target_sg_id=None):
    if not force and not target_sg_id:
        if get_config("build_season_active", "false") != "true":
            return "Skipped (Inactive)"

        today_str = datetime.date.today().strftime("%Y-%m-%d")
        skip_list = json.loads(get_config("skip_dates", "[]"))
        if today_str in skip_list:
            return "Skipped (Holiday)"

        target_day = get_config("post_day", DEFAULT_POST_DAY)
        if datetime.datetime.now().strftime("%A") != target_day:
            return f"Skipped (Not {target_day})"

    sgs = get_subgroups()
    if target_sg_id:
        sgs = [sg for sg in sgs if sg['sk'] == target_sg_id]

    if not sgs: return "No Subgroups"

    next_monday = get_next_week_start()
    start_str = next_monday.strftime("%Y-%m-%d")
    global_template = get_config("msg_template", DEFAULT_MSG_TEMPLATE)

    count = 0
    for sg in sgs:
        if not force:
            if sg.get('active', 'true') != 'true': continue
            if sg.get('skip_next', 'false') == 'true':
                update_subgroup(sg['sk'], {'skip_next': 'false'})
                continue

        custom = sg.get('custom_msg', 'NONE')
        template = custom if custom != 'NONE' else global_template
        msg_text = template.replace("{date}", start_str)

        if sg.get('ping', 'false') == 'true':
            msg_text = f"<!channel> {msg_text}"

        try:
            resp = client.chat_postMessage(channel=sg['channel'], text=msg_text)
            save_message_ref(resp['ts'], sg['channel'], sg['sk'], start_str)

            active_days = get_active_days(sg)
            for day in active_days:
                emo = EMOJI_MAP.get(day)
                if emo:
                    try:
                        client.reactions_add(channel=sg['channel'], timestamp=resp['ts'], name=emo)
                    except:
                        pass
            count += 1
        except Exception as e:
            logger.error(f"Post failed for {sg.get('name')}: {e}")

    return f"Posted to {count} subgroups"


# --- EVENT HANDLERS ---
@app.event("reaction_added")
def handle_reaction_added(event, client):
    user_id = event['user']
    try:
        if user_id == client.auth_test()['user_id']: return
    except:
        pass
    if event['reaction'] == 'white_check_mark': return
    msg_ref = get_message_ref(event['item']['ts'])
    if not msg_ref: return
    sg = get_subgroup_by_id(msg_ref['subgroup_id'])
    if not sg: return
    day_name = next((d for d, e in EMOJI_MAP.items() if e == event['reaction']), None)
    if day_name:
        u_info = client.users_info(user=user_id)
        update_sheet(u_info['user']['real_name'], user_id, f"{msg_ref['week_start']} ({day_name})", sg['name'],
                     "signup")


@app.event("reaction_removed")
def handle_reaction_removed(event, client):
    user_id = event['user']
    try:
        if user_id == client.auth_test()['user_id']: return
    except:
        pass
    msg_ref = get_message_ref(event['item']['ts'])
    if not msg_ref: return
    sg = get_subgroup_by_id(msg_ref['subgroup_id'])
    if not sg: return
    day_name = next((d for d, e in EMOJI_MAP.items() if e == event['reaction']), None)
    if not day_name: return

    week_start = datetime.datetime.strptime(msg_ref['week_start'], "%Y-%m-%d").date()
    days_offset = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"].index(day_name)
    shift_date = week_start + datetime.timedelta(days=days_offset)

    def_time = "10:00" if day_name in ["Saturday", "Sunday"] else "17:00"
    h, m = map(int, def_time.split(":"))
    shift_start = datetime.datetime.combine(shift_date, datetime.time(h, m))
    u_info = client.users_info(user=user_id)
    u_name = u_info['user']['real_name']

    update_sheet(u_name, user_id, f"{shift_date} ({day_name})", sg['name'], "cancel")

    if (shift_start - datetime.datetime.now()) < datetime.timedelta(hours=24):
        if sg.get('vp'):
            alert = f":warning: *Attendance Alert*\n*{u_name}* removed their signup for *{day_name}* ({shift_date}) less than 24h before start."
            try:
                client.chat_postMessage(channel=sg['vp'], text=alert)
            except:
                pass


# --- UI LOGIC ---

def consolidate_dates(dates):
    if not dates: return []
    try:
        sorted_dates = sorted([datetime.datetime.strptime(d, "%Y-%m-%d") for d in dates])
    except:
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
    except:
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


@app.action("force_post")
def act_force(ack, body, client):
    ack()
    result = send_schedule_post(client, force=True)
    client.views_push(trigger_id=body["trigger_id"],
                      view={"type": "modal", "title": {"type": "plain_text", "text": "Result"}, "blocks": [
                          {"type": "section",
                           "text": {"type": "mrkdwn", "text": f"✅ *Action Completed*\nResult: {result}"}}]})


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
    curr = get_subgroup_by_id(sg_id).get('active', 'true')
    update_subgroup(sg_id, {'active': 'false' if curr == 'true' else 'true'})
    refresh_sg_detail(client, body['view']['id'], sg_id)


@app.action("sg_toggle_ping")
def act_sg_toggle_ping(ack, body, client):
    ack()
    sg_id = body['actions'][0]['value']
    curr = get_subgroup_by_id(sg_id).get('ping', 'false')
    update_subgroup(sg_id, {'ping': 'false' if curr == 'true' else 'true'})
    refresh_sg_detail(client, body['view']['id'], sg_id)


@app.action("sg_toggle_skip")
def act_sg_toggle_skip(ack, body, client):
    ack()
    sg_id = body['actions'][0]['value']
    curr = get_subgroup_by_id(sg_id).get('skip_next', 'false')
    update_subgroup(sg_id, {'skip_next': 'false' if curr == 'true' else 'true'})
    refresh_sg_detail(client, body['view']['id'], sg_id)


@app.action("sg_force_post")
def act_sg_force(ack, body, client):
    ack()
    sg_id = body['actions'][0]['value']
    result = send_schedule_post(client, force=True, target_sg_id=sg_id)
    client.views_update(view_id=body['view']['id'],
                        view={"type": "modal", "title": {"type": "plain_text", "text": "Result"}, "blocks": [
                            {"type": "section",
                             "text": {"type": "mrkdwn", "text": f"✅ *Action Completed*\nResult: {result}"}}]})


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
    curr = sg.get('days_cfg', 'GLOBAL')

    opts = []
    for d in DAY_ORDER:
        opts.append({"text": {"type": "plain_text", "text": d}, "value": d})

    initials = []
    if curr != 'GLOBAL':
        saved_list = json.loads(curr)
        initials = [o for o in opts if o['value'] in saved_list]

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
    ack()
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

    global_days = get_active_days()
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
    if not s or not e:
        ack()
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


@app.action("test_conn")
def act_test(ack, body, client):
    ack()
    msg = "✅ Connection Successful" if os.path.exists("service_account.json") else "❌ Missing JSON Key"
    client.views_push(trigger_id=body["trigger_id"],
                      view={"type": "modal", "title": {"type": "plain_text", "text": "Test"},
                            "blocks": [{"type": "section", "text": {"type": "plain_text", "text": msg}}]})


# --- LAMBDA HANDLERS ---
def handler(event, context):
    return handler_wrapper.handle(event, context)


def scheduled_manager(event, context):
    client = WebClient(token=SLACK_BOT_TOKEN)
    result = send_schedule_post(client, force=False)
    print(f"Daily Check Result: {result}")