"""독립형 디스코드 서버 로그 봇. Python 3.10+, discord.py 2.5+.
일반 메시지 전송은 보고하지 않음. 서버 내 열람 가능한 메시지만 7일간 원문 복구용으로 보관.
개인 DM 수집 및 웹후크 사용 없음. 로그 전송 대기열은 완료 전까지 보존.
"""
import asyncio
import json
import logging
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
import discord
from discord.ext import commands, tasks
from dotenv import load_dotenv

load_dotenv()
GUILD_ID = 1510681614919794868
DATA_DIR = os.getenv('DATA_DIR', './data')
KST = timezone(timedelta(hours=9))
intents = discord.Intents.default()
intents.members = True
intents.message_content = True
intents.voice_states = True
intents.moderation = True
bot = commands.Bot(command_prefix=commands.when_mentioned, intents=intents, help_command=None, max_messages=1500)
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s: %(message)s')

# 이 봇은 명령어 없이 서버 이벤트만 수신한다.
@bot.event
async def on_message(message):
    pass  # 기본 prefix 명령어 처리도 하지 않음; 아래 리스너에서 원문만 저장

def _snapshot_message(message):
    return {
        'id': str(message.id), 'channel_id': str(message.channel.id),
        'channel_name': getattr(message.channel, 'name', '?'),
        'author_id': str(message.author.id), 'author': str(message.author),
        'author_bot': message.author.bot,
        'webhook_id': str(message.webhook_id) if getattr(message, 'webhook_id', None) else None,
        'created_at': message.created_at.isoformat(), 'content': message.content,
        'embeds': [e.to_dict() for e in message.embeds],
        'attachments': [{'name': a.filename, 'size': a.size, 'id': str(a.id)} for a in message.attachments],
        'components': [c.to_dict() for c in getattr(message, 'components', []) if hasattr(c, 'to_dict')],
        'stickers': [{'name': st.name, 'id': str(st.id)} for st in getattr(message, 'stickers', [])],
    }

def _component_text(value):
    if isinstance(value, list):
        return [t for item in value for t in _component_text(item)]
    if not isinstance(value, dict):
        return []
    out = [value[k] for k in ('content', 'label', 'description') if isinstance(value.get(k), str) and value[k]]
    for k in ('components', 'accessory', 'items'):
        out.extend(_component_text(value.get(k)))
    return out

def _audit_actor(entry):
    user = getattr(entry, 'user', None)
    uid = getattr(entry, 'user_id', None) or getattr(user, 'id', None)
    if uid is None:
        return None, '실행자 정보 없음'
    member = entry.guild.get_member(uid)
    user = member or user or bot.get_user(uid)
    name = getattr(user, 'name', None) or '이름 미확보'
    display = getattr(user, 'display_name', name)
    label = f'{display} ({name})' if display != name else name
    return uid, f'{label} (유저 ID: {uid})'

PERMISSION_NAMES = {
    'administrator':'관리자', 'manage_guild':'서버 관리', 'manage_channels':'채널 관리',
    'manage_roles':'역할 관리', 'manage_messages':'메시지 관리', 'view_audit_log':'감사 로그 보기',
    'view_channel':'채널 보기', 'read_messages':'채널 보기', 'read_message_history':'메시지 기록 보기',
    'send_messages':'메시지 보내기', 'kick_members':'멤버 추방', 'ban_members':'멤버 차단',
    'moderate_members':'멤버 타임아웃', 'manage_webhooks':'웹후크 관리', 'mention_everyone':'전체 멘션',
    'connect':'음성 연결', 'speak':'말하기', 'attach_files':'파일 첨부', 'embed_links':'링크 임베드',
    'manage_threads':'스레드 관리', 'create_public_threads':'공개 스레드 생성',
    'create_private_threads':'비공개 스레드 생성', 'send_messages_in_threads':'스레드 메시지 전송',
    'add_reactions':'반응 추가', 'create_instant_invite':'초대 만들기', 'change_nickname':'닉네임 변경',
    'manage_nicknames':'닉네임 관리', 'mute_members':'멤버 음소거', 'deafen_members':'멤버 듣기 차단',
    'move_members':'멤버 이동', 'use_application_commands':'앱 명령어 사용',
}

# ============================================================
# 독립형 서버 활동 로그 (Dyno 대체)
# ============================================================
from collections import OrderedDict as _al_OrderedDict

ACTIVITY_LOG_CHANNEL_ID = 1577598281801007145
ACTIVITY_NEWBIE_ROLE_ID = 1551912492991643730  # 봇의 자동 변경도 기록할 뉴비 역할
ACTIVITY_LOG_RETENTION_DAYS = 7  # 삭제/수정 전 원문 복구용 내부 스냅샷만
_al_db = None
_al_cache = _al_OrderedDict()
_al_dirty = {}
_al_audits = _al_OrderedDict()
_al_last_audit_fetch = 0.0
_al_timeouts = {}
_al_retry_at = 0.0
_al_failures = 0
_al_last_cleanup = 0.0
_al_log = logging.getLogger('server.activity')
_al_colors = {'delete': 0xED4245, 'add': 0x57F287, 'edit': 0xFEE75C,
              'voice': 0x5865F2, 'member': 0x3498DB, 'moderation': 0xE67E22}


def _al_now():
    return datetime.now(timezone.utc)


def _al_date(value):
    if value is None:
        return '없음'
    if isinstance(value, (int, float)):
        value = datetime.fromtimestamp(value, timezone.utc)
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace('Z', '+00:00'))
        except ValueError:
            return value
    return value.astimezone(KST).strftime('%Y-%m-%d %H:%M:%S KST')


def _al_label(obj, kind='유저'):
    if obj is None:
        return '없음'
    name = getattr(obj, 'display_name', None) or getattr(obj, 'name', None) or '이름 미확보'
    prefix = '#' if kind == '채널' else ''
    ident = getattr(obj, 'id', None)
    return f'{prefix}{name} ({kind} ID: {ident})' if ident is not None else str(name)


def _al_channel(guild, cid):
    channel = guild.get_channel_or_thread(cid) if guild else None
    return _al_label(channel, '채널') if channel else f'채널 ID: {cid} (이름 미확보)'


def _al_scope(guild, channel=None):
    return guild is not None and guild.id == GUILD_ID and not isinstance(channel, discord.Thread)


def _al_payload_scope(payload):
    guild = bot.get_guild(payload.guild_id) if payload.guild_id else None
    channel = guild.get_channel_or_thread(payload.channel_id) if guild else None
    return guild if _al_scope(guild, channel) else None


def _al_open():
    global _al_db
    if _al_db is None:
        path = Path(DATA_DIR) / 'server_activity.sqlite3'
        path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(str(path))
        db.execute('PRAGMA journal_mode=WAL')
        db.execute('PRAGMA synchronous=FULL')
        db.execute('CREATE TABLE IF NOT EXISTS snapshots (id TEXT PRIMARY KEY, stamp REAL NOT NULL, body TEXT NOT NULL)')
        db.execute('CREATE INDEX IF NOT EXISTS activity_snapshot_stamp ON snapshots(stamp)')
        # 본 봇의 로그 메시지 ID만 별도로 보존한다 (원문 및 개인정보 없음).
        db.execute('CREATE TABLE IF NOT EXISTS own_log_messages (id TEXT PRIMARY KEY)')
        db.execute('CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY AUTOINCREMENT, stamp REAL NOT NULL, body TEXT NOT NULL, part INTEGER NOT NULL DEFAULT 0)')
        db.commit()
        _al_db = db
    return _al_db


def _al_json(value):
    return json.dumps(value, ensure_ascii=False, default=str, separators=(',', ':'))


def _al_snapshot(message):
    snap = _snapshot_message(message)
    edited = getattr(message, 'edited_at', None)
    snap['edited_at'] = edited.isoformat() if edited else None
    return snap


def _al_remember(snap):
    mid = str(snap['id'])
    _al_cache[mid] = snap
    _al_cache.move_to_end(mid)
    _al_dirty[mid] = (mid, _al_now().timestamp(), _al_json(snap))
    while len(_al_cache) > 4000:
        _al_cache.popitem(last=False)
    # 메시지 원문은 이벤트마다 WAL에 저장: 재시작 직전 데이터 손실 가능성 최소화.
    _al_flush()


def _al_flush():
    if not _al_dirty:
        return
    db = _al_open()
    with db:
        db.executemany('INSERT OR REPLACE INTO snapshots VALUES (?,?,?)', list(_al_dirty.values()))
    _al_dirty.clear()


def _al_saved(mid, cached=None):
    key = str(mid)
    if key in _al_cache:
        snap = _al_cache[key]
        stamp = snap.get('edited_at') or snap.get('created_at')
        try:
            if stamp and datetime.fromisoformat(stamp.replace('Z','+00:00')).timestamp() < _al_now().timestamp() - ACTIVITY_LOG_RETENTION_DAYS*86400:
                _al_cache.pop(key, None)
            else:
                return snap
        except (ValueError, TypeError):
            return snap
    row = _al_open().execute('SELECT body FROM snapshots WHERE id=? AND stamp>=?', (key, _al_now().timestamp()-ACTIVITY_LOG_RETENTION_DAYS*86400)).fetchone()
    if row:
        return json.loads(row[0])
    if cached is not None and (cached.edited_at or cached.created_at) >= _al_now()-timedelta(days=ACTIVITY_LOG_RETENTION_DAYS):
        return _al_snapshot(cached)
    return None


def _al_emit(title, kind, lines, *, audit=None, when=None):
    now = (when or _al_now()).timestamp()
    event = {'title': title, 'kind': kind, 'lines': lines, 'audit': audit, 'stamp': now}
    db = _al_open()
    with db:
        db.execute('INSERT INTO outbox(stamp,body) VALUES (?,?)', (now, _al_json(event)))


def _al_audit_info(action, target=None, channel=None, author=None):
    return {'actions': [action] if isinstance(action, str) else list(action),
            'target': target, 'channel': channel, 'author': author}


def _al_actor_is_bot(guild, uid, fallback=None):
    if uid is None:
        return None
    if bot.user is not None and uid == bot.user.id:
        return True
    for obj in (guild.get_member(uid), fallback, bot.get_user(uid)):
        flag = getattr(obj, 'bot', None)
        if isinstance(flag, bool):
            return flag
    return None


def _al_audit_record(entry, live=False):
    action = entry.action.name
    if action not in {'message_delete','message_bulk_delete','channel_create','channel_update','channel_delete','overwrite_create','overwrite_update','overwrite_delete','role_create','role_update','role_delete','member_role_update','member_update','kick','ban','unban'}:
        return
    uid, label = _audit_actor(entry)
    target = getattr(entry.target, 'id', None)
    channel = getattr(getattr(entry.extra, 'channel', None), 'id', None)
    if action == 'message_bulk_delete':
        channel = target or channel
    stamp = entry.created_at.timestamp()
    count = int(getattr(entry.extra, 'count', 1) or 1)
    old = _al_audits.get(entry.id)
    # 집계 항목 갱신을 감지한 경우에만 수신 시각을 갱신. 과거 REST 기록은 신규 사건으로 간주하지 않음.
    if old and count == old['count']:
        if old.get('actor_bot') is None:
            old['actor_bot'] = _al_actor_is_bot(entry.guild, uid, getattr(entry, 'user', None))
        return
    if old and count < old['count']:
        return
    if old and count > old['count']:
        stamp = _al_now().timestamp()  # 집계 증가를 발견한 시각 (정확한 삭제 시각 아님)
    _al_audits[entry.id] = {'action': action, 'target': target, 'channel': channel,
        'actor': uid, 'actor_bot': _al_actor_is_bot(entry.guild, uid, getattr(entry, 'user', None)),
        'label': label, 'reason': entry.reason, 'stamp': stamp, 'count': count}
    _al_audits.move_to_end(entry.id)
    while len(_al_audits) > 2500:
        _al_audits.popitem(last=False)


@bot.listen('on_audit_log_entry_create')
async def _activity_audit(entry):
    if _al_scope(entry.guild) and not entry.action.name.startswith('thread_'):
        _al_audit_record(entry, live=True)


def _al_matching_audits(event):
    query = event.get('audit')
    if not query:
        return []
    match = []
    for record in _al_audits.values():
        if record['action'] not in query['actions'] or abs(record['stamp'] - event['stamp']) > 12:
            continue
        if query.get('target') is not None and query['target'] != record['target']:
            continue
        if query.get('channel') is not None and query['channel'] != record['channel']:
            continue
        if 'message_delete' in query['actions']:
            # 작성자가 없는 경우 다른 삭제자를 잘못 지목하지 않음.
            if query.get('author') is None or query['author'] != record['target']:
                continue
        if record['actor'] is not None:
            match.append(record)
    return match


def _al_is_automated(event):
    query = event.get('audit') or {}
    actions = set(query.get('actions', ()))
    # 뉴비 역할에 대한 변경만 자동화 제외 필터의 예외로 둔다.
    if actions == {'member_role_update'} and query.get('newbie_role_only') is True:
        return False
    if actions and actions <= {'role_create', 'role_update', 'role_delete'} and query.get('target') == ACTIVITY_NEWBIE_ROLE_ID:
        return False
    # 봇 후보가 섞인 관리 기록도 사람의 행동으로 단정하지 않고 제외한다.
    # 감사 로그 자체가 없는 일반 유저 삭제 등은 여전히 미확인으로 기록한다.
    return any(r.get('actor_bot') is True for r in _al_matching_audits(event))


def _al_attribution(event):
    query = event.get('audit')
    if not query:
        return []
    match = _al_matching_audits(event)
    actors = {r['actor'] for r in match}
    if len(actors) == 1:
        newest = max(match, key=lambda r: r['stamp'])
        result = [('삭제자 후보' if any(a.startswith('message_') for a in query['actions']) else '실행자 후보', newest['label'] + ' (감사 로그 대조)')]
        if newest.get('reason'):
            result.append(('감사 로그 사유', newest['reason']))
        return result
    if len(actors) > 1:
        return [('실행자', '여러 후보가 있어 특정할 수 없음: ' + ', '.join(sorted({r['label'] for r in match})))]
    return [('실행자', '자진 퇴장 여부 또는 추방·차단 실행자 미확인' if set(query['actions']) == {'kick','ban'} else '일치하는 감사 로그 없음 / 확인 불가')]


def _al_body(snap):
    if snap is None:
        return '삭제/수정 전에 확보된 원문 없음 (봇이 수신하지 못했거나 보관 기간이 지남)'
    lines = []
    if snap.get('content'):
        lines.append(str(snap['content']))
    for i, embed in enumerate(snap.get('embeds') or [], 1):
        info = []
        for k, title in [('title','제목'), ('description','본문'), ('url','링크')]:
            if embed.get(k): info.append(f'{title}: {embed[k]}')
        if (embed.get('author') or {}).get('name'):
            info.append('작성자 표시: ' + embed['author']['name'])
        for f in embed.get('fields') or []:
            info.append(f'{f.get("name", "항목")}: {f.get("value", "")}')
        if (embed.get('footer') or {}).get('text'):
            info.append('하단: ' + embed['footer']['text'])
        for k, label in [('image','이미지'), ('thumbnail','썸네일')]:
            if (embed.get(k) or {}).get('url'):
                info.append(label + ': ' + embed[k]['url'])
        lines.append(f'임베드 {i}\n' + ('\n'.join(info) or '(텍스트 없는 임베드)'))
    for a in snap.get('attachments') or []:
        lines.append(f'첨부파일: {a.get("name", "이름 미확보")} ({a.get("size", "?")}바이트, ID: {a.get("id", "?")})')
    for s in snap.get('stickers') or []:
        lines.append(f'스티커: {s.get("name", "이름 미확보")} (ID: {s.get("id", "?")})')
    for text in _component_text(snap.get('components') or []):
        lines.append('구성 요소: ' + text)
    return '\n'.join(lines) or '(텍스트·첨부 정보 없음 / 내용 미제공 가능)'


def _al_author(snap):
    if not snap or not snap.get('author_id'):
        return '작성자 미확보'
    kind = '웹후크' if snap.get('webhook_id') else '봇' if snap.get('author_bot') else '유저'
    return f'{snap.get("author", "이름 미확보")} ({kind} ID: {snap["author_id"]})'


def _al_bot_message(snap=None, cached=None):
    """작성자가 봇/웹후크인지 판별. 메시지 삭제 수행자와는 별개."""
    if cached is not None:
        if getattr(cached, 'webhook_id', None) or getattr(getattr(cached, 'author', None), 'bot', False):
            return True
    if snap and (snap.get('author_bot') or snap.get('webhook_id')):
        return True
    return False


def _al_queued_bot_message(event):
    """기존 대기열에 남아 있는 봇 메시지 삭제/수정 보고도 제외."""
    if event.get('title') not in ('🗑️ 메시지 삭제', '🗑️ 메시지 일괄 삭제', '✏️ 메시지 수정'):
        return False
    for key, value in event.get('lines', ()):
        if key == '작성자' and (' (봇 ID: ' in value or ' (웹후크 ID: ' in value):
            return True
        if key == '메시지 ID' and _al_bot_message(_al_saved(value)):
            return True
    return False


@bot.listen('on_message')
async def _activity_snapshot_only(message):
    # 전송 이벤트는 보고하지 않는다. 오직 삭제/수정 전 내용 확보용으로만 저장.
    if _al_scope(message.guild, message.channel) and not getattr(message.flags, 'ephemeral', False):
        _al_remember(_al_snapshot(message))
        if message.channel.id == ACTIVITY_LOG_CHANNEL_ID and bot.user is not None and message.author.id == bot.user.id and not message.webhook_id:
            db = _al_open()
            with db:
                db.execute('INSERT OR IGNORE INTO own_log_messages(id) VALUES (?)', (str(message.id),))


@bot.listen('on_raw_message_edit')
async def _activity_edit(payload):
    guild = _al_payload_scope(payload)
    if guild is None:
        return
    data = payload.data
    before = _al_saved(payload.message_id, payload.cached_message)
    after = dict(before or {'id': str(payload.message_id), 'channel_id': str(payload.channel_id), 'created_at': discord.utils.snowflake_time(payload.message_id).isoformat()})
    raw_author = data.get('author') or {}
    if raw_author:
        after.update(author_id=raw_author.get('id', after.get('author_id')), author=raw_author.get('global_name') or raw_author.get('username') or after.get('author'), author_bot=raw_author.get('bot', after.get('author_bot', False if raw_author.get('id') and 'username' in raw_author else None)))
    if 'webhook_id' in data:
        after['webhook_id'] = data['webhook_id']
    for key in ('content', 'embeds', 'components'):
        if key in data:
            after[key] = data[key]
    if 'attachments' in data:
        after['attachments'] = [{'name': a.get('filename'), 'size': a.get('size'), 'id': str(a.get('id'))} for a in data['attachments']]
    if 'sticker_items' in data:
        after['stickers'] = data['sticker_items']
    if 'edited_timestamp' in data:
        after['edited_at'] = data['edited_timestamp']
    _al_remember(after)
    # 봇/웹후크 수정은 보고하지 않는다. 작성자 정보가 불완전한 수정도 제외한다.
    if _al_bot_message(after, payload.cached_message) or after.get('author_bot') is not False:
        return
    # 자동 링크 미리보기 등 edited_timestamp 없는 갱신은 사용자의 메시지 수정으로 보고하지 않음.
    if not data.get('edited_timestamp') and (before is None or all(before.get(k) == after.get(k) for k in ('content', 'attachments', 'components', 'stickers'))):
        return
    keys = ('content', 'embeds', 'attachments', 'components', 'stickers')
    if before is not None:
        if all(before.get(k) == after.get(k) for k in keys):
            return
        if before.get('edited_at') and after.get('edited_at') and datetime.fromisoformat(before['edited_at'].replace('Z','+00:00')) == datetime.fromisoformat(after['edited_at'].replace('Z','+00:00')) and all(before.get(k) == after.get(k) for k in ('content','attachments','components','stickers')):
            return  # 기존 수정 시각을 반복한 자동 임베드 갱신
    _al_emit('✏️ 메시지 수정', 'edit', [('채널', _al_channel(guild, payload.channel_id)),
        ('작성자', _al_author(after)), ('메시지 ID', str(payload.message_id)),
        ('수정 전', _al_body(before)), ('수정 후', _al_body(after)),
        ('원본 메시지', f'https://discord.com/channels/{GUILD_ID}/{payload.channel_id}/{payload.message_id}')])


def _al_is_own_log(mid, snap=None, cached=None):
    """삭제 수행자가 아니라 삭제된 메시지의 작성자가 이 봇인지 확인."""
    own_id = getattr(bot.user, 'id', None)
    if own_id is None:
        return False
    if cached is not None and getattr(getattr(cached, 'author', None), 'id', None) == own_id:
        return True
    if snap and str(snap.get('author_id')) == str(own_id) and not snap.get('webhook_id'):
        return True
    return _al_open().execute('SELECT 1 FROM own_log_messages WHERE id=?', (str(mid),)).fetchone() is not None


def _al_queued_own_delete(event):
    # 이전 버전에서 대기 중인 자체 로그 삭제도 재전송하지 않는다.
    query = event.get('audit') or {}
    if not set(query.get('actions', ())) & {'message_delete', 'message_bulk_delete'}:
        return False
    own_id = getattr(bot.user, 'id', None)
    if own_id is not None and str(query.get('author')) == str(own_id):
        return True
    return any(_al_is_own_log(value) for key, value in event.get('lines', ()) if key == '메시지 ID')


def _al_delete(payload, ids, cached, bulk):
    guild = _al_payload_scope(payload)
    if guild is None:
        return
    when = _al_now()
    ids = sorted(ids)
    # 한 건도 샘플링하지 않는다. 대량 삭제도 각 메시지를 개별 원문과 함께 대기열에 저장.
    events = []
    for index, mid in enumerate(ids, 1):
        snap = _al_saved(mid, cached.get(mid))
        if _al_is_own_log(mid, snap, cached.get(mid)) or _al_bot_message(snap, cached.get(mid)):
            continue
        try:
            aid = int(snap['author_id']) if snap and snap.get('author_id') else None
        except (TypeError, ValueError):
            aid = None
        lines = [('채널', _al_channel(guild, payload.channel_id)), ('작성자', _al_author(snap)),
                 ('메시지 ID', str(mid)), ('작성 시각', _al_date(discord.utils.snowflake_time(mid))),
                 ('삭제된 내용', _al_body(snap))]
        if bulk:
            lines.insert(0, ('일괄 삭제', f'{index}/{len(ids)}번째 메시지'))
        title = '🗑️ 메시지 일괄 삭제' if bulk else '🗑️ 메시지 삭제'
        query = _al_audit_info('message_bulk_delete' if bulk else 'message_delete', channel=payload.channel_id, author=aid)
        events.append((when.timestamp(), _al_json({'title': title, 'kind':'delete', 'lines':lines, 'audit':query, 'stamp':when.timestamp()})))
    if not events:
        return
    db = _al_open()
    with db:
        db.executemany('INSERT INTO outbox(stamp,body) VALUES (?,?)', events)


@bot.listen('on_raw_message_delete')
async def _activity_delete(payload):
    _al_delete(payload, [payload.message_id], {payload.message_id: payload.cached_message}, False)


@bot.listen('on_raw_bulk_message_delete')
async def _activity_bulk_delete(payload):
    _al_delete(payload, payload.message_ids, {m.id:m for m in payload.cached_messages}, True)


def _al_perm_name(name):
    return PERMISSION_NAMES.get(name, {'use_external_emojis':'외부 이모지 사용', 'use_external_stickers':'외부 스티커 사용', 'stream':'영상 공유', 'use_voice_activation':'음성 감지 사용', 'priority_speaker':'우선 발언', 'view_guild_insights':'서버 인사이트 보기', 'manage_events':'이벤트 관리', 'create_events':'이벤트 생성', 'send_voice_messages':'음성 메시지 보내기', 'send_polls':'투표 보내기', 'use_soundboard':'사운드보드 사용', 'use_external_sounds':'외부 사운드 사용', 'use_external_apps':'외부 앱 사용', 'set_voice_channel_status':'음성 채널 상태 설정', 'use_embedded_activities':'활동 사용', 'request_to_speak':'발언 요청', 'manage_expressions':'표현 관리', 'manage_guild_expressions':'서버 표현 관리', 'create_expressions':'표현 만들기', 'create_guild_expressions':'서버 표현 만들기', 'view_creator_monetization_analytics':'수익 분석 보기', 'bypass_slowmode':'슬로우 모드 무시', 'pin_messages':'메시지 고정'}.get(name, f'기타 권한 ({name})'))


def _al_permission_changes(before, after):
    old = {k for k,v in before if v}
    new = {k for k,v in after if v}
    out = []
    if new-old: out.append('추가: ' + ', '.join(_al_perm_name(k) for k in sorted(new-old)))
    if old-new: out.append('제거: ' + ', '.join(_al_perm_name(k) for k in sorted(old-new)))
    return '\n'.join(out)


def _al_value(value):
    if value is None: return '없음'
    if isinstance(value, bool): return '켜짐' if value else '꺼짐'
    if hasattr(value, 'name'):
        return {'auto':'자동', 'full':'최고', 'latest_activity':'최근 활동', 'creation_date':'생성일', 'list_view':'목록', 'gallery_view':'갤러리', 'not_set':'미설정'}.get(str(value.name), str(value.name))
    return str(value) if value != '' else '(비어 있음)'


_al_channel_attrs = {'name':'이름', 'type':'채널 종류', 'topic':'주제', 'position':'정렬 위치',
    'category_id':'카테고리 ID', 'nsfw':'연령 제한', 'slowmode_delay':'슬로우 모드(초)',
    'bitrate':'음성 비트레이트', 'user_limit':'음성 인원 제한', 'rtc_region':'음성 서버 지역',
    'video_quality_mode':'영상 품질', 'default_auto_archive_duration':'기본 자동 보관(분)',
    'default_thread_slowmode_delay':'스레드 슬로우 모드(초)', 'default_sort_order':'기본 정렬 방식',
    'default_layout':'포럼 표시 방식', 'default_reaction_emoji':'기본 반응 이모지', 'flags':'채널 옵션'}


def _al_channel_value(ch, key):
    value = getattr(ch,key,None)
    if key == 'category_id':
        return _al_label(getattr(ch,'category',None),'채널') if value else '없음'
    if key == 'type':
        return {'text':'텍스트','voice':'음성','category':'카테고리','news':'공지','forum':'포럼','stage_voice':'스테이지','media':'미디어'}.get(getattr(value,'name',''),_al_value(value))
    if key == 'flags':
        return ', '.join(_al_perm_name(k) for k,v in value if v) if value is not None and hasattr(value,'__iter__') else '없음'
    return _al_value(value)


def _al_overwrites(ch):
    return {getattr(target,'id',None): (target, overwrite) for target,overwrite in ch.overwrites.items()}


def _al_overwrite_changes(before, after):
    old = _al_overwrites(before) if before else {}
    new = _al_overwrites(after) if after else {}
    lines = []
    for tid in sorted(set(old)|set(new)):
        a = old.get(tid); b = new.get(tid)
        target = (b or a)[0]
        ov1 = a[1] if a else discord.PermissionOverwrite()
        ov2 = b[1] if b else discord.PermissionOverwrite()
        changes = []
        for flag,x in ov1:
            y = getattr(ov2,flag)
            if x != y:
                values = {True:'허용',False:'거부',None:'상속'}
                changes.append(f'{_al_perm_name(flag)}: {values[x]} → {values[y]}')
        if changes or bool(a) != bool(b):
            kind = '역할' if isinstance(target,discord.Role) else '유저'
            lines.append((_al_label(target,kind), '\n'.join(changes) or ('개별 권한 추가' if b else '개별 권한 제거')))
    return lines


def _al_channel_settings(ch):
    return '\n'.join(f'{label}: {_al_channel_value(ch,k)}' for k,label in _al_channel_attrs.items() if hasattr(ch,k))


@bot.listen('on_guild_channel_create')
async def _activity_channel_create(ch):
    if _al_scope(ch.guild,ch):
        _al_emit('➕ 채널 생성','add',[('생성 채널',_al_label(ch,'채널')),('초기 설정',_al_channel_settings(ch))]+_al_overwrite_changes(None,ch),audit=_al_audit_info('channel_create',ch.id))


@bot.listen('on_guild_channel_delete')
async def _activity_channel_delete(ch):
    if _al_scope(ch.guild,ch):
        _al_emit('🗑️ 채널 삭제','delete',[('삭제 채널',_al_label(ch,'채널')),('삭제 전 설정',_al_channel_settings(ch))]+_al_overwrite_changes(ch,None),audit=_al_audit_info('channel_delete',ch.id))


@bot.listen('on_guild_channel_update')
async def _activity_channel_update(before,after):
    if not _al_scope(after.guild,after): return
    changes = []
    for k,label in _al_channel_attrs.items():
        if getattr(before,k,None) != getattr(after,k,None):
            changes.append((label, f'변경 전: {_al_channel_value(before,k)}\n변경 후: {_al_channel_value(after,k)}'))
    for k,label in [('available_tags','포럼 태그')]:
        old = [(t.id,t.name,str(t.emoji or ''),t.moderated) for t in getattr(before,k,[]) or []]
        new = [(t.id,t.name,str(t.emoji or ''),t.moderated) for t in getattr(after,k,[]) or []]
        if old != new:
            render = lambda tags: ', '.join(f'{name} {emoji}'+(' (관리용)' if mod else '') for _,name,emoji,mod in tags) or '없음'
            changes.append((label,f'변경 전: {render(old)}\n변경 후: {render(new)}'))
    changes += _al_overwrite_changes(before,after)
    if changes:
        _al_emit('⚙️ 채널 설정 변경','edit',[('대상 채널',_al_label(after,'채널'))]+changes,audit=_al_audit_info(('channel_update','overwrite_create','overwrite_update','overwrite_delete'),after.id))


def _al_role_details(role):
    perms = ', '.join(_al_perm_name(k) for k,v in role.permissions if v) or '없음'
    return [('역할',_al_label(role,'역할')),('색상',str(role.colour)),('정렬 위치',str(role.position)),
            ('별도 표시',_al_value(role.hoist)),('멘션 허용',_al_value(role.mentionable)),('허용 권한',perms)]


@bot.listen('on_guild_role_create')
async def _activity_role_create(role):
    if _al_scope(role.guild): _al_emit('➕ 역할 생성','add',_al_role_details(role),audit=_al_audit_info('role_create',role.id))


@bot.listen('on_guild_role_delete')
async def _activity_role_delete(role):
    if _al_scope(role.guild): _al_emit('🗑️ 역할 삭제','delete',_al_role_details(role),audit=_al_audit_info('role_delete',role.id))


@bot.listen('on_guild_role_update')
async def _activity_role_update(before,after):
    if not _al_scope(after.guild): return
    changes=[]
    for k,label in [('name','이름'),('colour','색상'),('position','정렬 위치'),('hoist','별도 표시'),('mentionable','멘션 허용'),('icon','역할 아이콘'),('unicode_emoji','역할 이모지')]:
        a,b=getattr(before,k,None),getattr(after,k,None)
        if a!=b: changes.append((label,f'변경 전: {_al_value(a)}\n변경 후: {_al_value(b)}'))
    perms=_al_permission_changes(before.permissions,after.permissions)
    if perms: changes.append(('권한 변경',perms))
    if changes: _al_emit('⚙️ 역할 설정 변경','edit',[('대상 역할',_al_label(after,'역할'))]+changes,audit=_al_audit_info('role_update',after.id))


@bot.listen('on_member_join')
async def _activity_join(member):
    if _al_scope(member.guild) and not member.bot:
        _al_emit('📥 서버 입장','add',[('멤버',_al_label(member)),('계정 종류','봇' if member.bot else '일반 유저'),('계정 생성',_al_date(member.created_at)),('현재 인원',str(member.guild.member_count or '?'))])


@bot.listen('on_member_remove')
async def _activity_leave(member):
    if _al_scope(member.guild) and not member.bot:
        _al_timeouts.pop(member.id,None)
        _al_emit('📤 서버 퇴장','delete',[('멤버',_al_label(member)),('서버 가입',_al_date(member.joined_at)),('퇴장 전 역할',', '.join(r.name for r in member.roles if not r.is_default()) or '없음'),('현재 인원',str(member.guild.member_count or '?'))],audit=_al_audit_info(('kick','ban'),member.id))


@bot.listen('on_member_ban')
async def _activity_ban(guild,user):
    if _al_scope(guild): _al_emit('⛔ 멤버 차단','moderation',[('대상',_al_label(user))],audit=_al_audit_info('ban',user.id))


@bot.listen('on_member_unban')
async def _activity_unban(guild,user):
    if _al_scope(guild): _al_emit('✅ 멤버 차단 해제','add',[('대상',_al_label(user))],audit=_al_audit_info('unban',user.id))


@bot.listen('on_member_update')
async def _activity_member_update(before,after):
    if not _al_scope(after.guild): return
    old={r.id:r for r in before.roles}; new={r.id:r for r in after.roles}
    changes=[]
    newbie_changes=[]
    for keys, roles, label in [(new.keys()-old.keys(),new,'부여된 역할'),(old.keys()-new.keys(),old,'회수된 역할')]:
        if ACTIVITY_NEWBIE_ROLE_ID in keys:
            newbie_changes.append((label,_al_label(roles[ACTIVITY_NEWBIE_ROLE_ID],'역할')))
        other_keys=keys-{ACTIVITY_NEWBIE_ROLE_ID}
        if other_keys: changes.append((label,'\n'.join(_al_label(roles[k],'역할') for k in sorted(other_keys))))
    if newbie_changes:
        audit=_al_audit_info('member_role_update',after.id)
        audit['newbie_role_only']=True
        _al_emit('🎭 뉴비 역할 변경','edit',[('대상 멤버',_al_label(after))]+newbie_changes,audit=audit)
    if changes: _al_emit('🎭 멤버 역할 변경','edit',[('대상 멤버',_al_label(after))]+changes,audit=_al_audit_info('member_role_update',after.id))
    if before.nick != after.nick:
        _al_emit('✏️ 서버 별명 변경','edit',[('대상 멤버',_al_label(after)),('변경 전',before.nick or before.name),('변경 후',after.nick or after.name)],audit=_al_audit_info('member_update',after.id))
    a,b=before.timed_out_until,after.timed_out_until
    if a!=b:
        now=_al_now(); active=b is not None and b>now
        was_tracked=after.id in _al_timeouts
        if active:
            _al_timeouts[after.id]=(b,_al_label(after))
            title='⏱️ 타임아웃 변경' if a and a>now else '⏱️ 타임아웃 적용'
        else:
            _al_timeouts.pop(after.id,None)
            if a and a<=now and not was_tracked:
                return  # 이미 자동 만료를 보고한 경우 중복 방지
            title='✅ 타임아웃 자동 만료' if a and a<=now else '✅ 타임아웃 해제'
        _al_emit(title,'moderation',[('대상 멤버',_al_label(after)),('변경 전 종료 시각',_al_date(a)),('변경 후 종료 시각',_al_date(b))],audit=None if title.endswith('자동 만료') else _al_audit_info('member_update',after.id))


@bot.listen('on_user_update')
async def _activity_user_update(before,after):
    guild=bot.get_guild(GUILD_ID)
    if guild is None or guild.get_member(after.id) is None or after.bot: return
    changes=[]
    for k,label in [('name','사용자 이름'),('global_name','프로필 표시 이름')]:
        a,b=getattr(before,k,None),getattr(after,k,None)
        if a!=b: changes.append((label,f'변경 전: {_al_value(a)}\n변경 후: {_al_value(b)}'))
    if changes: _al_emit('✏️ 사용자 이름 변경','edit',[('대상 유저',_al_label(after))]+changes)


@bot.listen('on_voice_state_update')
async def _activity_voice(member,before,after):
    if not _al_scope(member.guild) or member.bot: return
    if before.channel != after.channel:
        title='🔊 음성 채널 입장' if before.channel is None else '🔇 음성 채널 퇴장' if after.channel is None else '🔄 음성 채널 이동'
        _al_emit(title,'voice',[('멤버',_al_label(member)),('이전 채널',_al_label(before.channel,'채널')),('이후 채널',_al_label(after.channel,'채널'))])
    if before.channel is not None and after.channel is not None:
        changes=[]
        for key,label in [('mute','서버 음소거'),('deaf','서버 듣기 차단')]:
            a,b=getattr(before,key),getattr(after,key)
            if a!=b: changes.append((label,f'변경 전: {_al_value(a)}\n변경 후: {_al_value(b)}'))
        if changes: _al_emit('🔧 음성 채널 관리 상태 변경','moderation',[('대상 멤버',_al_label(member)),('채널',_al_label(after.channel,'채널'))]+changes,audit=_al_audit_info('member_update',member.id))


def _al_units(text):
    return len(text.encode('utf-16-le', errors='replace')) // 2


def _al_split(text, limit=3500):
    # 유니코드 이모지가 많은 내용도 Discord 길이 제한을 넘지 않도록 계산.
    if not text: return ['(내용 없음)']
    parts=[]
    while _al_units(text)>limit:
        lo,hi=1,min(len(text),limit)
        while lo<hi:
            mid=(lo+hi+1)//2
            if _al_units(text[:mid])<=limit: lo=mid
            else: hi=mid-1
        cut=text.rfind('\n',0,lo+1)
        if cut<lo//2: cut=lo
        parts.append(text[:cut]); text=text[cut:]
    if text: parts.append(text)
    return parts


def _al_compact(event):
    # 표시 형식만 변경. 수집/감사 로그 판별/전송 대기열은 그대로 유지한다.
    import re
    fields = [(str(k), str(v)) for k, v in event['lines']]
    attribution = [(str(k), str(v)) for k, v in _al_attribution(event)]
    footer = []
    esc = discord.utils.escape_markdown

    def label(value):
        # 서버 이름 등 본문에 필요한 정보는 유지하고 명시된 ID만 하단으로 이동.
        m = re.fullmatch(r'(.*) \((유저|봇|웹후크|채널|역할) ID: (\d+)\)', value, re.S)
        if m:
            name, kind, ident = m.groups()
            footer.append(f'{kind} ID: {ident}')
            return esc(name)
        return esc(value)

    def take(key):
        for i, (k, v) in enumerate(fields):
            if k == key:
                fields.pop(i)
                return v
        return None

    out = []
    author, channel = take('작성자'), take('채널')
    if author is not None:
        line = f'**작성자:** {label(author)}'
        if channel is not None:
            line += f'  ·  **채널:** {label(channel)}'
        out.append(line)
    elif channel is not None:
        out.append(f'**채널:** {label(channel)}')

    for key, value in attribution:
        if value == '일치하는 감사 로그 없음 / 확인 불가':
            value = '확인 불가 (감사 로그 없음)'
        elif value == '자진 퇴장 여부 또는 추방·차단 실행자 미확인':
            value = '자진 퇴장·추방 여부 미확인'
        if key in ('실행자 후보', '삭제자 후보') and value.endswith(' (감사 로그 대조)'):
            value = label(value[:-len(' (감사 로그 대조)')]) + ' (감사 로그 대조)'
        else:
            value = esc(value)
        out.append(f'**{esc(key)}:** {value}')

    identity = {'생성 채널','삭제 채널','대상 채널','역할','대상 역할','멤버','대상 멤버','대상 유저','대상','이전 채널','이후 채널'}
    long_fields = {'삭제된 내용','수정 전','수정 후','초기 설정','삭제 전 설정','허용 권한','권한 변경'}
    for key, value in fields:
        if key in ('메시지 ID', '작성 시각'):
            footer.append(f'{key}: {value}')
            continue
        if key == '원본 메시지':
            out.append(f'[원본 메시지로 이동]({value})')
            continue
        if key in identity:
            rendered = label(value)
        else:
            rendered = esc(value)
        if key in long_fields:
            out.append(f'**{esc(key)}**\n{rendered}')
        elif value.startswith('변경 전: ') and '\n변경 후: ' in value:
            before, after = value[len('변경 전: '):].split('\n변경 후: ', 1)
            if '\n' not in before and '\n' not in after:
                out.append(f'**{esc(key)}:** {esc(before)} → {esc(after)}')
            else:
                out.append(f'**{esc(key)}**\n{rendered}')
        else:
            out.append(f'**{esc(key)}:** {rendered}')
    # 임베드 footer 길이 제한. 예외적으로 정보가 많아도 잘라 버리지 않는다.
    footer = list(dict.fromkeys(footer))
    footer.append('발생: ' + _al_date(event['stamp']))
    footer_text = ' · '.join(footer)
    if _al_units(footer_text) > 1700:
        out.extend(esc(x) for x in footer[:-1])
        footer_text = footer[-1]
    return '\n'.join(out), footer_text


def _al_pages(event):
    body, footer = _al_compact(event)
    event['compact_footer'] = footer
    return _al_split(body,3500)


def _al_embed(event,text,part,total):
    title=event['title'] + (f' ({part+1}/{total})' if total>1 else '')
    embed=discord.Embed(title=title,description=text,color=_al_colors[event['kind']],timestamp=datetime.fromtimestamp(event['stamp'],timezone.utc))
    # 이전 버전에서 이미 분할한 대기열은 기존 형식으로 마저 전송한다.
    embed.set_footer(text=event.get('compact_footer') or ('서버 활동 로그 · '+_al_date(event['stamp'])))
    return embed


@tasks.loop(seconds=1.5)
async def _activity_worker():
    global _al_last_audit_fetch,_al_retry_at,_al_failures,_al_last_cleanup
    try:
        _al_flush()
        now=_al_now().timestamp()
        for uid,(until,label) in list(_al_timeouts.items()):
            if until.timestamp() <= now:
                _al_emit('✅ 타임아웃 자동 만료','moderation',[('대상 멤버',label),('종료 시각',_al_date(until))],when=until)
                _al_timeouts.pop(uid,None)
        db=_al_open()
        if now-_al_last_cleanup>3600:
            with db: db.execute('DELETE FROM snapshots WHERE stamp<?',(now-ACTIVITY_LOG_RETENTION_DAYS*86400,))
            _al_last_cleanup=now
        if now<_al_retry_at: return
        guild=bot.get_guild(GUILD_ID)
        if guild is None: return
        rows=db.execute('SELECT id,stamp,body,part FROM outbox ORDER BY id LIMIT 20').fetchall()
        if not rows: return
        # 감사 로그가 도착할 여유를 주되 채널/역할마다 REST 요청을 보내지 않음.
        eligible=[]
        for row in rows:
            event=json.loads(row[2])
            if event.get('audit') and now-row[1]<5: break
            eligible.append((row,event))
        if not eligible: return
        if any(ev.get('audit') for _,ev in eligible) and now-_al_last_audit_fetch>=8:
            _al_last_audit_fetch=now
            if guild.me and guild.me.guild_permissions.view_audit_log:
                try:
                    async for entry in guild.audit_logs(limit=100): _al_audit_record(entry)
                except (discord.Forbidden,discord.HTTPException): _al_log.warning('활동 로그 감사 기록 조회 실패')
        channel=guild.get_channel(ACTIVITY_LOG_CHANNEL_ID)
        if channel is None or not hasattr(channel,'send'):
            raise RuntimeError('활동 로그 전송 채널 접근 불가')
        # Discord의 메시지당 최대 10개 임베드 / 전체 합계 6000자 제한 준수.
        embeds=[]; advances=[]; used=0
        for row,event in eligible:
            row_id,_,raw,part=row
            if _al_queued_own_delete(event) or _al_queued_bot_message(event) or _al_is_automated(event):
                # 의도적으로 제외한 로그는 재시도 대기열에서도 제거한다.
                with db: db.execute('DELETE FROM outbox WHERE id=?',(row_id,))
                continue
            # 전송 분할이 시작되면 문구를 고정해 재시도 시에도 동일한 페이지를 보낸다.
            if 'pages' not in event:
                event['pages']=_al_pages(event)
                with db: db.execute('UPDATE outbox SET body=? WHERE id=?',(_al_json(event),row_id))
            pages=event['pages']; i=part
            while i<len(pages):
                embed=_al_embed(event,pages[i],i,len(pages))
                size=_al_units(embed.title)+_al_units(embed.description)+_al_units(embed.footer.text)
                if len(embeds)>=10 or used+size>5800: break
                embeds.append(embed); used+=size; i+=1
            if i>part: advances.append((row_id,i,len(pages)))
            if i<len(pages): break
        if not embeds: return
        sent = await channel.send(embeds=embeds,allowed_mentions=discord.AllowedMentions.none())
        with db:
            db.execute('INSERT OR IGNORE INTO own_log_messages(id) VALUES (?)', (str(sent.id),))
            for row_id,i,total in advances:
                if i>=total: db.execute('DELETE FROM outbox WHERE id=?',(row_id,))
                else: db.execute('UPDATE outbox SET part=? WHERE id=?',(i,row_id))
        _al_failures=0; _al_retry_at=0
    except Exception:
        _al_failures+=1
        _al_retry_at=_al_now().timestamp()+min(120,2**min(_al_failures,7))
        _al_log.exception('활동 로그 전송/저장 실패 — 미전송 대기열 유지, 재시도 예정')


@_activity_worker.before_loop
async def _activity_worker_ready():
    await bot.wait_until_ready()


@bot.listen('on_ready')
async def _activity_ready():
    global _al_backfill_started
    guild=bot.get_guild(GUILD_ID)
    if guild is None: return
    _al_open()
    _al_timeouts.clear()
    for member in guild.members:
        until=member.timed_out_until
        if until and until>_al_now(): _al_timeouts[member.id]=(until,_al_label(member))
    if not _activity_worker.is_running(): _activity_worker.start()
    if not _al_backfill_started:
        _al_backfill_started = True
        asyncio.create_task(_al_backfill(guild))
    channel=guild.get_channel(ACTIVITY_LOG_CHANNEL_ID)
    if channel is None or guild.me is None:
        _al_log.warning('활동 로그 채널 접근 불가: %s',ACTIVITY_LOG_CHANNEL_ID)
    else:
        p=channel.permissions_for(guild.me)
        if not (p.view_channel and p.send_messages and p.embed_links): _al_log.warning('활동 로그 채널 보기/메시지 보내기/링크 임베드 권한 부족')
    if guild.me and not guild.me.guild_permissions.view_audit_log:
        _al_log.warning('감사 로그 보기 권한 없음: 관리 실행자는 식별되지 않을 수 있음')
    print('[활동 로그 V5] 봇·웹후크 메시지 수정/삭제, 확인된 봇 관리 행동, 봇 입퇴장·음성 활동 제외')


_al_backfill_started = False
BACKFILL_PER_CHANNEL = max(0, min(500, int(os.getenv('BACKFILL_PER_CHANNEL', '100'))))

async def _al_backfill(guild):
    """최초 접속 시 채널별 최근 메시지 확보. 전송 로그는 만들지 않는다."""
    if not BACKFILL_PER_CHANNEL:
        return
    cutoff = _al_now() - timedelta(days=ACTIVITY_LOG_RETENTION_DAYS)
    for channel in guild.channels:
        if not hasattr(channel, 'history') or guild.me is None:
            continue
        p = channel.permissions_for(guild.me)
        if not (p.view_channel and p.read_message_history):
            continue
        try:
            rows = []
            own_ids = []
            async for msg in channel.history(limit=BACKFILL_PER_CHANNEL, after=cutoff, oldest_first=False):
                if getattr(msg.flags, 'ephemeral', False):
                    continue
                snap = _al_snapshot(msg)
                if channel.id == ACTIVITY_LOG_CHANNEL_ID and bot.user is not None and msg.author.id == bot.user.id and not msg.webhook_id:
                    own_ids.append((str(msg.id),))
                rows.append((str(msg.id), (msg.edited_at or msg.created_at).timestamp(), _al_json(snap)))
            db = _al_open()
            with db:
                db.executemany('INSERT OR IGNORE INTO snapshots VALUES (?,?,?)', rows)
                db.executemany('INSERT OR IGNORE INTO own_log_messages(id) VALUES (?)', own_ids)
        except (discord.Forbidden, discord.HTTPException):
            _al_log.warning('최근 원문 확보 실패: #%s', channel.name)
        await asyncio.sleep(0.35)

if __name__ == '__main__':
    token = os.getenv('TOKEN')
    if not token:
        raise SystemExit('TOKEN 환경변수를 새 로그 봇 토큰으로 설정하세요.')
    bot.run(token)
