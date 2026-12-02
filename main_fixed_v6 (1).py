import os
import re
import time
import json
import random
import asyncio
import logging
import html as html_lib

import asyncpg
import aiohttp
from aiohttp import web

try:
    import uvloop
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
except Exception:
    pass

from aiogram import Bot, Dispatcher, types, F
from aiogram.filters import Command, CommandStart
from aiogram.enums import ParseMode
from aiogram.client.default import DefaultBotProperties
from aiogram.types import ReplyKeyboardMarkup, KeyboardButton
from aiogram.utils.keyboard import InlineKeyboardBuilder

try:
    from flyerapi import Flyer
except Exception:
    Flyer = None

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

# ========== КОНФИГУРАЦИЯ ==========
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
DATABASE_URL = os.getenv("DATABASE_URL", "")
ADMIN_ID = int(os.getenv("ADMIN_ID", "0"))
PORT = int(os.getenv("PORT", "8080"))

PIARFLOW_API_KEY = os.getenv("PIARFLOW_API_KEY", "")
FLOWLY_API_KEY = os.getenv("FLOWLY_API_KEY", "")
FLYER_API_KEY = os.getenv("FLYER_API_KEY", "")
MGRAM_API_KEY = os.getenv("MGRAM_API_KEY", "")
TRAFSLY_API_KEY = os.getenv("TRAFSLY_API_KEY", "")
BOTOHUB_API_KEY = os.getenv("BOTOHUB_API_KEY", "")
BRIZAHUB_API_KEY = os.getenv("BRIZAHUB_API_KEY", os.getenv("BRIZA_API_KEY", ""))

DEFAULT_REWARD = 0.5
DEFAULT_MAX_SPONSORS = 10
DEFAULT_MIN_WITHDRAW = 15.0
DEFAULT_REF_BONUS = 0.25
MAX_MAX_SPONSORS = 30
CHECK_COOLDOWN = 3.0
FLOWLY_TIMEOUT = 8.0

LAZY_THRESHOLD = 3
LAZY_INTERVAL = 1800

REF_ACTIVE_MIN_SUBS = 3
REF_MILESTONES = {
    3: 2.0,
    5: 4.0,
    10: 10.0,
    25: 30.0,
    50: 75.0,
}

DAILY_REWARDS = [0.5, 0.75, 1.0, 1.25, 1.5, 2.0, 3.0]

SERVICES_ALL = ["piarflow", "flowly", "flyer", "mgram", "trafsly", "botohub", "brizahub"]
INCOMPLETE_STATUSES = {"incomplete", "pending", "unsubscribed", "new", "abort", None}

# Ответы биржи «задание больше не будет оплачено» — держать его бессмысленно.
TERMINAL_CHECK_REASONS = {
    "offer_unavailable", "order_unavailable", "order_inactive", "not_counted",
    "delivery_expired", "not_found", "removed", "expired",
}
TERMINAL_CHECK_TEXT = (
    "order not found", "order limit reached", "sponsor not found",
    "offer_unavailable", "not_counted", "no longer", "уже недоступно",
)

# Статусы, которые считаем успешной подпиской.
SUB_OK_STATUSES = ("complete", "completed", "subscribed", "ok", "done", "success")

NICKNAMES = [
    "солнышко", "котик", "зайка", "звёздочка", "чемпион",
    "красавчик", "умничка", "дружок", "герой", "счастливчик"
]

bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
flyer = Flyer(FLYER_API_KEY) if (Flyer and FLYER_API_KEY) else None

_pool = None
_http = None
_states = {}
_last = {}
_user_locks = {}


def pick_nickname():
    return random.choice(NICKNAMES)


def escape_html(text):
    return html_lib.escape(str(text or ""))


def fmt_money(val):
    try:
        v = float(val or 0)
    except Exception:
        return "0"
    if abs(v - round(v)) < 1e-6:
        return str(int(round(v)))
    return f"{v:.2f}".rstrip("0").rstrip(".")


def user_display(uid, username=None):
    if username:
        return f"@{escape_html(username.lstrip('@'))} (<code>{uid}</code>)"
    return f"<code>{uid}</code>"


async def get_user_display(uid):
    u = await get_user(uid)
    return user_display(uid, u["username"] if u else None)


async def http():
    global _http
    if _http is None or _http.closed:
        _http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12))
    return _http


async def get_pool():
    global _pool
    if _pool is None:
        _pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=15)
    return _pool


# ========== ИНИЦИАЛИЗАЦИЯ БД ==========
async def init_db():
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id BIGINT PRIMARY KEY,
                username TEXT,
                referrer_id BIGINT,
                balance DOUBLE PRECISION DEFAULT 0,
                referred_earned DOUBLE PRECISION DEFAULT 0,
                blocked BOOLEAN DEFAULT FALSE,
                daily_streak INTEGER DEFAULT 0,
                last_daily_at DOUBLE PRECISION DEFAULT 0,
                sponsors_msg_id BIGINT,
                created_at DOUBLE PRECISION DEFAULT 0
            )
        """)
        await db.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS daily_streak INTEGER DEFAULT 0")
        await db.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS last_daily_at DOUBLE PRECISION DEFAULT 0")
        await db.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS sponsors_msg_id BIGINT")
        await db.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS referred_earned DOUBLE PRECISION DEFAULT 0")

        await db.execute("""
            CREATE TABLE IF NOT EXISTS sponsor_tasks (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                service TEXT NOT NULL,
                assignment_id TEXT NOT NULL,
                link TEXT NOT NULL,
                reward DOUBLE PRECISION DEFAULT 0.5,
                signature TEXT,
                task_type TEXT,
                session_id TEXT,
                provider_pool TEXT,
                status TEXT DEFAULT 'unsubscribed',
                created_at DOUBLE PRECISION DEFAULT 0,
                UNIQUE(user_id, service, assignment_id)
            )
        """)
        await db.execute("ALTER TABLE sponsor_tasks ADD COLUMN IF NOT EXISTS provider_price TEXT")
        await db.execute("ALTER TABLE sponsor_tasks ADD COLUMN IF NOT EXISTS normalized_price DOUBLE PRECISION")
        await db.execute("ALTER TABLE sponsor_tasks ADD COLUMN IF NOT EXISTS confirmed_at DOUBLE PRECISION")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS withdrawals (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                amount DOUBLE PRECISION NOT NULL,
                wallet TEXT NOT NULL,
                status TEXT DEFAULT 'pending',
                created_at DOUBLE PRECISION DEFAULT 0
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS promo_codes (
                code TEXT PRIMARY KEY,
                amount DOUBLE PRECISION NOT NULL,
                max_uses INTEGER DEFAULT 1,
                used_count INTEGER DEFAULT 0,
                active BOOLEAN DEFAULT TRUE,
                created_at DOUBLE PRECISION DEFAULT 0
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS promo_uses (
                user_id BIGINT NOT NULL,
                code TEXT NOT NULL,
                used_at DOUBLE PRECISION DEFAULT 0,
                PRIMARY KEY (user_id, code)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS ref_milestones_claimed (
                user_id BIGINT NOT NULL,
                milestone INTEGER NOT NULL,
                claimed_at DOUBLE PRECISION DEFAULT 0,
                PRIMARY KEY (user_id, milestone)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS lazy_watch (
                user_id BIGINT PRIMARY KEY,
                referrer_id BIGINT,
                created_at DOUBLE PRECISION DEFAULT 0,
                last_notified DOUBLE PRECISION DEFAULT 0,
                admin_notified BOOLEAN DEFAULT FALSE
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS error_log (
                id SERIAL PRIMARY KEY,
                service TEXT,
                error_type TEXT,
                message TEXT,
                created_at DOUBLE PRECISION DEFAULT 0
            )
        """)


async def log_error(service, error_type, message):
    try:
        pool = await get_pool()
        async with pool.acquire() as db:
            await db.execute(
                "INSERT INTO error_log (service, error_type, message, created_at) VALUES ($1,$2,$3,$4)",
                str(service), str(error_type), str(message)[:500], time.time()
            )
    except Exception:
        pass


# ========== НАСТРОЙКИ ==========
async def get_setting(key, default):
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow("SELECT value FROM settings WHERE key=$1", key)
    return row["value"] if row else str(default)


async def set_setting(key, value):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute(
            "INSERT INTO settings (key, value) VALUES ($1,$2) ON CONFLICT (key) DO UPDATE SET value=$2",
            key, str(value)
        )


async def get_reward():
    return float(await get_setting("reward", DEFAULT_REWARD))


async def get_max_sponsors():
    return int(await get_setting("max_sponsors", DEFAULT_MAX_SPONSORS))


async def get_min_withdraw():
    return float(await get_setting("min_withdraw", DEFAULT_MIN_WITHDRAW))


async def get_ref_bonus():
    return float(await get_setting("ref_bonus", DEFAULT_REF_BONUS))


async def is_service_enabled(service):
    return (await get_setting(f"svc_{service}", "true")) == "true"


async def set_service_enabled(service, enabled: bool):
    await set_setting(f"svc_{service}", "true" if enabled else "false")


async def get_enabled_services():
    res = set()
    for s in SERVICES_ALL:
        if await is_service_enabled(s):
            res.add(s)
    return res


# ========== УВЕДОМЛЕНИЯ ==========
# ========== ПОРЯДОК ВЫДАЧИ И ЦЕНЫ ==========
MODE_ORDER = ["priority", "price", "time"]
MODE_LABELS = {
    "priority": "🎯 По приоритету",
    "price": "💸 По цене",
    "time": "🕒 По времени",
}
PRICE_SCALE_DEFAULTS = {"brizahub": 1.0}


async def get_service_priority() -> list[str]:
    """Порядок выдачи: сервисы сверху вниз. Новые сервисы дописываются в конец."""
    raw = await get_setting("service_priority", "")
    order = []
    if raw:
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                order = [str(x) for x in parsed if str(x) in SERVICES_ALL]
        except Exception:
            order = []
    for svc in SERVICES_ALL:
        if svc not in order:
            order.append(svc)
    return order


async def set_service_priority(order: list[str]):
    clean = [x for x in order if x in SERVICES_ALL]
    for svc in SERVICES_ALL:
        if svc not in clean:
            clean.append(svc)
    await set_setting("service_priority", json.dumps(clean))


async def get_priority_mode() -> str:
    """priority — по порядку сервисов, price — кто больше платит, time — кто первым ответил."""
    mode = (await get_setting("priority_mode", "priority") or "priority").strip().lower()
    return mode if mode in MODE_ORDER else "priority"


async def get_price_scale(service: str) -> float:
    raw = await get_setting(f"price_scale_{service}", None)
    if raw not in (None, ""):
        try:
            return float(raw)
        except Exception:
            pass
    return float(PRICE_SCALE_DEFAULTS.get(service, 1.0))


async def normalize_price(service: str, price):
    """Приводит цену задания к звёздам. Понимает "3", 3, "0.69 RUB", "0.01955 USDT".
    None — цена неизвестна."""
    if price is None:
        return None
    raw = str(price).strip().lower()
    if not raw:
        return None
    nums = re.findall(r"[-+]?\d+(?:[.,]\d+)?", raw.replace(",", "."))
    if not nums:
        return None
    try:
        value = float(nums[0])
    except Exception:
        return None
    if value < 0:
        return None
    return round(value * await get_price_scale(service), 4)


async def rebase_prices():
    """Пересчитывает normalized_price при смене курса — без пересбора заданий."""
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            "SELECT DISTINCT service, provider_price FROM sponsor_tasks "
            "WHERE provider_price IS NOT NULL AND status!='subscribed'"
        )
        for r in rows:
            norm = await normalize_price(r["service"], r["provider_price"])
            if norm is None:
                continue
            await db.execute(
                "UPDATE sponsor_tasks SET normalized_price=$3 "
                "WHERE service=$1 AND provider_price=$2 AND status!='subscribed'",
                r["service"], r["provider_price"], norm,
            )
        known = await db.fetchval(
            "SELECT COUNT(DISTINCT link) FROM sponsor_tasks WHERE status!='subscribed' AND normalized_price IS NOT NULL"
        )
        total = await db.fetchval(
            "SELECT COUNT(DISTINCT link) FROM sponsor_tasks WHERE status!='subscribed'"
        )
    return int(known or 0), int(total or 0)


async def notify_referrer(ref_id, username, count, earned):
    try:
        who = f"@{escape_html(username)}" if username else "Твой друг"
        await bot.send_message(
            ref_id,
            f"👥 <b>Реферальный бонус!</b>\n\n"
            f"{who} выполнил <b>{count}</b> заданий.\n"
            f"⭐ Тебе начислено: <b>+{fmt_money(earned)}⭐</b>"
        )
    except Exception:
        pass


async def notify_admin(text):
    try:
        await bot.send_message(ADMIN_ID, text, disable_web_page_preview=True)
    except Exception:
        pass


async def notify_admin_new_subs(user_id, new_subs):
    if not ADMIN_ID or not new_subs:
        return
    try:
        disp = await get_user_display(user_id)
        by_svc = {}
        total_rw = 0.0
        for svc, aid, rw, link, _ in new_subs:
            by_svc.setdefault(svc, []).append((link or aid, rw))
            total_rw += rw
        lines = [
            f"🆕 <b>Новые подписки!</b>\n",
            f"👤 {disp}\n",
            f"📦 <b>{len(new_subs)}</b> заданий:\n"
        ]
        for svc, items in by_svc.items():
            svc_sum = sum(x[1] for x in items)
            lines.append(f"⭐ <b>{escape_html(svc)}</b> ({len(items)} шт, +{fmt_money(svc_sum)}⭐)")
            for lnk, _ in items[:10]:
                lines.append(f"  • {escape_html(lnk)}")
        ts = time.strftime("%d.%m %H:%M", time.localtime())
        lines.append(f"\n⭐ Итого: <b>+{fmt_money(total_rw)}⭐</b>\n🕐 {ts}")
        await bot.send_message(ADMIN_ID, "\n".join(lines)[:4000], disable_web_page_preview=True)
    except Exception:
        pass


async def notify_admin_new_user(user_id, un, full_name, total_tasks, services_map, ref_id):
    if not ADMIN_ID:
        return
    try:
        svc_str = ", ".join(f"{k}: {v}" for k, v in services_map.items()) if services_map else "нет"
        ref_str = f"<code>{ref_id}</code>" if ref_id else "нет"
        await bot.send_message(
            ADMIN_ID,
            f"👤 <b>Новый пользователь!</b>\n\n"
            f"🆔 <code>{user_id}</code> {escape_html(un)}\n"
            f"📛 {escape_html(full_name)}\n"
            f"🔗 Реферер: {ref_str}\n"
            f"📦 Заданий выдано: <b>{total_tasks}</b> ({escape_html(svc_str)})"
        )
    except Exception:
        pass


async def notify_lazy_user(uid):
    try:
        nick = pick_nickname()
        await bot.send_message(
            uid,
            f"👋 <b>Эй, {nick}, ты забыл забрать свои звёзды!</b>\n\n"
            f"У тебя есть невыполненные задания — жми «⭐ Получить» и забирай награду!"
        )
        return True
    except Exception:
        return False


async def notify_admin_lazy(uid, total, mins):
    if not ADMIN_ID:
        return
    try:
        disp = await get_user_display(uid)
        await bot.send_message(
            ADMIN_ID,
            f"😴 <b>Ленивый реферал</b>\n👤 {disp}\n📊 Подписок: {total}\n⏱ Прошло: {mins} мин"
        )
    except Exception:
        pass


# ========== БЛОКИРОВКА ПРОВЕРКИ ПОЛЬЗОВАТЕЛЯ ==========
async def check_all_safe(uid):
    lock = _user_locks.setdefault(uid, asyncio.Lock())
    if lock.locked():
        return 0, 0.0, 0
    async with lock:
        return await check_all(uid)


# ========== РАБОТА С ПОЛЬЗОВАТЕЛЯМИ И ЗАДАЧАМИ ==========
async def set_sponsors_msg_id(user_id, msg_id):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("UPDATE users SET sponsors_msg_id=$1 WHERE user_id=$2", msg_id, user_id)


async def get_sponsors_msg_id(user_id):
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow("SELECT sponsors_msg_id FROM users WHERE user_id=$1", user_id)
    return row["sponsors_msg_id"] if row else None


async def clear_sponsors_msg_id(user_id):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("UPDATE users SET sponsors_msg_id=NULL WHERE user_id=$1", user_id)


async def register_user(user_id, referrer_id=None, username=None):
    pool = await get_pool()
    async with pool.acquire() as db:
        exists = await db.fetchrow("SELECT user_id FROM users WHERE user_id=$1", user_id)
        if exists:
            if username:
                await db.execute("UPDATE users SET username=$1 WHERE user_id=$2", username, user_id)
            return False
        if referrer_id == user_id:
            referrer_id = None
        if referrer_id:
            r = await db.fetchrow("SELECT user_id FROM users WHERE user_id=$1", referrer_id)
            if not r:
                referrer_id = None
        await db.execute(
            "INSERT INTO users (user_id, username, referrer_id, created_at) VALUES ($1,$2,$3,$4)",
            user_id, username, referrer_id, time.time()
        )
        return True


async def update_username(user_id, username):
    if not username:
        return
    try:
        pool = await get_pool()
        async with pool.acquire() as db:
            await db.execute("UPDATE users SET username=$1 WHERE user_id=$2", username, user_id)
    except Exception:
        pass


async def get_user(user_id):
    pool = await get_pool()
    async with pool.acquire() as db:
        return await db.fetchrow(
            "SELECT balance, referrer_id, referred_earned, blocked, username, daily_streak, last_daily_at FROM users WHERE user_id=$1",
            user_id
        )


async def find_user(query):
    query = query.strip()
    if query.isdigit():
        pool = await get_pool()
        async with pool.acquire() as db:
            row = await db.fetchrow("SELECT user_id FROM users WHERE user_id=$1", int(query))
        return row["user_id"] if row else None
    clean = query.lstrip("@").lower()
    if not clean:
        return None
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow("SELECT user_id FROM users WHERE LOWER(username)=$1 LIMIT 1", clean)
    return row["user_id"] if row else None


async def add_balance(user_id, amount):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("UPDATE users SET balance = balance + $1 WHERE user_id=$2", amount, user_id)


async def add_referred_earned(user_id, amount):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("UPDATE users SET referred_earned = referred_earned + $1 WHERE user_id=$2", amount, user_id)


async def save_sponsor(user_id, service, aid, link, reward, signature=None, task_type=None, session_id=None,
                      provider_pool=None, provider_price=None):
    pool = await get_pool()
    async with pool.acquire() as db:
        norm = await normalize_price(service, provider_price)
        await db.execute(
            """INSERT INTO sponsor_tasks
            (user_id, service, assignment_id, link, reward, signature, task_type, session_id, provider_pool,
             provider_price, normalized_price, status, created_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'unsubscribed',$12)
            ON CONFLICT (user_id, service, assignment_id) DO UPDATE
            SET link = EXCLUDED.link,
                reward = EXCLUDED.reward,
                signature = COALESCE(EXCLUDED.signature, sponsor_tasks.signature),
                task_type = COALESCE(EXCLUDED.task_type, sponsor_tasks.task_type),
                session_id = COALESCE(EXCLUDED.session_id, sponsor_tasks.session_id),
                provider_pool = COALESCE(EXCLUDED.provider_pool, sponsor_tasks.provider_pool),
                provider_price = COALESCE(EXCLUDED.provider_price, sponsor_tasks.provider_price),
                normalized_price = COALESCE(EXCLUDED.normalized_price, sponsor_tasks.normalized_price),
                created_at = EXCLUDED.created_at,
                status = CASE
                    WHEN sponsor_tasks.status = 'expired' THEN 'unsubscribed'
                    WHEN sponsor_tasks.service = 'brizahub' THEN 'unsubscribed'
                    ELSE sponsor_tasks.status
                END""",
            user_id, service, str(aid), link, reward,
            str(signature) if signature is not None else None,
            task_type,
            str(session_id) if session_id is not None else None,
            str(provider_pool) if provider_pool is not None else None,
            str(provider_price) if provider_price is not None else None,
            norm,
            time.time()
        )


async def mark_subscribed(user_id, service, aid):
    pool = await get_pool()
    async with pool.acquire() as db:
        res = await db.execute(
            "UPDATE sponsor_tasks SET status='subscribed', confirmed_at=$4 WHERE user_id=$1 AND service=$2 AND assignment_id=$3 AND status!='subscribed'",
            user_id, service, str(aid), time.time()
        )
        return res != "UPDATE 0"


async def expire_task(user_id, service, aid, reason=""):
    """Закрывает задание как истекшее: биржа сказала, что оно больше не будет оплачено."""
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow(
            "UPDATE sponsor_tasks SET status='expired', confirmed_at=$4 "
            "WHERE user_id=$1 AND service=$2 AND assignment_id=$3 AND status!='subscribed' RETURNING id",
            user_id, service, str(aid), time.time()
        )
    if row:
        logging.info("task expired: user=%s service=%s id=%s reason=%s", user_id, service, aid, reason)
        return True
    return False


async def delete_stale_task(user_id, service, aid):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute(
            "DELETE FROM sponsor_tasks WHERE user_id=$1 AND service=$2 AND assignment_id=$3 AND status!='subscribed'",
            user_id, service, str(aid)
        )


async def clear_pending_tasks(user_id):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("DELETE FROM sponsor_tasks WHERE user_id=$1 AND status!='subscribed'", user_id)


async def pending_tasks(user_id):
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            """SELECT service, assignment_id, link, reward, signature, task_type, session_id, provider_pool
            FROM sponsor_tasks WHERE user_id=$1 AND status NOT IN ('subscribed','expired')""",
            user_id
        )
        return [
            (r["service"], r["assignment_id"], r["link"], r["reward"], r["signature"], r["task_type"], r["session_id"], r["provider_pool"])
            for r in rows
        ]


async def pending_count(user_id):
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow("SELECT COUNT(*) as c FROM sponsor_tasks WHERE user_id=$1 AND status NOT IN ('subscribed','expired')", user_id)
        return row["c"]


async def pending_links(user_id, limit=None):
    """Ссылки к выдаче с учётом режима: приоритет / цена / время."""
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            """SELECT DISTINCT ON (link) link, id, service, normalized_price
               FROM sponsor_tasks
               WHERE user_id=$1 AND status!='subscribed'
               ORDER BY link, id ASC""",
            user_id
        )

    mode = await get_priority_mode()
    order = await get_service_priority()
    rank = {svc: i for i, svc in enumerate(order)}

    if mode == "price":
        ordered = sorted(
            rows,
            key=lambda r: (
                r["normalized_price"] is None,
                -(r["normalized_price"] or 0),
                rank.get(r["service"], 999),
                r["id"],
            ),
        )
    elif mode == "time":
        ordered = sorted(rows, key=lambda r: r["id"])
    else:
        ordered = sorted(rows, key=lambda r: (rank.get(r["service"], 999), r["id"]))

    links = [r["link"] for r in ordered]
    return links[:limit] if limit else links


async def pending_by_service(user_id):
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            "SELECT service, COUNT(*) as c FROM sponsor_tasks WHERE user_id=$1 AND status NOT IN ('subscribed','expired') GROUP BY service",
            user_id
        )
        return {r["service"]: r["c"] for r in rows}


async def count_total_subs(user_id):
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow("SELECT COUNT(*) as c FROM sponsor_tasks WHERE user_id=$1 AND status='subscribed'", user_id)
        return row["c"]


async def add_lazy_watch(user_id, referrer_id):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute(
            "INSERT INTO lazy_watch (user_id, referrer_id, created_at, last_notified, admin_notified) VALUES ($1,$2,$3,0,FALSE) ON CONFLICT (user_id) DO NOTHING",
            user_id, referrer_id, time.time()
        )


async def remove_lazy_watch(user_id):
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("DELETE FROM lazy_watch WHERE user_id=$1", user_id)


# ========== ПРОВЕРКА ВЕХ ЗА РЕФЕРАЛОВ ==========
async def check_ref_milestones(referrer_id):
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow(
            """SELECT COUNT(*) as c FROM users u
               WHERE u.referrer_id = $1
               AND (SELECT COUNT(*) FROM sponsor_tasks st WHERE st.user_id = u.user_id AND st.status = 'subscribed') >= $2""",
            referrer_id, REF_ACTIVE_MIN_SUBS
        )
        active_refs = row["c"] if row else 0
        claimed_rows = await db.fetch("SELECT milestone FROM ref_milestones_claimed WHERE user_id=$1", referrer_id)
        claimed = {r["milestone"] for r in claimed_rows}

        for m_count, bonus in sorted(REF_MILESTONES.items()):
            if active_refs >= m_count and m_count not in claimed:
                await db.execute(
                    "INSERT INTO ref_milestones_claimed (user_id, milestone, claimed_at) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
                    referrer_id, m_count, time.time()
                )
                await add_balance(referrer_id, bonus)
                await add_referred_earned(referrer_id, bonus)
                try:
                    await bot.send_message(
                        referrer_id,
                        f"🏆 <b>Достижение разблокировано!</b>\n\n"
                        f"Ты пригласил <b>{m_count} активных друзей</b>!\n"
                        f"🎁 Твой бонус: <b>+{fmt_money(bonus)}⭐</b> зачислен на баланс!"
                    )
                except Exception:
                    pass


# ========== API: PIARFLOW ==========
async def get_piarflow(user):
    if not PIARFLOW_API_KEY:
        return []
    s = await http()
    try:
        payload = {
            "user_id": user.id,
            "chat_id": user.id,
            "max_sponsors": await get_max_sponsors(),
            "language_code": getattr(user, "language_code", None) or "ru",
            "is_premium": bool(getattr(user, "is_premium", False)),
            "username": getattr(user, "username", None) or "",
            "first_name": getattr(user, "first_name", None) or "",
            "last_name": getattr(user, "last_name", None) or "",
        }
        async with s.post(
            "https://piarflow.com/v1/sponsors",
            json=payload,
            headers={"Authorization": f"Bearer {PIARFLOW_API_KEY}", "Content-Type": "application/json"}
        ) as r:
            if r.status == 404:
                return []
            if r.status != 200:
                await log_error("piarflow", f"http_{r.status}", await r.text())
                return []
            d = await r.json()
            if d.get("status") == "ok":
                return d.get("sponsors") or []
    except Exception as e:
        await log_error("piarflow", "fetch", str(e))
    return []


async def check_piarflow(user_id, links):
    if not PIARFLOW_API_KEY or not links:
        return []
    s = await http()
    try:
        async with s.post(
            "https://piarflow.com/v1/sponsors/check",
            json={"user_id": int(user_id), "links": links},
            headers={"Authorization": f"Bearer {PIARFLOW_API_KEY}", "Content-Type": "application/json"}
        ) as r:
            if r.status != 200:
                return []
            d = await r.json()
            if d.get("status") == "ok":
                return d.get("sponsors") or []
    except Exception as e:
        await log_error("piarflow", "check", str(e))
    return []


# ========== API: FLOWLY ==========
async def _flowly_request(user_id, lang="ru", is_premium=False):
    if not FLOWLY_API_KEY:
        return None
    s = await http()
    try:
        async with s.post(
            "https://flowly.guru/api/v1/offers",
            headers={"Auth": FLOWLY_API_KEY, "Content-Type": "application/json"},
            json={"tg_user_id": int(user_id), "lang": lang or "ru", "is_premium": bool(is_premium)},
            timeout=aiohttp.ClientTimeout(total=FLOWLY_TIMEOUT)
        ) as r:
            if r.status != 200:
                return None
            return await r.json()
    except Exception:
        return None


async def get_flowly(user):
    lang = getattr(user, "language_code", None) or "ru"
    is_prem = bool(getattr(user, "is_premium", False))
    d = await _flowly_request(user.id, lang, is_prem)
    if not d:
        return []
    out = []
    for item in d.get("offers") or []:
        if item.get("subscribed") is True:
            continue
        link = item.get("link")
        if link:
            out.append({"id": link, "link": link, "name": item.get("name", "")})
    return out


async def check_flowly_offer(user_id, offer_id):
    """Точечная проверка одного оффера. Возвращает (подписан, закрыто)."""
    if not FLOWLY_API_KEY or not offer_id:
        return False, False
    s = await http()
    try:
        async with s.post(
            "https://flowly.guru/api/v1/check",
            headers={"Auth": FLOWLY_API_KEY, "Content-Type": "application/json"},
            json={"tg_user_id": int(user_id),
                  "offer_id": int(offer_id) if str(offer_id).isdigit() else offer_id},
            timeout=aiohttp.ClientTimeout(total=FLOWLY_TIMEOUT)
        ) as r:
            if r.status == 404:
                return False, True
            if r.status != 200:
                return False, False
            d = await r.json()
            st = str(d.get("status") or "").lower()
            if st in SUB_OK_STATUSES:
                return True, False
            if st in TERMINAL_CHECK_REASONS:
                return False, True
            return False, False
    except Exception as e:
        await log_error("flowly", "check_offer", str(e))
        return False, False


async def check_flowly(user_id, lang="ru"):
    d = await _flowly_request(user_id, lang)
    if not d:
        return None, {}
    offers_map = {}
    for item in d.get("offers") or []:
        link = item.get("link")
        if link:
            offers_map[link] = bool(item.get("subscribed"))
    return d.get("status"), offers_map


# ========== API: FLYER ==========
async def fetch_flyer(user_id, lang="ru"):
    if not flyer:
        return []
    try:
        tasks = await flyer.get_tasks(user_id=int(user_id), language_code=lang or "ru", limit=await get_max_sponsors())
        if not tasks:
            return []
        incomplete = [t for t in tasks if t.get("status") in INCOMPLETE_STATUSES]
        out = []
        for t in incomplete:
            links = t.get("links") or []
            sig = t.get("signature")
            if not links or not sig:
                continue
            out.append({"id": sig, "link": links[0], "signature": sig, "task": t.get("task", "")})
        return out
    except Exception as e:
        await log_error("flyer", "get_tasks", str(e))
    return []


async def check_flyer(signature):
    """Нормализованный статус: complete / incomplete / closed / None."""
    if not flyer or not signature:
        return None
    try:
        raw = await flyer.check_task(signature=signature)
    except Exception as e:
        await log_error("flyer", "check", str(e))
        return None
    st = str(raw or "").strip().lower()
    if st in SUB_OK_STATUSES:
        return "complete"
    if st in TERMINAL_CHECK_REASONS:
        return "closed"
    if st in ("incomplete", "abort", "not_completed", "pending", ""):
        return "incomplete"
    return st


# ========== API: MGRAM ==========
async def get_mgram(user_id):
    if not MGRAM_API_KEY:
        return []
    s = await http()
    try:
        async with s.post(
            "https://api.mgram.biz/tasks",
            json={"user_id": int(user_id), "limit": min(await get_max_sponsors(), 10)},
            headers={"Authorization": f"Bearer {MGRAM_API_KEY}", "Content-Type": "application/json"}
        ) as r:
            if r.status != 200:
                return []
            d = await r.json()
            data = d.get("data") or {}
            if data.get("skip"):
                return []
            out = []
            for t in data.get("tasks") or []:
                if t.get("status") == "completed":
                    continue
                link = t.get("link")
                aid = t.get("id")
                if link and aid is not None:
                    out.append({"id": aid, "link": link})
            return out
    except Exception as e:
        await log_error("mgram", "fetch", str(e))
    return []


async def check_mgram(user_id):
    if not MGRAM_API_KEY:
        return False
    s = await http()
    try:
        async with s.post(
            "https://api.mgram.biz/tasks/check",
            json={"user_id": int(user_id)},
            headers={"Authorization": f"Bearer {MGRAM_API_KEY}", "Content-Type": "application/json"}
        ) as r:
            if r.status != 200:
                return False
            d = await r.json()
            return bool((d.get("data") or {}).get("skip"))
    except Exception as e:
        await log_error("mgram", "check", str(e))
    return False


# ========== API: TRAFSLY ==========
async def get_trafsly(user):
    if not TRAFSLY_API_KEY:
        return []
    s = await http()
    try:
        payload = {
            "user_id": int(user.id),
            "first_name": getattr(user, "first_name", "") or "",
            "username": getattr(user, "username", "") or "",
            "language_code": getattr(user, "language_code", None) or "ru",
            "is_premium": bool(getattr(user, "is_premium", False)),
        }
        async with s.post(
            "https://api.trafsly.com/api/v1/get-sponsors",
            json=payload,
            headers={"Auth": TRAFSLY_API_KEY, "Content-Type": "application/json"}
        ) as r:
            if r.status != 200:
                return []
            d = await r.json()
            out = []
            for x in d.get("sponsors") or []:
                if x.get("status") in ("subscribed", "notgetted", "completed"):
                    continue
                link = x.get("link")
                aid = x.get("ads_id") or x.get("id")
                if link and aid is not None:
                    out.append({
                        "id": str(aid),
                        "link": link,
                        "source": x.get("source"),
                        "provider_pool": x.get("provider_pool")
                    })
            return out
    except Exception as e:
        await log_error("trafsly", "fetch", str(e))
    return []


async def check_trafsly(user_id, ads_id, source=None, provider_pool=None):
    """Возвращает (подписан, закрыто). Закрыто = задание больше не будет оплачено."""
    if not TRAFSLY_API_KEY or not ads_id:
        return False, False
    s = await http()
    try:
        payload = {"user_id": int(user_id), "ads_id": str(ads_id)}
        if source:
            payload["source"] = source
        if provider_pool:
            payload["provider_pool"] = provider_pool
        async with s.post(
            "https://api.trafsly.com/api/v1/confirm-subscription",
            json=payload,
            headers={"Auth": TRAFSLY_API_KEY, "Content-Type": "application/json"}
        ) as r:
            if r.status != 200:
                return False, False
            d = await r.json()
            if d.get("subscribed") is True or d.get("status") == "subscribed":
                return True, False
            credit = str(d.get("credit_status") or "").lower()
            reason = str(d.get("message") or "").lower()
            closed = credit in TERMINAL_CHECK_REASONS or any(x in reason for x in TERMINAL_CHECK_TEXT)
            if closed:
                await log_error("trafsly", "closed_offer", f"ads_id={ads_id} {credit} {reason[:80]}")
            return False, closed
    except Exception as e:
        await log_error("trafsly", "check", str(e))
    return False, False


# ========== API: BOTOHUB ==========
def _extract_botohub_items(d):
    if not isinstance(d, dict):
        return []
    if d.get("skip") or d.get("completed"):
        return []
    for field in ("tasks", "sponsors", "result", "results", "data", "items", "links"):
        v = d.get(field)
        if isinstance(v, list):
            return v
    return []


async def get_botohub(user_id):
    """BotoHub: /get-tasks-extended отдаёт объекты с completed по каждому спонсору и флаг fake."""
    if not BOTOHUB_API_KEY:
        return [], False
    s = await http()
    try:
        async with s.post(
            "https://botohub.me/get-tasks-extended",
            json={"chat_id": int(user_id)},
            headers={"Auth": BOTOHUB_API_KEY, "Content-Type": "application/json"}
        ) as r:
            if r.status == 401:
                await log_error("botohub", "unauthorized", "неверный токен")
                return [], False
            if r.status != 200:
                await log_error("botohub", "fetch_http", f"HTTP {r.status}")
                return [], False
            d = await r.json()
            fake = bool(d.get("fake"))
            if d.get("skip") or d.get("completed"):
                return [], fake
            out = []
            for t in d.get("tasks") or []:
                if not isinstance(t, dict):
                    continue
                if t.get("completed"):
                    continue
                link = t.get("url") or t.get("link")
                if not link:
                    continue
                out.append({"id": t.get("resource_id") or link, "link": link,
                            "price": t.get("price")})
            return out, fake
    except Exception as e:
        await log_error("botohub", "fetch", str(e))
    return [], False


async def check_botohub(user_id):
    """Возвращает (всё_выполнено, аккаунт_помечен_фейком)."""
    if not BOTOHUB_API_KEY:
        return False, False
    s = await http()
    try:
        async with s.post(
            "https://botohub.me/get-tasks-extended",
            json={"chat_id": int(user_id)},
            headers={"Auth": BOTOHUB_API_KEY, "Content-Type": "application/json"}
        ) as r:
            if r.status != 200:
                return False, False
            d = await r.json()
            return bool(d.get("completed") or d.get("skip")), bool(d.get("fake"))
    except Exception as e:
        await log_error("botohub", "check", str(e))
    return False, False
    s = await http()
    try:
        async with s.post(
            "https://botohub.me/get-tasks",
            json={"chat_id": int(user_id)},
            headers={"Auth": BOTOHUB_API_KEY, "Content-Type": "application/json"}
        ) as r:
            if r.status != 200:
                return None
            d = await r.json()
            if d.get("skip") or d.get("completed"):
                return set()
            items = _extract_botohub_items(d)
            remaining_ids = set()
            for t in items:
                if isinstance(t, str):
                    remaining_ids.add(t)
                elif isinstance(t, dict):
                    link = t.get("link") or t.get("url") or t.get("target_link") or t.get("target")
                    aid = t.get("id") or t.get("task_id") or t.get("assignment_id") or link
                    if aid is not None:
                        remaining_ids.add(str(aid))
                    if link is not None:
                        remaining_ids.add(str(link))
            return remaining_ids
    except Exception as e:
        await log_error("botohub", "check", str(e))
    return None


# ========== API: BRIZAHUB ==========
async def get_brizahub(user_id):
    if not BRIZAHUB_API_KEY:
        return []
    s = await http()
    try:
        limit = max(1, min(await get_max_sponsors(), 10))
        async with s.post(
            "https://api.brizahub.com/v1/tasks",
            json={"user_id": int(user_id), "limit": limit},
            headers={"Authorization": f"Bearer {BRIZAHUB_API_KEY}", "Content-Type": "application/json"}
        ) as r:
            if r.status != 200:
                return []
            d = await r.json()
            out = []
            for t in d.get("tasks") or []:
                tid = t.get("task_id") if t.get("task_id") is not None else t.get("id")
                link = t.get("link") or t.get("url")
                if tid is not None and link:
                    out.append({
                        "id": str(tid),
                        "link": str(link).strip(),
                        "type": t.get("type"),
                    })
            return out
    except Exception as e:
        await log_error("brizahub", "fetch", str(e))
    return []


async def check_brizahub(user_id, task_ids):
    """Возвращает (выполненные_id, закрытые_id)."""
    if not BRIZAHUB_API_KEY or not task_ids:
        return set(), set()
    s = await http()
    try:
        norm_ids = [int(x) if str(x).isdigit() else str(x) for x in task_ids]
        async with s.post(
            "https://api.brizahub.com/v1/tasks/check",
            json={"user_id": int(user_id), "task_ids": norm_ids},
            headers={"Authorization": f"Bearer {BRIZAHUB_API_KEY}", "Content-Type": "application/json"}
        ) as r:
            if r.status != 200:
                return set(), set()
            d = await r.json()
            completed, closed = set(), set()
            for item in d.get("results") or []:
                tid = item.get("task_id") if item.get("task_id") is not None else item.get("id")
                status = str(item.get("status") or "").lower()
                if tid is None:
                    continue
                if status in TERMINAL_CHECK_REASONS:
                    closed.add(str(tid))
                elif status and status not in INCOMPLETE_STATUSES:
                    completed.add(str(tid))
            return completed, closed
    except Exception as e:
        await log_error("brizahub", "check", str(e))
    return set(), set()


# ========== СБОР (с учётом выключенных) ==========
async def collect_sponsors(user):
    uid = user.id
    lang = getattr(user, "language_code", None) or "ru"
    reward = await get_reward()
    enabled = await get_enabled_services()

    async def _call(name, coro):
        if name in enabled:
            return await coro
        return []

    results = await asyncio.gather(
        _call("piarflow", get_piarflow(user)),
        _call("flowly", get_flowly(user)),
        _call("flyer", fetch_flyer(uid, lang)),
        _call("mgram", get_mgram(uid)),
        _call("trafsly", get_trafsly(user)),
        _call("botohub", get_botohub(uid)),
        _call("brizahub", get_brizahub(uid)),
        return_exceptions=True,
    )

    piarflow, flowly, flyer_, mgram, trafsly, botohub, brizahub = results
    botohub_fake = False
    if isinstance(botohub, tuple):
        items, botohub_fake = botohub
        botohub = items if isinstance(items, list) else []
    if botohub_fake:
        await log_error("botohub", "fake_account", f"user={uid} помечен фейком")
        await notify_admin(
            f"🚨 <b>Антифрод Botohub</b>\n👤 {user_display(uid, getattr(user, 'username', None))}\n"
            f"Аккаунт помечен фейком, задания Botohub больше не выдаются."
        )

    if isinstance(piarflow, list):
        for x in piarflow:
            if x.get("link"):
                await save_sponsor(uid, "piarflow", x["link"], x["link"], reward,
                                   provider_price=x.get("price"))
    if isinstance(flowly, list):
        for x in flowly:
            if x.get("link"):
                await save_sponsor(uid, "flowly", x["link"], x["link"], reward,
                                   task_type=x.get("name"), provider_price=x.get("price"))
    if isinstance(flyer_, list):
        for x in flyer_:
            if x.get("link") and x.get("id"):
                await save_sponsor(uid, "flyer", str(x["id"]), x["link"], reward,
                                   signature=x.get("signature"), task_type=x.get("task"),
                                   provider_price=x.get("price"))
    if isinstance(mgram, list):
        for x in mgram:
            if x.get("link") and x.get("id") is not None:
                await save_sponsor(uid, "mgram", str(x["id"]), x["link"], reward,
                                   provider_price=x.get("price"))
    if isinstance(trafsly, list):
        for x in trafsly:
            if x.get("link") and x.get("id") is not None:
                await save_sponsor(uid, "trafsly", str(x["id"]), x["link"], reward,
                                   signature=x.get("source"), provider_pool=x.get("provider_pool"),
                                   provider_price=x.get("price"))
    if isinstance(botohub, list):
        for t in botohub:
            link = None
            aid = None
            if isinstance(t, str):
                link, aid = t, t
            elif isinstance(t, dict):
                link = t.get("link") or t.get("url") or t.get("target_link") or t.get("target")
                aid = t.get("id") or t.get("task_id") or t.get("assignment_id") or link
            if link:
                await save_sponsor(uid, "botohub", str(aid) if aid is not None else link, link, reward,
                                   provider_price=t.get("price") if isinstance(t, dict) else None)
    if isinstance(brizahub, list):
        for x in brizahub:
            if x.get("link") and x.get("id") is not None:
                await save_sponsor(uid, "brizahub", str(x["id"]), x["link"], reward,
                                   task_type=x.get("type"), provider_price=x.get("price"))


# ========== ПРОВЕРКА (с учётом выключенных) ==========
async def _task_reward(user_id, service, aid):
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow(
            "SELECT reward FROM sponsor_tasks WHERE user_id=$1 AND service=$2 AND assignment_id=$3",
            user_id, service, str(aid)
        )
        return row["reward"] if row else 0.0


async def check_all(user_id):
    tasks = await pending_tasks(user_id)
    if not tasks:
        return 0, 0.0, 0

    enabled = await get_enabled_services()

    pf, fl, mg, tr, bh, br = [], [], [], [], [], []
    flowly_pending = []
    link_map, task_type_map = {}, {}

    for service, aid, link, reward, sig, task_type, _, pool_ in tasks:
        if service not in enabled:
            continue
        link_map[aid] = link
        task_type_map[aid] = task_type
        if service == "piarflow" and link:
            pf.append(link)
        elif service == "flyer" and sig:
            fl.append((aid, sig))
        elif service == "mgram" and aid:
            mg.append(aid)
        elif service == "trafsly" and aid:
            tr.append((aid, sig, pool_))
        elif service == "botohub" and aid:
            bh.append((aid, link, reward))
        elif service == "brizahub" and aid:
            br.append(aid)
        elif service == "flowly":
            flowly_pending.append((aid, link, task_type))

    done_count, done_sum, skipped_count, new_subs = 0, 0.0, 0, []

    # 1. Piarflow
    if pf:
        for r in await check_piarflow(user_id, pf):
            st = r.get("status")
            lnk = r.get("link")
            if st == "subscribed" and lnk:
                if await mark_subscribed(user_id, "piarflow", lnk):
                    rw = await _task_reward(user_id, "piarflow", lnk)
                    await add_balance(user_id, rw)
                    done_count += 1
                    done_sum += rw
                    new_subs.append(("piarflow", lnk, rw, lnk, None))
            elif st == "not_counted" and lnk:
                await expire_task(user_id, "piarflow", lnk, "not_counted")
                skipped_count += 1

    # 2. MGRAM
    if mg:
        if await check_mgram(user_id):
            pool = await get_pool()
            async with pool.acquire() as db:
                rows = await db.fetch(
                    "SELECT assignment_id, reward FROM sponsor_tasks WHERE user_id=$1 AND service='mgram' AND status!='subscribed'",
                    user_id
                )
                total_rw = sum(r["reward"] for r in rows)
                await db.execute("UPDATE sponsor_tasks SET status='subscribed' WHERE user_id=$1 AND service='mgram' AND status!='subscribed'", user_id)
            for r in rows:
                done_count += 1
                done_sum += r["reward"]
                new_subs.append(("mgram", r["assignment_id"], r["reward"], link_map.get(r["assignment_id"]), None))
            if total_rw > 0:
                await add_balance(user_id, total_rw)

    # 3. Trafsly
    if tr:
        for pos in range(0, len(tr), 4):
            chunk = tr[pos:pos + 4]
            results = await asyncio.gather(
                *(check_trafsly(user_id, aid, src, pp) for aid, src, pp in chunk),
                return_exceptions=True,
            )
            for (aid, src, pp), res in zip(chunk, results):
                if isinstance(res, Exception):
                    continue
                ok, closed = res
                if ok:
                    if await mark_subscribed(user_id, "trafsly", aid):
                        rw = await _task_reward(user_id, "trafsly", aid)
                        await add_balance(user_id, rw)
                        done_count += 1
                        done_sum += rw
                        new_subs.append(("trafsly", aid, rw, link_map.get(aid), None))
                elif closed:
                    await expire_task(user_id, "trafsly", aid, "closed_offer")

    # 4. Botohub
    if bh:
        bh_done, bh_fake = await check_botohub(user_id)
        if bh_fake:
            await log_error("botohub", "fake_account", f"user={user_id}")
        if bh_done:
            for aid, link, rw in bh:
                if await mark_subscribed(user_id, "botohub", aid):
                    await add_balance(user_id, rw)
                    done_count += 1
                    done_sum += rw
                    new_subs.append(("botohub", aid, rw, link, None))

    # 5. Flyer
    for aid, sig in fl:
        res_fl = await check_flyer(sig)
        if res_fl == "complete":
            if await mark_subscribed(user_id, "flyer", aid):
                rw = await _task_reward(user_id, "flyer", aid)
                await add_balance(user_id, rw)
                done_count += 1
                done_sum += rw
                new_subs.append(("flyer", aid, rw, link_map.get(aid), task_type_map.get(aid)))
        elif res_fl == "closed":
            await expire_task(user_id, "flyer", aid, "task_closed")

    # 6. Flowly
    if flowly_pending:
        status, offers_map = await check_flowly(user_id)
        total_rw = 0.0
        for aid, link, tt in flowly_pending:
            if status is None:
                # Общий запрос не ответил — проверяем оффер отдельно.
                ok, closed = await check_flowly_offer(user_id, link)
                if closed:
                    await expire_task(user_id, "flowly", aid, "offer_unavailable")
                if not ok:
                    continue
            else:
                is_sub = (status == "ok") or (offers_map.get(link) is True) or (link not in offers_map)
                if not is_sub:
                    continue
            if await mark_subscribed(user_id, "flowly", aid):
                rw = await _task_reward(user_id, "flowly", aid)
                total_rw += rw
                done_count += 1
                done_sum += rw
                new_subs.append(("flowly", aid, rw, link, tt))
        if total_rw > 0:
            await add_balance(user_id, total_rw)

    # 7. Brizahub
    if br:
        completed_br, closed_br = await check_brizahub(user_id, br)
        for aid in br:
            if str(aid) in closed_br:
                await expire_task(user_id, "brizahub", aid, "task_closed")
                continue
            if str(aid) in completed_br:
                if await mark_subscribed(user_id, "brizahub", aid):
                    rw = await _task_reward(user_id, "brizahub", aid)
                    await add_balance(user_id, rw)
                    done_count += 1
                    done_sum += rw
                    new_subs.append(("brizahub", aid, rw, link_map.get(aid), task_type_map.get(aid)))

    # Начисление рефереру и проверка этапов
    if done_count > 0:
        pool = await get_pool()
        async with pool.acquire() as db:
            row = await db.fetchrow("SELECT referrer_id, username FROM users WHERE user_id=$1", user_id)
        if row and row["referrer_id"] and row["referrer_id"] != user_id:
            ref_id = row["referrer_id"]
            ref_total = (await get_ref_bonus()) * done_count
            if ref_total > 0:
                await add_balance(ref_id, ref_total)
                await add_referred_earned(ref_id, ref_total)
                await notify_referrer(ref_id, row["username"] or "", done_count, ref_total)
            await check_ref_milestones(ref_id)

    if new_subs:
        await notify_admin_new_subs(user_id, new_subs)
    return done_count, done_sum, skipped_count


# ========== ВОРКЕРЫ (ТОЛЬКО LAZY WATCH) ==========
async def lazy_worker():
    await asyncio.sleep(60)
    while True:
        try:
            pool = await get_pool()
            async with pool.acquire() as db:
                rows = await db.fetch("SELECT user_id, referrer_id, created_at, last_notified, admin_notified FROM lazy_watch")
            for r in rows:
                uid = r["user_id"]
                try:
                    total = await count_total_subs(uid)
                    if total >= LAZY_THRESHOLD:
                        await remove_lazy_watch(uid)
                        continue
                    if await pending_count(uid) == 0:
                        continue
                    if time.time() - (r["last_notified"] or 0) < LAZY_INTERVAL:
                        continue
                    if await notify_lazy_user(uid):
                        pool2 = await get_pool()
                        async with pool2.acquire() as db:
                            await db.execute("UPDATE lazy_watch SET last_notified=$1 WHERE user_id=$2", time.time(), uid)
                        if not r["admin_notified"]:
                            mins = int((time.time() - (r["created_at"] or time.time())) / 60)
                            await notify_admin_lazy(uid, total, mins)
                            pool3 = await get_pool()
                            async with pool3.acquire() as db:
                                await db.execute("UPDATE lazy_watch SET admin_notified=TRUE WHERE user_id=$1", uid)
                except Exception as e:
                    logging.error(f"lazy check {uid}: {e}")
                await asyncio.sleep(0.3)
            await asyncio.sleep(LAZY_INTERVAL)
        except Exception as e:
            logging.error(f"lazy_worker: {e}")
            await asyncio.sleep(120)


# ========== ДИАГНОСТИКА ==========
async def diagnose_service(name, key, checker):
    if not key:
        return f"❌ <b>{name}</b> — ключ не задан"
    t0 = time.time()
    try:
        res = await checker()
        dt = int((time.time() - t0) * 1000)
        if res.get("error"):
            return f"❌ <b>{name}</b> — {res['error']} ({dt}мс)"
        cnt, extra = res.get("count", 0), res.get("extra", "")
        if cnt > 0:
            return f"✅ <b>{name}</b> — {cnt} заданий ({dt}мс){extra}"
        return f"🟡 <b>{name}</b> — 0 заданий ({dt}мс){extra}"
    except Exception as e:
        dt = int((time.time() - t0) * 1000)
        return f"❌ <b>{name}</b> — {escape_html(str(e)[:100])} ({dt}мс)"


async def _diag_piarflow():
    s = await http()
    async with s.post(
        "https://piarflow.com/v1/sponsors",
        json={"user_id": ADMIN_ID, "chat_id": ADMIN_ID, "max_sponsors": 5, "language_code": "ru"},
        headers={"Authorization": f"Bearer {PIARFLOW_API_KEY}", "Content-Type": "application/json"}
    ) as r:
        body = await r.text()
        if r.status == 404:
            return {"count": 0, "extra": " (нет офферов)"}
        if r.status != 200:
            return {"error": f"HTTP {r.status}", "count": 0}
        d = json.loads(body)
        if d.get("status") == "ok":
            return {"count": len(d.get("sponsors") or [])}
        return {"error": d.get("message", "unknown"), "count": 0}


async def _diag_mgram():
    if not MGRAM_API_KEY:
        return {"error": "ключ не задан", "count": 0}
    s = await http()
    async with s.post(
        "https://api.mgram.biz/tasks",
        json={"user_id": ADMIN_ID, "limit": 3},
        headers={"Authorization": f"Bearer {MGRAM_API_KEY}", "Content-Type": "application/json"}
    ) as r:
        body = await r.text()
        if r.status != 200:
            return {"error": f"HTTP {r.status}", "count": 0}
        d = json.loads(body)
        data = d.get("data") or {}
        if data.get("skip"):
            return {"count": 0, "extra": " (всё выполнено)"}
        return {"count": len([t for t in data.get("tasks") or [] if t.get("status") != "completed"])}


async def _diag_flowly():
    if not FLOWLY_API_KEY:
        return {"error": "ключ не задан", "count": 0}
    try:
        s = await http()
        async with s.post(
            "https://flowly.guru/api/v1/offers",
            headers={"Auth": FLOWLY_API_KEY, "Content-Type": "application/json"},
            json={"tg_user_id": ADMIN_ID, "lang": "ru", "is_premium": False},
            timeout=aiohttp.ClientTimeout(total=FLOWLY_TIMEOUT)
        ) as r:
            if r.status != 200:
                return {"error": f"HTTP {r.status}", "count": 0}
            d = await r.json()
            offers = [o for o in d.get("offers") or [] if not o.get("subscribed")]
            if not offers:
                return {"count": 0, "extra": " (всё выполнено)"}
            return {"count": len(offers)}
    except asyncio.TimeoutError:
        return {"error": "timeout", "count": 0}


async def _diag_flyer():
    if not flyer:
        return {"error": "flyerapi не подключён", "count": 0}
    tasks = await flyer.get_tasks(user_id=ADMIN_ID, language_code="ru", limit=5)
    if not tasks:
        return {"count": 0}
    return {"count": len([t for t in tasks if t.get("status") in INCOMPLETE_STATUSES])}


async def _diag_trafsly():
    if not TRAFSLY_API_KEY:
        return {"error": "ключ не задан", "count": 0}
    s = await http()
    async with s.post(
        "https://api.trafsly.com/api/v1/get-sponsors",
        json={"user_id": ADMIN_ID, "language_code": "ru"},
        headers={"Auth": TRAFSLY_API_KEY, "Content-Type": "application/json"}
    ) as r:
        body = await r.text()
        if r.status != 200:
            return {"error": f"HTTP {r.status}", "count": 0}
        d = json.loads(body)
        return {"count": len(d.get("sponsors") or [])}


async def _diag_botohub():
    if not BOTOHUB_API_KEY:
        return {"error": "ключ не задан", "count": 0}
    s = await http()
    async with s.post(
        "https://botohub.me/get-tasks-extended",
        json={"chat_id": ADMIN_ID},
        headers={"Auth": BOTOHUB_API_KEY, "Content-Type": "application/json"}
    ) as r:
        body = await r.text()
        if r.status == 401:
            return {"error": "неверный токен", "count": 0}
        if r.status != 200:
            return {"error": f"HTTP {r.status}", "count": 0}
        d = json.loads(body)
        fake_note = " (аккаунт помечен фейком)" if d.get("fake") else ""
        if d.get("skip") or d.get("completed"):
            return {"count": 0, "extra": " (всё выполнено)" + fake_note}
        tasks = [t for t in (d.get("tasks") or []) if isinstance(t, dict) and not t.get("completed")]
        return {"count": len(tasks), "extra": fake_note}


async def _diag_brizahub():
    if not BRIZAHUB_API_KEY:
        return {"error": "ключ не задан", "count": 0}
    s = await http()
    async with s.post(
        "https://api.brizahub.com/v1/tasks",
        json={"user_id": ADMIN_ID, "limit": 3},
        headers={"Authorization": f"Bearer {BRIZAHUB_API_KEY}", "Content-Type": "application/json"}
    ) as r:
        body = await r.text()
        if r.status != 200:
            return {"error": f"HTTP {r.status}", "count": 0}
        d = json.loads(body)
        tasks = [t for t in (d.get("tasks") or []) if (t.get("task_id") is not None or t.get("id") is not None) and (t.get("link") or t.get("url"))]
        return {"count": len(tasks)}


async def run_diagnostics():
    enabled = await get_enabled_services()
    checks = []
    mapping = [
        ("Piarflow", "piarflow", PIARFLOW_API_KEY, _diag_piarflow),
        ("Flowly", "flowly", FLOWLY_API_KEY, _diag_flowly),
        ("Flyer", "flyer", FLYER_API_KEY, _diag_flyer),
        ("MGRAM", "mgram", MGRAM_API_KEY, _diag_mgram),
        ("Trafsly", "trafsly", TRAFSLY_API_KEY, _diag_trafsly),
        ("Botohub", "botohub", BOTOHUB_API_KEY, _diag_botohub),
        ("Brizahub", "brizahub", BRIZAHUB_API_KEY, _diag_brizahub),
    ]
    for name, key, api, fn in mapping:
        if key not in enabled:
            checks.append(f"⏸ <b>{name}</b> — выключен")
        else:
            checks.append(await diagnose_service(name, api, fn))
    return f"🔎 <b>Диагностика</b>\n🆔 <code>{ADMIN_ID}</code>\n\n" + "\n".join(checks)


async def get_recent_errors(hours=3):
    pool = await get_pool()
    async with pool.acquire() as db:
        return await db.fetch(
            "SELECT service, error_type, message, created_at FROM error_log WHERE created_at > $1 ORDER BY created_at DESC LIMIT 30",
            time.time() - hours * 3600
        )


async def get_top_by_balance(limit=15):
    pool = await get_pool()
    async with pool.acquire() as db:
        return await db.fetch(
            "SELECT user_id, username, balance FROM users WHERE blocked = FALSE ORDER BY balance DESC LIMIT $1",
            limit
        )


async def get_top_by_refs(limit=15):
    pool = await get_pool()
    async with pool.acquire() as db:
        return await db.fetch(
            """SELECT u.user_id, u.username,
               (SELECT COUNT(*) FROM users r WHERE r.referrer_id = u.user_id) AS refs_count
               FROM users u WHERE u.blocked = FALSE ORDER BY refs_count DESC, u.user_id ASC LIMIT $1""",
            limit
        )


# ========== КЛАВИАТУРЫ ==========
def user_menu():
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="⭐ Получить"), KeyboardButton(text="💰 Мои звёзды")],
            [KeyboardButton(text="💸 Вывести"), KeyboardButton(text="👥 Рефералы")],
            [KeyboardButton(text="🎁 Бонус"), KeyboardButton(text="🎟 Промокод")],
        ],
        resize_keyboard=True,
        is_persistent=True
    )


def admin_reply_menu():
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="⭐ Получить"), KeyboardButton(text="💰 Мои звёзды")],
            [KeyboardButton(text="💸 Вывести"), KeyboardButton(text="👥 Рефералы")],
            [KeyboardButton(text="🎁 Бонус"), KeyboardButton(text="🛠 Админка")],
        ],
        resize_keyboard=True,
        is_persistent=True
    )


def get_menu(user_id):
    return admin_reply_menu() if user_id == ADMIN_ID else user_menu()


def sponsors_kb(links):
    kb = InlineKeyboardBuilder()
    for i, link in enumerate(links, 1):
        kb.button(text=f"🔗 {i}", url=link)
    kb.button(text="✅ Я подписался — проверить", callback_data="check_subs")
    rows = [2] * (len(links) // 2)
    if len(links) % 2:
        rows.append(1)
    rows.append(1)
    kb.adjust(*rows)
    return kb.as_markup()


def promo_kb():
    kb = InlineKeyboardBuilder()
    kb.button(text="⬅️ Назад", callback_data="promo_cancel")
    return kb.as_markup()


def admin_menu():
    kb = InlineKeyboardBuilder()
    kb.button(text="💰 Награда", callback_data="adm_reward")
    kb.button(text="👥 Макс спонсоров", callback_data="adm_max")
    kb.button(text="💸 Заявки", callback_data="adm_withdraws")
    kb.button(text="📊 Статистика", callback_data="adm_stats")
    kb.button(text="🏆 Топ игроков", callback_data="adm_top")
    kb.button(text="🔎 Найти юзера", callback_data="adm_find")
    kb.button(text="💎 Начислить", callback_data="adm_give")
    kb.button(text="🎁 Создать промокод", callback_data="adm_promo_create")
    kb.button(text="📢 Рассылка", callback_data="adm_broadcast")
    kb.button(text="💸 Мин. вывод", callback_data="adm_minw")
    kb.button(text="👥 Реф-бонус", callback_data="adm_refb")
    kb.button(text="📊 Диагностика", callback_data="adm_diag")
    kb.button(text="🔌 Сервисы", callback_data="adm_services")
    kb.button(text="🎚 Порядок спонсоров", callback_data="adm_priority")
    kb.button(text="🩺 Почему не засчитало", callback_data="adm_why")
    kb.adjust(3, 3, 3, 3, 2, 1)
    return kb.as_markup()


def services_menu_kb(enabled_map):
    kb = InlineKeyboardBuilder()
    for s in SERVICES_ALL:
        emoji = "✅" if enabled_map.get(s) else "❌"
        kb.button(text=f"{emoji} {s}", callback_data=f"svc_toggle_{s}")
    kb.button(text="⬅️ Назад", callback_data="svc_back")
    kb.adjust(2, 2, 2, 1)
    return kb.as_markup()


def diag_kb():
    kb = InlineKeyboardBuilder()
    kb.button(text="🔍 Проверить сервисы", callback_data="diag_services")
    kb.button(text="⚠️ Ошибки за 3ч", callback_data="diag_errors")
    kb.button(text="⬅️ Назад", callback_data="diag_back")
    kb.adjust(2, 1)
    return kb.as_markup()


def top_kb():
    kb = InlineKeyboardBuilder()
    kb.button(text="💰 По звёздам", callback_data="top_balance")
    kb.button(text="👥 По рефералам", callback_data="top_refs")
    kb.button(text="⬅️ Назад", callback_data="top_back")
    kb.adjust(2, 1)
    return kb.as_markup()


def wd_kb(wid):
    kb = InlineKeyboardBuilder()
    kb.button(text="✅ Подтвердить", callback_data=f"wd_done_{wid}")
    kb.button(text="❌ Отклонить", callback_data=f"wd_decl_{wid}")
    kb.adjust(2)
    return kb.as_markup()


# ========== ВЫДАЧА СПОНСОРОВ ==========
async def issue_sponsors_message(user, chat_id, delete_msg_id=None, clean=True, header_note=None):
    uid = user.id
    if clean:
        await clear_pending_tasks(uid)
        await collect_sponsors(user)
    all_links = await pending_links(uid, limit=await get_max_sponsors())
    if not all_links:
        if delete_msg_id:
            try:
                await bot.delete_message(chat_id, delete_msg_id)
            except Exception:
                pass
        return False, "😕 <b>Заданий пока нет.</b>\n\nЗагляни через 15-20 минут — мы добавляем новых спонсоров ⭐"

    reward = await get_reward()
    total_reward = reward * len(all_links)
    min_wd = await get_min_withdraw()
    nick = pick_nickname()

    prefix = f"{header_note}\n\n" if header_note else ""
    text = (
        f"{prefix}"
        f"⭐ <b>{nick.capitalize()}, тебе доступно {len(all_links)} заданий!</b>\n\n"
        f"💎 Шанс получить <b>{fmt_money(total_reward)}⭐</b> за минуту!\n\n"
        f"━━━━━━━━━━━━━━━\n"
        f"⭐ За спонсора: <b>{fmt_money(reward)}⭐</b>\n"
        f"⚡ Награда сразу\n"
        f"📤 Минимум: <b>{fmt_money(min_wd)}⭐</b>\n"
        f"━━━━━━━━━━━━━━━\n\n"
        f"1️⃣ Жми на кнопки → подпишись\n2️⃣ Жми «✅ Проверить»\n3️⃣ Получи ⭐ на баланс 🎉\n\n"
        f"<i>💡 Чем больше — тем больше! Не пропускай ни одного 👇</i>"
    )
    if delete_msg_id:
        try:
            await bot.delete_message(chat_id, delete_msg_id)
        except Exception:
            pass
    try:
        sent = await bot.send_message(chat_id, text, reply_markup=sponsors_kb(all_links), disable_web_page_preview=True)
        await set_sponsors_msg_id(uid, sent.message_id)
    except Exception as e:
        await log_error("bot", "send_sponsors", str(e))
        return False, "❌ Ошибка отправки."
    return True, None


# ========== ХЭНДЛЕРЫ ==========
@dp.message(CommandStart())
async def start_cmd(msg: types.Message):
    args = msg.text.split()
    ref_id = None
    if len(args) > 1 and args[1].startswith("ref"):
        try:
            ref_id = int(args[1].replace("ref", ""))
        except Exception:
            pass
    un = msg.from_user.username or ""
    is_new = await register_user(msg.from_user.id, ref_id, un)
    u_check = await get_user(msg.from_user.id)
    if u_check and u_check["blocked"]:
        await msg.answer("🚫 <b>Ты заблокирован.</b>")
        return
    if is_new and ref_id:
        await add_lazy_watch(msg.from_user.id, ref_id)
    nick = pick_nickname()
    try:
        loading = await msg.answer(f"⏳ <b>Собираю спонсоров, {nick}…</b>")
    except Exception:
        loading = None
    ok, err = await issue_sponsors_message(
        msg.from_user,
        msg.chat.id,
        delete_msg_id=loading.message_id if loading else None,
        clean=True
    )
    if is_new:
        try:
            services_map = await pending_by_service(msg.from_user.id)
            await notify_admin_new_user(
                msg.from_user.id,
                f"@{un}" if un else "",
                msg.from_user.full_name or "",
                sum(services_map.values()),
                services_map,
                ref_id
            )
        except Exception as e:
            logging.error(f"notify: {e}")
    if not ok:
        await msg.answer(err, reply_markup=get_menu(msg.from_user.id))


@dp.message(Command("admin"))
async def cmd_admin(msg: types.Message):
    if msg.from_user.id != ADMIN_ID:
        return
    await msg.answer("🛠 <b>Админ-панель</b>", reply_markup=admin_menu())


@dp.message(F.text == "🛠 Админка")
async def msg_admin_panel(msg: types.Message):
    if msg.from_user.id != ADMIN_ID:
        return
    await msg.answer("🛠 <b>Админ-панель</b>", reply_markup=admin_menu())


@dp.message(F.text == "⭐ Получить")
async def msg_earn(msg: types.Message):
    await update_username(msg.from_user.id, msg.from_user.username)
    nick = pick_nickname()
    try:
        loading = await msg.answer(f"⏳ <b>Собираю спонсоров, {nick}…</b>")
    except Exception:
        loading = None
    ok, err = await issue_sponsors_message(
        msg.from_user,
        msg.chat.id,
        delete_msg_id=loading.message_id if loading else None,
        clean=True
    )
    if not ok:
        await msg.answer(err, reply_markup=get_menu(msg.from_user.id))


@dp.message(F.text == "💰 Мои звёзды")
async def msg_balance(msg: types.Message):
    u = await get_user(msg.from_user.id)
    bal = u["balance"] if u else 0
    min_wd = await get_min_withdraw()
    nick = pick_nickname()
    await msg.answer(
        f"💰 <b>Мои звёзды, {nick}</b>\n\n"
        f"⭐ Доступно: <b>{fmt_money(bal)}⭐</b>\n"
        f"📤 Минимум: <b>{fmt_money(min_wd)}⭐</b>",
        reply_markup=get_menu(msg.from_user.id)
    )


@dp.message(F.text == "🎁 Бонус")
async def msg_daily_bonus(msg: types.Message):
    uid = msg.from_user.id
    u = await get_user(uid)
    if not u:
        return
    subs = await count_total_subs(uid)
    if subs < 1:
        await msg.answer(
            "🎁 <b>Ежедневный бонус</b>\n\n"
            "⚠️ Чтобы забирать ежедневный бонус, выполни хотя бы <b>1 задание</b> в разделе «⭐ Получить»!",
            reply_markup=get_menu(uid)
        )
        return

    now = time.time()
    last_at = u["last_daily_at"] or 0
    streak = u["daily_streak"] or 0
    elapsed = now - last_at

    if elapsed < 86400:
        left_sec = int(86400 - elapsed)
        hrs, rem = divmod(left_sec, 3600)
        mins = rem // 60
        await msg.answer(
            f"⏳ <b>Бонус уже получен!</b>\n\n"
            f"🔥 Твоя серия: <b>{streak} дн.</b>\n"
            f"🕒 Следующий бонус через: <b>{hrs}ч {mins}мин</b>",
            reply_markup=get_menu(uid)
        )
        return

    new_streak = (streak + 1) if (last_at > 0 and elapsed < 172800) else 1
    reward_idx = min(new_streak - 1, len(DAILY_REWARDS) - 1)
    bonus = DAILY_REWARDS[reward_idx]

    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute(
            "UPDATE users SET balance = balance + $1, daily_streak = $2, last_daily_at = $3 WHERE user_id = $4",
            bonus, new_streak, now, uid
        )

    nick = pick_nickname()
    next_bonus = DAILY_REWARDS[min(new_streak, len(DAILY_REWARDS) - 1)]
    await msg.answer(
        f"🎁 <b>Ежедневный бонус получен, {nick}!</b>\n\n"
        f"⭐ Начислено: <b>+{fmt_money(bonus)}⭐</b>\n"
        f"🔥 Серия дней подряд: <b>{new_streak}</b>\n"
        f"📅 Завтра тебя ждёт: <b>+{fmt_money(next_bonus)}⭐</b>",
        reply_markup=get_menu(uid)
    )


@dp.message(F.text == "💸 Вывести")
async def msg_withdraw(msg: types.Message):
    u = await get_user(msg.from_user.id)
    bal = u["balance"] if u else 0
    min_wd = await get_min_withdraw()
    if bal < min_wd:
        await msg.answer(
            f"❌ <b>Недостаточно</b>\n\n📤 Минимум: <b>{fmt_money(min_wd)}⭐</b>\n⭐ У тебя: <b>{fmt_money(bal)}⭐</b>",
            reply_markup=get_menu(msg.from_user.id)
        )
        return
    _states[msg.from_user.id] = "await_withdraw_username"
    await msg.answer(
        f"💸 <b>Вывод звёзд</b>\n\n"
        f"⭐ Доступно: <b>{fmt_money(bal)}⭐</b>\n"
        f"📤 Минимум: <b>{fmt_money(min_wd)}⭐</b>\n\n"
        f"Отправь свой <b>@username</b>:\nНапример: <code>@durov</code>",
        reply_markup=get_menu(msg.from_user.id)
    )


@dp.message(F.text == "👥 Рефералы")
async def msg_refs(msg: types.Message):
    uid = msg.from_user.id
    me = await bot.get_me()
    ref_link = f"https://t.me/{me.username}?start=ref{uid}"
    pool = await get_pool()
    async with pool.acquire() as db:
        refs_count = (await db.fetchrow("SELECT COUNT(*) as c FROM users WHERE referrer_id=$1", uid))["c"]
        active_refs = (await db.fetchrow(
            """SELECT COUNT(*) as c FROM users u WHERE u.referrer_id=$1
               AND (SELECT COUNT(*) FROM sponsor_tasks st WHERE st.user_id=u.user_id AND st.status='subscribed') >= $2""",
            uid, REF_ACTIVE_MIN_SUBS
        ))["c"]
        earned = (await db.fetchrow("SELECT COALESCE(referred_earned, 0) as s FROM users WHERE user_id=$1", uid))["s"]

    ref_bonus = await get_ref_bonus()
    nick = pick_nickname()

    milestones_lines = []
    for m_cnt, m_rw in sorted(REF_MILESTONES.items()):
        mark = "✅" if active_refs >= m_cnt else "▫️"
        milestones_lines.append(f"{mark} <b>{m_cnt}</b> активных друзей → <b>+{fmt_money(m_rw)}⭐</b>")

    kb = InlineKeyboardBuilder()
    kb.button(text="📤 Поделиться ссылкой", switch_inline_query=f"\n⭐ Зарабатывай звёзды Telegram бесплатно! Забирай бонус: {ref_link}")
    kb.button(text="🏆 Топ рефоводов", callback_data="public_top_refs")
    kb.adjust(1)

    await msg.answer(
        f"👥 <b>Реферальная программа, {nick}</b>\n\n"
        f"💎 Бонус: <b>{fmt_money(ref_bonus)}⭐</b> за каждую подписку друга!\n\n"
        f"🔗 Твоя ссылка:\n<code>{ref_link}</code>\n\n"
        f"👤 Всего приглашено: <b>{refs_count}</b> (активных: <b>{active_refs}</b>)\n"
        f"⭐ Заработано с друзей: <b>{fmt_money(earned)}⭐</b>\n\n"
        f"🏆 <b>Бонусы за активных друзей</b> (от {REF_ACTIVE_MIN_SUBS} подписок):\n"
        + "\n".join(milestones_lines),
        reply_markup=kb.as_markup()
    )


@dp.callback_query(F.data == "public_top_refs")
async def cb_public_top_refs(cq: types.CallbackQuery):
    await cq.answer()
    rows = await get_top_by_refs(10)
    if not rows:
        await cq.message.answer("📭 Топ пока пуст.")
        return
    lines = ["🏆 <b>Топ-10 рефоводов бота:</b>\n"]
    medals = ["🥇", "🥈", "🥉"]
    for i, r in enumerate(rows, 1):
        prefix = medals[i - 1] if i <= 3 else f"{i}."
        name = f"@{escape_html(r['username'])}" if r["username"] else f"Игрок #{str(r['user_id'])[-4:]}"
        lines.append(f"{prefix} {name} — <b>{r['refs_count'] or 0}</b> друзей")
    await cq.message.answer("\n".join(lines))


@dp.message(F.text.in_({"🎁 Промокод", "🎟 Промокод"}))
async def msg_promo(msg: types.Message):
    _states[msg.from_user.id] = "await_promo"
    await msg.answer("🎟 <b>Активация промокода</b>\n\nОтправь код:", reply_markup=promo_kb())


@dp.callback_query(F.data == "promo_cancel")
async def cb_promo_cancel(cq: types.CallbackQuery):
    _states.pop(cq.from_user.id, None)
    u = await get_user(cq.from_user.id)
    bal = u["balance"] if u else 0
    await cq.answer("Отменено")
    try:
        await cq.message.edit_text("Отменено.")
    except Exception:
        pass
    await cq.message.answer(f"⭐ Баланс: <b>{fmt_money(bal)}⭐</b>", reply_markup=get_menu(cq.from_user.id))


# ========== РУЧНАЯ ПРОВЕРКА ПО КНОПКЕ ==========
@dp.callback_query(F.data == "check_subs")
async def cb_check(cq: types.CallbackQuery):
    uid = cq.from_user.id
    if time.time() - _last.get(uid, 0) < CHECK_COOLDOWN:
        await cq.answer("⏱ Подожди пару секунд")
        return
    _last[uid] = time.time()
    await cq.answer("Проверяю подписки…")

    cnt, sm, skipped = await check_all_safe(uid)
    left_links = await pending_links(uid, limit=await get_max_sponsors())
    u = await get_user(uid)
    bal = u["balance"] if u else 0
    min_wd = await get_min_withdraw()
    nick = pick_nickname()

    try:
        await cq.message.delete()
    except Exception:
        pass
    await clear_sponsors_msg_id(uid)

    if not left_links:
        if cnt > 0:
            text = (
                f"🎉 <b>Умница, {nick}! Все задания выполнены!</b>\n\n"
                f"✅ Засчитано: <b>{cnt}</b>\n"
                f"⭐ Начислено: <b>+{fmt_money(sm)}⭐</b>\n"
                f"💰 Баланс: <b>{fmt_money(bal)}⭐</b>\n"
                f"📤 Минимум: <b>{fmt_money(min_wd)}⭐</b>\n\n"
                f"<i>Загляни позже или нажми «⭐ Получить» для новых заданий!</i>"
            )
        else:
            text = (
                f"😕 <b>Активных заданий больше нет, {nick}.</b>\n\n"
                f"💰 Баланс: <b>{fmt_money(bal)}⭐</b>\n"
                f"Нажми «⭐ Получить», чтобы проверить новых спонсоров."
            )
        await cq.message.answer(text, reply_markup=get_menu(uid))
        return

    if cnt > 0:
        header = (
            f"✅ <b>Умница, {nick}! Засчитано: {cnt} (+{fmt_money(sm)}⭐)</b>\n"
            f"💰 Баланс: <b>{fmt_money(bal)}⭐</b>\n"
            f"⚠️ Осталось подписаться на <b>{len(left_links)}</b>:"
        )
    elif skipped > 0:
        header = (
            f"⚠️ <b>Не засчитано: {skipped}, {nick}</b>\n"
            f"Подпишись на оставшихся спонсоров ({len(left_links)} шт.):"
        )
    else:
        header = (
            f"❌ <b>Новых подписок пока не найдено, {nick}.</b>\n"
            f"Подпишись на каналы ниже и снова нажми «✅ Я подписался — проверить»:"
        )

    await issue_sponsors_message(
        cq.from_user,
        cq.message.chat.id,
        delete_msg_id=None,
        clean=False,
        header_note=header
    )


# ========== КНОПКА «СЕРВИСЫ» ==========
@dp.callback_query(F.data == "adm_services")
async def adm_services(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    enabled_map = {s: await is_service_enabled(s) for s in SERVICES_ALL}
    text = "🔌 <b>Управление сервисами</b>\n\nНажми на сервис, чтобы включить/выключить:"
    try:
        await cq.message.edit_text(text, reply_markup=services_menu_kb(enabled_map))
    except Exception:
        await cq.message.answer(text, reply_markup=services_menu_kb(enabled_map))


@dp.callback_query(F.data.startswith("svc_toggle_"))
async def svc_toggle(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    service = cq.data.replace("svc_toggle_", "")
    if service not in SERVICES_ALL:
        await cq.answer("Неизвестный сервис")
        return
    cur = await is_service_enabled(service)
    await set_service_enabled(service, not cur)
    await cq.answer(f"{service}: {'выкл' if cur else 'вкл'}")
    enabled_map = {s: await is_service_enabled(s) for s in SERVICES_ALL}
    text = "🔌 <b>Управление сервисами</b>\n\nНажми на сервис, чтобы включить/выключить:"
    try:
        await cq.message.edit_text(text, reply_markup=services_menu_kb(enabled_map))
    except Exception:
        pass


@dp.callback_query(F.data == "svc_back")
async def svc_back(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    try:
        await cq.message.edit_text("🛠 <b>Админ-панель</b>", reply_markup=admin_menu())
    except Exception:
        pass


# ========== ТЕКСТОВЫЙ ХЭНДЛЕР ==========
@dp.message(F.text & ~F.text.startswith("/"))
async def text_handler(msg: types.Message):
    uid = msg.from_user.id
    state = _states.get(uid)

    if state == "await_promo":
        code = msg.text.strip()
        pool = await get_pool()
        async with pool.acquire() as db:
            promo = await db.fetchrow("SELECT * FROM promo_codes WHERE code=$1 AND active=TRUE", code)
            if not promo:
                await msg.answer("❌ Неверный промокод", reply_markup=get_menu(uid))
                _states.pop(uid, None)
                return
            if promo["used_count"] >= promo["max_uses"]:
                await msg.answer("❌ Промокод закончился", reply_markup=get_menu(uid))
                _states.pop(uid, None)
                return
            if await db.fetchrow("SELECT 1 FROM promo_uses WHERE user_id=$1 AND code=$2", uid, code):
                await msg.answer("❌ Ты уже активировал этот код", reply_markup=get_menu(uid))
                _states.pop(uid, None)
                return
            async with db.transaction():
                await db.execute("UPDATE users SET balance = balance + $1 WHERE user_id=$2", promo["amount"], uid)
                await db.execute("UPDATE promo_codes SET used_count = used_count + 1 WHERE code=$1", code)
                await db.execute("INSERT INTO promo_uses (user_id, code, used_at) VALUES ($1,$2,$3)", uid, code, time.time())
        _states.pop(uid, None)
        await msg.answer(f"✅ +<b>{fmt_money(promo['amount'])}⭐</b>", reply_markup=get_menu(uid))
        return

    if state == "await_withdraw_username":
        uname = msg.text.strip().lstrip("@")
        if not uname or len(uname) < 4:
            await msg.answer("❌ Неверный username", reply_markup=get_menu(uid))
            return
        u = await get_user(uid)
        bal = u["balance"] if u else 0
        min_wd = await get_min_withdraw()
        if bal < min_wd:
            _states.pop(uid, None)
            await msg.answer(f"❌ Нужно {fmt_money(min_wd)}⭐", reply_markup=get_menu(uid))
            return
        amount = bal
        _states.pop(uid, None)
        pool = await get_pool()
        async with pool.acquire() as db:
            async with db.transaction():
                res = await db.execute(
                    "UPDATE users SET balance = balance - $1 WHERE user_id=$2 AND balance >= $1",
                    amount, uid
                )
                if res == "UPDATE 0":
                    await msg.answer("❌ Недостаточно средств")
                    return
                wid = (await db.fetchrow(
                    "INSERT INTO withdrawals (user_id, amount, wallet, status, created_at) VALUES ($1,$2,$3,'pending',$4) RETURNING id",
                    uid, amount, uname, time.time()
                ))["id"]
        await msg.answer(
            f"✅ <b>Заявка #{wid}</b>\n⭐ {fmt_money(amount)}⭐\n👤 @{escape_html(uname)}",
            reply_markup=get_menu(uid)
        )
        try:
            await bot.send_message(
                ADMIN_ID,
                f"💸 <b>Заявка #{wid}</b>\n👤 {await get_user_display(uid)}\n⭐ {fmt_money(amount)}⭐\n📌 @{escape_html(uname)}",
                reply_markup=wd_kb(wid)
            )
        except Exception:
            pass
        return

    if uid != ADMIN_ID:
        return

    if state == "adm_reward":
        try:
            v = float(msg.text.replace(",", "."))
            if v <= 0:
                await msg.answer("❌ > 0")
                return
        except Exception:
            await msg.answer("❌ Число")
            return
        await set_setting("reward", v)
        _states.pop(uid, None)
        await msg.answer(f"✅ {fmt_money(v)}⭐", reply_markup=admin_menu())
        return

    if state == "adm_max":
        try:
            v = int(msg.text)
        except Exception:
            await msg.answer("❌ Целое")
            return
        if v > MAX_MAX_SPONSORS or v < 1:
            await msg.answer(f"❌ 1-{MAX_MAX_SPONSORS}")
            return
        await set_setting("max_sponsors", v)
        _states.pop(uid, None)
        await msg.answer(f"✅ {v}", reply_markup=admin_menu())
        return

    if state == "adm_minw":
        try:
            v = float(msg.text.replace(",", "."))
            if v <= 0:
                await msg.answer("❌ > 0")
                return
        except Exception:
            await msg.answer("❌ Число")
            return
        await set_setting("min_withdraw", v)
        _states.pop(uid, None)
        await msg.answer(f"✅ {fmt_money(v)}⭐", reply_markup=admin_menu())
        return

    if state == "adm_refb":
        try:
            v = float(msg.text.replace(",", "."))
            if v < 0:
                await msg.answer("❌ ≥ 0")
                return
        except Exception:
            await msg.answer("❌ Число")
            return
        await set_setting("ref_bonus", v)
        _states.pop(uid, None)
        await msg.answer(f"✅ {fmt_money(v)}⭐", reply_markup=admin_menu())
        return

    if state == "adm_why":
        _states.pop(uid, None)
        target = await find_user(msg.text.strip())
        if not target:
            await msg.answer("❌ Пользователь не найден", reply_markup=get_menu(uid))
            return
        text = await build_why_report(target)
        kb = InlineKeyboardBuilder()
        kb.button(text="🔄 Перепроверить сейчас", callback_data=f"why_recheck_{target}")
        kb.button(text="⬅️ Назад", callback_data="diag_back")
        kb.adjust(1)
        await msg.answer(text[:4000], reply_markup=kb.as_markup())
        return

    if state == "adm_broadcast":
        _states.pop(uid, None)
        await msg.answer("📢…")
        pool = await get_pool()
        async with pool.acquire() as db:
            rows = await db.fetch("SELECT user_id FROM users WHERE blocked=FALSE")
        ok = 0
        fail = 0
        for r in rows:
            try:
                await msg.copy_to(r["user_id"])
                ok += 1
            except Exception:
                fail += 1
            await asyncio.sleep(0.05)
        await msg.answer(f"✅ {ok}\n❌ {fail}", reply_markup=admin_menu())
        return

    if state == "adm_promo_create":
        parts = [p.strip() for p in msg.text.split("|")]
        if len(parts) != 3:
            await msg.answer("❌ <code>КОД | СУММА | АКТ</code>")
            return
        code, a_s, u_s = parts
        try:
            a = float(a_s.replace(",", "."))
            u = int(u_s)
        except Exception:
            await msg.answer("❌ Числа")
            return
        pool = await get_pool()
        async with pool.acquire() as db:
            try:
                await db.execute(
                    "INSERT INTO promo_codes (code, amount, max_uses, created_at) VALUES ($1,$2,$3,$4)",
                    code, a, u, time.time()
                )
            except Exception:
                await msg.answer("❌ Уже есть")
                return
        _states.pop(uid, None)
        await msg.answer(f"✅ <code>{code}</code>: {fmt_money(a)}⭐ × {u}", reply_markup=admin_menu())
        return

    if state == "adm_find":
        query = msg.text.strip()
        _states.pop(uid, None)
        target = await find_user(query)
        if not target:
            await msg.answer("❌ Не найден", reply_markup=admin_menu())
            return
        u = await get_user(target)
        pool = await get_pool()
        async with pool.acquire() as db:
            refs = (await db.fetchrow("SELECT COUNT(*) as c FROM users WHERE referrer_id=$1", target))["c"]
            subs = (await db.fetchrow("SELECT COUNT(*) as c FROM sponsor_tasks WHERE user_id=$1 AND status='subscribed'", target))["c"]
        await msg.answer(
            f"🔎 {user_display(target, u['username'])}\n⭐ {fmt_money(u['balance'])}⭐\n📊 {subs}\n👥 {refs}",
            reply_markup=admin_menu()
        )
        return

    if state == "adm_give":
        parts = msg.text.strip().split()
        if len(parts) != 2:
            await msg.answer("❌ <code>ID СУММА</code>")
            return
        target = await find_user(parts[0])
        if not target:
            await msg.answer("❌ Не найден")
            return
        try:
            a = float(parts[1].replace(",", "."))
        except Exception:
            await msg.answer("❌ Сумма")
            return
        await add_balance(target, a)
        _states.pop(uid, None)
        await msg.answer(f"✅ {fmt_money(a)}⭐ → {await get_user_display(target)}", reply_markup=admin_menu())
        try:
            await bot.send_message(target, f"🎁 +<b>{fmt_money(a)}⭐</b>")
        except Exception:
            pass
        return


# ========== КОМАНДЫ ==========
@dp.message(Command("ban"))
async def cmd_ban(msg: types.Message):
    if msg.from_user.id != ADMIN_ID:
        return
    try:
        q = msg.text.split()[1]
    except Exception:
        await msg.answer("Формат: /ban ID")
        return
    t = await find_user(q)
    if not t:
        await msg.answer("❌")
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("UPDATE users SET blocked=TRUE WHERE user_id=$1", t)
    await msg.answer(f"🚫 {await get_user_display(t)}", reply_markup=admin_menu())


@dp.message(Command("unban"))
async def cmd_unban(msg: types.Message):
    if msg.from_user.id != ADMIN_ID:
        return
    try:
        q = msg.text.split()[1]
    except Exception:
        await msg.answer("Формат: /unban ID")
        return
    t = await find_user(q)
    if not t:
        await msg.answer("❌")
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("UPDATE users SET blocked=FALSE WHERE user_id=$1", t)
    await msg.answer(f"✅ {await get_user_display(t)}", reply_markup=admin_menu())


@dp.message(Command("give"))
async def cmd_give(msg: types.Message):
    if msg.from_user.id != ADMIN_ID:
        return
    try:
        p = msg.text.split()
        q = p[1]
        a = float(p[2].replace(",", "."))
    except Exception:
        await msg.answer("Формат: /give ID СУММА")
        return
    t = await find_user(q)
    if not t:
        await msg.answer("❌")
        return
    await add_balance(t, a)
    await msg.answer(f"✅ {fmt_money(a)}⭐ → {await get_user_display(t)}", reply_markup=admin_menu())
    try:
        await bot.send_message(t, f"🎁 +<b>{fmt_money(a)}⭐</b>")
    except Exception:
        pass


@dp.message(Command("errors"))
async def cmd_errors(msg: types.Message):
    if msg.from_user.id != ADMIN_ID:
        return
    try:
        rows = await get_recent_errors(hours=3)
    except Exception as e:
        await msg.answer(f"❌ {e}")
        return
    if not rows:
        await msg.answer("✅ Ошибок нет")
        return
    text = "⚠️ <b>Ошибки:</b>\n\n"
    for r in rows[:15]:
        ts = time.strftime("%d.%m %H:%M", time.localtime(r["created_at"]))
        text += f"<b>{escape_html(r['service'])}</b> · {escape_html(r['error_type'])}\n<code>{escape_html((r['message'] or '')[:100])}</code>\n<i>{ts}</i>\n\n"
    await msg.answer(text[:4000])


# ========== МЕДИА ==========
@dp.message((F.from_user.id == ADMIN_ID) & (F.photo | F.video | F.document | F.animation | F.sticker | F.voice))
async def media_broadcast_handler(msg: types.Message):
    uid = msg.from_user.id
    if _states.get(uid) != "adm_broadcast":
        return
    _states.pop(uid, None)
    await msg.answer("📢…")
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch("SELECT user_id FROM users WHERE blocked=FALSE")
    ok = 0
    fail = 0
    for r in rows:
        try:
            await msg.copy_to(r["user_id"])
            ok += 1
        except Exception:
            fail += 1
        await asyncio.sleep(0.05)
    await msg.answer(f"✅ {ok}\n❌ {fail}", reply_markup=admin_menu())


# ========== АДМИН CALLBACKS ==========
@dp.callback_query(F.data == "adm_reward")
async def adm_reward(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_reward"
    await cq.answer()
    try:
        await cq.message.edit_text(f"⭐ Текущая: <b>{fmt_money(await get_reward())}⭐</b>\n\nНовое:")
    except Exception:
        pass


@dp.callback_query(F.data == "adm_max")
async def adm_max(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_max"
    await cq.answer()
    try:
        await cq.message.edit_text(f"👥 Текущий: <b>{await get_max_sponsors()}</b>\n\nЧисло 1-{MAX_MAX_SPONSORS}:")
    except Exception:
        pass


@dp.callback_query(F.data == "adm_minw")
async def adm_minw(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_minw"
    await cq.answer()
    try:
        await cq.message.edit_text(f"💸 Мин: <b>{fmt_money(await get_min_withdraw())}⭐</b>\n\nНовое:")
    except Exception:
        pass


@dp.callback_query(F.data == "adm_refb")
async def adm_refb(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_refb"
    await cq.answer()
    try:
        await cq.message.edit_text(f"👥 Реф: <b>{fmt_money(await get_ref_bonus())}⭐</b>\n\nНовое:")
    except Exception:
        pass


@dp.callback_query(F.data == "adm_stats")
async def adm_stats(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        total = (await db.fetchrow("SELECT COUNT(*) as c FROM users"))["c"]
        blocked = (await db.fetchrow("SELECT COUNT(*) as c FROM users WHERE blocked=TRUE"))["c"]
        balances = (await db.fetchrow("SELECT COALESCE(SUM(balance),0) as s FROM users"))["s"]
        subs = (await db.fetchrow("SELECT COUNT(*) as c FROM sponsor_tasks WHERE status='subscribed'"))["c"]
        paid = (await db.fetchrow("SELECT COALESCE(SUM(amount),0) as s FROM withdrawals WHERE status='done'"))["s"]
        pend = (await db.fetchrow("SELECT COUNT(*) as c FROM withdrawals WHERE status='pending'"))["c"]
        errs = (await db.fetchrow("SELECT COUNT(*) as c FROM error_log WHERE created_at > $1", time.time() - 86400))["c"]
    await cq.answer()
    try:
        await cq.message.edit_text(
            f"📊 <b>Статистика</b>\n\n👥 {total} (🚫 {blocked})\n⭐ {fmt_money(balances)}\n✅ {subs}\n💸 {fmt_money(paid)}\n📤 {pend}\n⚠️ {errs}",
            reply_markup=admin_menu()
        )
    except Exception:
        pass


@dp.callback_query(F.data == "adm_find")
async def adm_find(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_find"
    await cq.answer()
    try:
        await cq.message.edit_text("🔎 <b>Найти юзера</b>\n\nID или @username:")
    except Exception:
        pass


@dp.callback_query(F.data == "adm_give")
async def adm_give(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_give"
    await cq.answer()
    try:
        await cq.message.edit_text("💎 <b>Начислить</b>\n\n<code>ID СУММА</code>")
    except Exception:
        pass


@dp.callback_query(F.data == "adm_broadcast")
async def adm_broadcast(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_broadcast"
    await cq.answer()
    try:
        await cq.message.edit_text("📢 Отправь сообщение:")
    except Exception:
        pass


@dp.callback_query(F.data == "adm_promo_create")
async def adm_promo_create(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_promo_create"
    await cq.answer()
    try:
        await cq.message.edit_text("Формат: <code>КОД | СУММА | АКТ</code>")
    except Exception:
        pass


@dp.callback_query(F.data == "adm_withdraws")
async def adm_withdraws(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            "SELECT w.id, w.user_id, w.amount, w.wallet, w.status, u.username FROM withdrawals w LEFT JOIN users u ON u.user_id = w.user_id WHERE w.status='pending' ORDER BY w.id DESC LIMIT 20"
        )
    if not rows:
        await cq.answer("Нет заявок", show_alert=True)
        return
    text = "💸 <b>Заявки:</b>\n\n"
    for r in rows:
        text += f"#{r['id']} · {user_display(r['user_id'], r['username'])} · <b>{fmt_money(r['amount'])}⭐</b> → @{escape_html(r['wallet'])}\n"
    await cq.answer()
    try:
        await cq.message.edit_text(text[:4000], reply_markup=admin_menu(), disable_web_page_preview=True)
    except Exception:
        pass


@dp.callback_query(F.data.startswith("wd_done_"))
async def wd_done(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    try:
        wid = int(cq.data.replace("wd_done_", ""))
    except Exception:
        await cq.answer("Ошибка")
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        await db.execute("UPDATE withdrawals SET status='done' WHERE id=$1", wid)
        row = await db.fetchrow("SELECT user_id, amount FROM withdrawals WHERE id=$1", wid)
    if row:
        try:
            await bot.send_message(row["user_id"], f"✅ <b>Заявка #{wid} оплачена</b>\n⭐ {fmt_money(row['amount'])}⭐")
        except Exception:
            pass
    await cq.answer("✅")
    try:
        await cq.message.edit_text(f"✅ #{wid}")
    except Exception:
        pass


@dp.callback_query(F.data.startswith("wd_decl_"))
async def wd_decl(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    try:
        wid = int(cq.data.replace("wd_decl_", ""))
    except Exception:
        await cq.answer("Ошибка")
        return
    pool = await get_pool()
    async with pool.acquire() as db:
        row = await db.fetchrow("SELECT user_id, amount, status FROM withdrawals WHERE id=$1", wid)
        if row and row["status"] == "pending":
            await db.execute("UPDATE withdrawals SET status='declined' WHERE id=$1", wid)
            await db.execute("UPDATE users SET balance = balance + $1 WHERE user_id=$2", row["amount"], row["user_id"])
            try:
                await bot.send_message(row["user_id"], f"❌ <b>Заявка #{wid} отклонена</b>\n⭐ {fmt_money(row['amount'])}⭐ возвращены")
            except Exception:
                pass
    await cq.answer("❌")
    try:
        await cq.message.edit_text(f"❌ #{wid}")
    except Exception:
        pass


# ========== ПОРЯДОК СПОНСОРОВ (АДМИНКА) ==========
PRIMARY_PRIORITY_TEXT = (
    "🎚 <b>Порядок выдачи спонсоров</b>\n\n"
    "Сервис сверху выдаётся первым, снизу — последним. "
    "Если спонсоров больше лимита, в список попадут в первую очередь верхние сервисы.\n\n"
    "Режимы:\n"
    "🎯 По приоритету — сначала весь верхний сервис\n"
    "💸 По цене — сначала задания, за которые платят больше (при равной цене — по порядку сервисов)\n"
    "🕒 По времени — как пришло от сервисов\n\n"
    "Стрелки меняют позицию, «Режим» переключает поведение."
)


def priority_menu_kb(order, mode):
    kb = InlineKeyboardBuilder()
    for i, svc in enumerate(order, 1):
        kb.row(
            types.InlineKeyboardButton(text=f"{i}. {svc}", callback_data=f"prio_noop_{svc}"),
            types.InlineKeyboardButton(text="⬆️", callback_data=f"prio_up_{svc}"),
            types.InlineKeyboardButton(text="⬇️", callback_data=f"prio_down_{svc}"),
        )
    kb.row(types.InlineKeyboardButton(
        text=f"Режим: {MODE_LABELS.get(mode, MODE_LABELS['priority'])}", callback_data="prio_mode"))
    kb.row(types.InlineKeyboardButton(text="🧪 Проверить цены", callback_data="prio_probe"))
    kb.row(
        types.InlineKeyboardButton(text="🔀 Сбросить порядок", callback_data="prio_reset"),
        types.InlineKeyboardButton(text="⬅️ Назад", callback_data="diag_back"),
    )
    return kb.as_markup()


async def _priority_view():
    order = await get_service_priority()
    mode = await get_priority_mode()
    lines = [PRIMARY_PRIORITY_TEXT]
    if mode == "price":
        known, total = await rebase_prices()
        lines.append(f"\n📊 С ценой в базе: <b>{known} из {total}</b>")
        if known == 0:
            lines.append("<i>Цены подтянутся при следующем сборе заданий.</i>")
    return "".join(lines), priority_menu_kb(order, mode)


@dp.callback_query(F.data == "adm_priority")
async def adm_priority(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    text, kb = await _priority_view()
    try:
        await cq.message.edit_text(text, reply_markup=kb)
    except Exception:
        await cq.message.answer(text, reply_markup=kb)


@dp.callback_query(F.data.startswith("prio_noop_"))
async def prio_noop(cq: types.CallbackQuery):
    await cq.answer()


@dp.callback_query(F.data.startswith("prio_up_") | F.data.startswith("prio_down_"))
async def prio_move(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    up = cq.data.startswith("prio_up_")
    svc = cq.data.split("_", 2)[2]
    order = await get_service_priority()
    if svc not in order:
        await cq.answer("Нет такого")
        return
    i = order.index(svc)
    j = i - 1 if up else i + 1
    if 0 <= j < len(order):
        order[i], order[j] = order[j], order[i]
        await set_service_priority(order)
    await cq.answer("⬆️" if up else "⬇️")
    text, kb = await _priority_view()
    try:
        await cq.message.edit_text(text, reply_markup=kb)
    except Exception:
        pass


@dp.callback_query(F.data == "prio_mode")
async def prio_mode(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    cur = await get_priority_mode()
    nxt = MODE_ORDER[(MODE_ORDER.index(cur) + 1) % len(MODE_ORDER)]
    await set_setting("priority_mode", nxt)
    await cq.answer(MODE_LABELS[nxt])
    text, kb = await _priority_view()
    try:
        await cq.message.edit_text(text, reply_markup=kb)
    except Exception:
        pass


@dp.callback_query(F.data == "prio_reset")
async def prio_reset(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await set_service_priority(list(SERVICES_ALL))
    await set_setting("priority_mode", "priority")
    await cq.answer("Сброшено")
    text, kb = await _priority_view()
    try:
        await cq.message.edit_text(text, reply_markup=kb)
    except Exception:
        pass


@dp.callback_query(F.data == "prio_probe")
async def prio_probe(cq: types.CallbackQuery):
    """Живой опрос сервисов: отдают ли они цену задания."""
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer("Опрашиваю…")
    try:
        await cq.message.edit_text("🧪 <b>Опрашиваю сервисы…</b>")
    except Exception:
        pass
    fake_user = types.User(id=ADMIN_ID, is_bot=False, first_name="admin")
    lines = ["🧪 <b>Проверка цен</b>\n"]
    probes = [
        ("piarflow", lambda: get_piarflow(fake_user)),
        ("flowly", lambda: get_flowly(fake_user)),
        ("flyer", lambda: fetch_flyer(ADMIN_ID)),
        ("mgram", lambda: get_mgram(ADMIN_ID)),
        ("trafsly", lambda: get_trafsly(fake_user)),
        ("botohub", lambda: get_botohub(ADMIN_ID)),
        ("brizahub", lambda: get_brizahub(ADMIN_ID)),
    ]
    for svc, fn in probes:
        try:
            res = await fn()
            if isinstance(res, tuple):
                res = res[0]
            res = res or []
            prices = [x.get("price") for x in res if isinstance(x, dict) and x.get("price") is not None]
            if prices:
                parts = []
                for pr in prices[:3]:
                    norm = await normalize_price(svc, pr)
                    parts.append(f"{pr} → {norm:g}⭐" if norm is not None else f"{pr} → ?")
                lines.append(f"✅ <b>{svc}</b> — {len(prices)} из {len(res)} с ценой: {escape_html(', '.join(parts))}")
            else:
                lines.append(f"❌ <b>{svc}</b> — {len(res)} заданий, цены нет")
        except Exception as e:
            lines.append(f"⚠️ <b>{svc}</b> — ошибка: {escape_html(type(e).__name__)}")
    kb = InlineKeyboardBuilder()
    kb.button(text="🔄 Ещё раз", callback_data="prio_probe")
    kb.button(text="⬅️ Назад", callback_data="adm_priority")
    kb.adjust(2)
    try:
        await cq.message.edit_text("\n".join(lines), reply_markup=kb.as_markup())
    except Exception:
        pass


# ========== ПОЧЕМУ НЕ ЗАСЧИТАЛО ==========
async def build_why_report(user_id: int) -> str:
    pool = await get_pool()
    async with pool.acquire() as db:
        rows = await db.fetch(
            """SELECT service, assignment_id, link, status, created_at, provider_price
               FROM sponsor_tasks WHERE user_id=$1
               ORDER BY created_at DESC LIMIT 60""",
            user_id
        )
    u = await get_user(user_id)
    lines = [f"🩺 <b>Разбор заданий</b>\n👤 {user_display(user_id, u['username'] if u else None)}\n"]
    if not rows:
        lines.append("Заданий вообще нет — пользователь не открывал задания или все сервисы вернули пусто.")
        return "".join(lines)

    counters = {}
    old_pending = []
    now = time.time()
    for r in rows:
        svc = r["service"]
        c = counters.setdefault(svc, {})
        c[r["status"]] = c.get(r["status"], 0) + 1
        if r["status"] == "unsubscribed" and now - float(r["created_at"] or 0) > 24 * 3600:
            old_pending.append(f"• {svc} — <code>{escape_html(str(r['assignment_id'])[:24])}</code>")

    for svc, c in counters.items():
        parts = []
        if c.get("subscribed"):
            parts.append(f"✅ {c['subscribed']}")
        if c.get("unsubscribed"):
            parts.append(f"⏳ {c['unsubscribed']}")
        if c.get("expired"):
            parts.append(f"⌛️ {c['expired']}")
        state = "вкл" if await is_service_enabled(svc) else "ВЫКЛ"
        lines.append(f"<b>{svc}</b> ({state}): " + ", ".join(parts))

    if old_pending:
        lines.append(f"\n🕸 <b>Висят больше суток ({len(old_pending)}):</b>")
        lines.extend(old_pending[:10])

    lines.append(
        "\n<b>Что делать:</b>\n"
        "• много ⏳ — нажать «Перепроверить сейчас»\n"
        "• много ⌛️ — задание закрыто биржей, это норма\n"
        "• ноль заданий от сервиса — ключ или модерация"
    )
    return "\n".join(lines)


@dp.callback_query(F.data == "adm_why")
async def adm_why(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    _states[cq.from_user.id] = "adm_why"
    await cq.answer()
    try:
        await cq.message.edit_text(
            "🩺 <b>Почему не засчитало</b>\n\n"
            "Отправь ID или @username пользователя.\n"
            "Покажу все его задания: что подтверждено, что висит, что закрыто, и по какому сервису."
        )
    except Exception:
        pass


@dp.callback_query(F.data.startswith("why_recheck_"))
async def why_recheck(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    try:
        target = int(cq.data.replace("why_recheck_", ""))
    except ValueError:
        await cq.answer("Ошибка", show_alert=True)
        return
    await cq.answer("Проверяю…")
    got = 0
    try:
        got, _, _ = await check_all_safe(target)
    except Exception as e:
        logging.exception("why_recheck failed")
        await cq.message.answer(f"❌ Не удалось проверить: {type(e).__name__}")
        return
    text = await build_why_report(target) + f"\n\n✅ Перепроверено, новых: <b>{got}</b>"
    kb = InlineKeyboardBuilder()
    kb.button(text="🔄 Ещё раз", callback_data=f"why_recheck_{target}")
    kb.button(text="⬅️ Назад", callback_data="diag_back")
    kb.adjust(2)
    try:
        await cq.message.edit_text(text[:4000], reply_markup=kb.as_markup())
    except Exception:
        await cq.message.answer(text[:4000])


# ========== ДИАГНОСТИКА UI ==========
@dp.callback_query(F.data == "adm_diag")
async def adm_diag(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    try:
        await cq.message.edit_text("📊 <b>Диагностика</b>", reply_markup=diag_kb())
    except Exception:
        await cq.message.answer("📊 <b>Диагностика</b>", reply_markup=diag_kb())


@dp.callback_query(F.data == "diag_back")
async def cb_diag_back(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    try:
        await cq.message.edit_text("🛠 <b>Админ-панель</b>", reply_markup=admin_menu())
    except Exception:
        pass


@dp.callback_query(F.data == "diag_services")
async def cb_diag_services(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer("Проверяю…")
    try:
        await cq.message.edit_text("🔎 <b>Проверяю…</b>")
    except Exception:
        pass
    try:
        report = await run_diagnostics()
    except Exception as e:
        report = f"❌ {e}"
    if len(report) > 4000:
        report = report[:4000] + "…"
    kb = InlineKeyboardBuilder()
    kb.button(text="🔄", callback_data="diag_services")
    kb.button(text="⚠️", callback_data="diag_errors")
    kb.button(text="⬅️", callback_data="diag_back")
    kb.adjust(2, 1)
    try:
        await cq.message.edit_text(report, reply_markup=kb.as_markup())
    except Exception:
        try:
            await cq.message.answer(report, reply_markup=kb.as_markup())
        except Exception:
            pass


@dp.callback_query(F.data == "diag_errors")
async def cb_diag_errors(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    try:
        rows = await get_recent_errors(hours=3)
    except Exception as e:
        await cq.answer(f"Ошибка БД: {e}", show_alert=True)
        return
    if not rows:
        text = "✅ <b>Ошибок нет</b>"
    else:
        text = "⚠️ <b>Ошибки:</b>\n\n"
        for r in rows[:15]:
            ts = time.strftime("%d.%m %H:%M", time.localtime(r["created_at"]))
            text += f"<b>{escape_html(r['service'])}</b> · {escape_html(r['error_type'])}\n<code>{escape_html((r['message'] or '')[:100])}</code>\n<i>{ts}</i>\n\n"
    if len(text) > 4000:
        text = text[:4000] + "…"
    kb = InlineKeyboardBuilder()
    kb.button(text="🔄", callback_data="diag_errors")
    kb.button(text="🔍", callback_data="diag_services")
    kb.button(text="⬅️", callback_data="diag_back")
    kb.adjust(2, 1)
    try:
        await cq.message.edit_text(text, reply_markup=kb.as_markup())
    except Exception:
        try:
            await cq.message.answer(text, reply_markup=kb.as_markup())
        except Exception:
            pass


@dp.callback_query(F.data == "adm_top")
async def adm_top(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    try:
        await cq.message.edit_text("🏆 <b>Топ</b>", reply_markup=top_kb())
    except Exception:
        await cq.message.answer("🏆 <b>Топ</b>", reply_markup=top_kb())


@dp.callback_query(F.data == "top_back")
async def cb_top_back(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    try:
        await cq.message.edit_text("🛠 <b>Админ-панель</b>", reply_markup=admin_menu())
    except Exception:
        pass


@dp.callback_query(F.data == "top_balance")
async def cb_top_balance(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    rows = await get_top_by_balance(15)
    text = (
        "🏆 <b>Топ по звёздам</b>\n\n"
        + "".join(f"{i}. {user_display(r['user_id'], r['username'])} — <b>{fmt_money(r['balance'])}⭐</b>\n" for i, r in enumerate(rows, 1))
        if rows
        else "📭 Пусто"
    )
    kb = InlineKeyboardBuilder()
    kb.button(text="👥", callback_data="top_refs")
    kb.button(text="🔄", callback_data="top_balance")
    kb.button(text="⬅️", callback_data="top_back")
    kb.adjust(2, 1)
    try:
        await cq.message.edit_text(text[:4000], reply_markup=kb.as_markup())
    except Exception:
        pass


@dp.callback_query(F.data == "top_refs")
async def cb_top_refs(cq: types.CallbackQuery):
    if cq.from_user.id != ADMIN_ID:
        return
    await cq.answer()
    rows = await get_top_by_refs(15)
    text = (
        "🏆 <b>Топ по рефералам</b>\n\n"
        + "".join(f"{i}. {user_display(r['user_id'], r['username'])} — <b>{r['refs_count'] or 0}</b>\n" for i, r in enumerate(rows, 1))
        if rows
        else "📭 Пусто"
    )
    kb = InlineKeyboardBuilder()
    kb.button(text="⭐", callback_data="top_balance")
    kb.button(text="🔄", callback_data="top_refs")
    kb.button(text="⬅️", callback_data="top_back")
    kb.adjust(2, 1)
    try:
        await cq.message.edit_text(text[:4000], reply_markup=kb.as_markup())
    except Exception:
        pass


# ========== WEB + MAIN ==========
async def health(_):
    return web.Response(text="ok")


async def start_web():
    app = web.Application()
    app.router.add_get("/", health)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    logging.info(f"Web on :{PORT}")


async def on_shutdown(*args, **kwargs):
    global _http
    if _http and not _http.closed:
        await _http.close()


async def orphan_check_worker():
    """Раз в 10 минут проверяет задания, которые не попали в свежий список.
    Иначе человек подписался, закрыл сообщение — и задание висит вечно."""
    await asyncio.sleep(900)
    while True:
        try:
            pool = await get_pool()
            async with pool.acquire() as db:
                rows = await db.fetch(
                    """SELECT t.user_id
                       FROM sponsor_tasks t
                       JOIN users u ON u.user_id = t.user_id AND NOT u.blocked
                       WHERE t.status='unsubscribed' AND t.created_at > $1
                       GROUP BY t.user_id LIMIT 200""",
                    time.time() - 3 * 86400
                )
            for r in rows:
                try:
                    await check_all_safe(r["user_id"])
                except Exception as e:
                    logging.error("orphan check %s: %s", r["user_id"], e)
                await asyncio.sleep(0.3)
        except Exception as e:
            logging.error("orphan_check_worker: %s", e)
        await asyncio.sleep(900)


async def main():
    await init_db()
    await start_web()
    asyncio.create_task(lazy_worker())
    asyncio.create_task(orphan_check_worker())
    dp.shutdown.register(on_shutdown)
    await bot.delete_webhook(drop_pending_updates=True)
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
