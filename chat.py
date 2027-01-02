import re
import os
import json
import time
import html
import httpx
import random
import logging
import psycopg2
import io, asyncio
from io import BytesIO
from time import monotonic
from psycopg2 import Error
from datetime import datetime
from dotenv import load_dotenv
from functools import wraps, partial
from telegram import ChatPermissions
from telegram.error import BadRequest
from psycopg2.extras import DictCursor
from telegram.constants import ParseMode
from telegram.helpers import mention_html
from dateutil import parser as date_parser
from cards_data import HERO_GUESS_CARDS
from typing import Optional, Tuple, List, Dict
from telegram.ext import ApplicationHandlerStop
from collections import defaultdict, OrderedDict
from datetime import datetime, timezone, timedelta
from telegram.constants import ChatAction, ParseMode
from telegram.ext import CommandHandler, ContextTypes
from gameworld_data import GAMEWORLD_DICTIONARY, GAMEWORLD_REWARDS
from PIL import Image, ImageDraw, ImageFont, ImageOps, ImageFilter
from telegram.ext import ApplicationHandlerStop, ChatMemberHandler
from telegram.error import BadRequest, Forbidden, RetryAfter, TelegramError
from telegram import Update, User, InlineKeyboardButton, InlineKeyboardMarkup, InputMediaPhoto, ChatPermissions, Message, LabeledPrice, CallbackQuery
from telegram.ext import (Application, ApplicationBuilder, CallbackContext, CommandHandler,ContextTypes, filters, MessageHandler, CallbackQueryHandler, PreCheckoutQueryHandler, ChatMemberHandler)
from cards_data import CARDS, MLBB_HEROES, HERO_GUESS_CARDS, GAMEWORLD_DICTIONARY,  GAMEWORLD_SETTINGS, ACTIVE_GAMEWORLD_ROUNDS, GAMEWORLD_REWARDS, PACK_RARITIES_MAP, PACK_PRICES,  COLLECTION_SHORT_MAP, DIAMONDS_REWARD_BASE, FIXED_CARD_RARITIES, PHOTO_DETAILS, ACHIEVEMENTS, RARITY_STATS, RARITY_CHANCES, PREMIUM_RARITY_CHANCES, season_data, RANK_NAMES, WIN_PHRASES, LOSE_PHRASES, NUM_PHOTOS

ADMIN_ID = 2123680656  # Ваш ID
PAGE_SIZE = 15  # Количество записей на одной странице топа
CARDS_PER_PACK = 3
SPIN_COST = 200  # Стоимость крутки в кристаллах
COLLECTION_BONUS = 15
MIN_SERVER_LEN = 2
MAX_SERVER_LEN = 20
BROADCAST_CONCURRENCY = 3
_CALLBACK_LAST_TS: Dict[Tuple[int, str], float] = {}
DEBOUNCE_SECONDS = 2
load_dotenv()
DEFAULT_PROFILE_IMAGE = os.path.join(".", "default_avatar.jpg")
NOTIFY_LOG_CHAT_ID = -1004298652006
NOTIFY_LOG_THREAD_ID = 1157
PHOTO_BASE_PATH = "."  # Относительный путь к папке с фотографиями
COOLDOWN_SECONDS = 10800  # Задержка между командами "лав иска"
SPIN_USED_COOLDOWN = 600  # 10 минут
REPEAT_CRYSTALS_BONUS = 80  # Кристаллы за повторную карточку
COLLECTIONS_PER_PAGE = 5
TOP_COMMAND_COOLDOWN_SECONDS = 30
REPEAT_DIAMOND_MULTIPLIER = 5
SHOP_PROTECT_WEEKLY_LIMIT = 5  # недельный лимит защиты (в примере 2/4)
SHOP_LUCK_WEEKLY_LIMIT = 5  # недельный лимит удачи (в примере 1/2)
SHOP_BOOSTER_DAILY_LIMIT = 2  # ежедневный лимит бустеров
LIFETIME_PREMIUM_USER_IDS = {2123680656}
CHAT_USERNAME = os.getenv("CHAT_USERNAME", "CHAT_ISSUE")
CHAT_ID = f"@{CHAT_USERNAME}"
CHANNEL_USERNAME = os.getenv("CHANNEL_USERNAME", "issuemlbb")
CHANNEL_ID = f"@{CHANNEL_USERNAME}"
CHAT_ISSUE_USERNAME = "chat_issue"
CACHED_CHANNEL_ID = None
CACHED_GROUP_ID = None
TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
if not TOKEN: raise ValueError("TELEGRAM_BOT_TOKEN не установлен в переменных окружения!")
DATABASE_URL = os.environ.get("DATABASE_URL")
if not DATABASE_URL: raise ValueError("DATABASE_URL не установлен в переменных окружения!")
GROUP_CHAT_ID: int = int(os.environ.get("GROUP_CHAT_ID", "-1002372051836"))  # Основной ID элитры
AQUATORIA_CHAT_ID: Optional[int] = int(os.environ.get("AQUATORIA_CHAT_ID", "-1003405511585"))  # ID другой группы, если есть
GROUP_USERNAME_PLAIN = os.environ.get("GROUP_USERNAME_PLAIN", "CHAT_ISSUE")
GROUP_CHAT_INVITE_LINK = os.environ.get("GROUP_CHAT_INVITE_LINK")
COLLECTION_MENU_IMAGE_PATH = os.path.join(PHOTO_BASE_PATH, "photo_2025-12-17_17-01-44.jpg")
NOTEBOOK_MENU_IMAGE_PATH = os.path.join(PHOTO_BASE_PATH, "photo_2025-12-17_17-03-14.jpg")
privetstvie = os.path.join(PHOTO_BASE_PATH, "fdbe28a1-0931-572d-ad2b-69196bb668f3.png")
CHANNEL_INVITE_LINK = os.getenv("CHANNEL_INVITE_LINK")  # Добавил переменную для инвайт-линка канала
NOTEBOOK_MENU_OWNERSHIP: Dict[Tuple[int, int], int] = {}
LAV_ISKA_REGEX = re.compile(r"^(лав иска)$", re.IGNORECASE)
MY_COLLECTION_REGEX = re.compile(r"^(блокнот)$", re.IGNORECASE)
logging.basicConfig(format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("apscheduler.scheduler").setLevel(logging.WARNING)
logging.getLogger("apscheduler.executors.default").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)
SHORT_TO_COLLECTION_MAP = {v: k for k, v in COLLECTION_SHORT_MAP.items()}

HERO_MASTERY_BADGES = [ (10, "<tg-emoji emoji-id='5271554425733817398'>🔥</tg-emoji> "),
    (25, "<tg-emoji emoji-id='5271946629262389108'>🔥</tg-emoji> "),
    (40, "<tg-emoji emoji-id='5271919545198622974'>🔥</tg-emoji> "),
    (60, "<tg-emoji emoji-id='5269614303106876236'>🔥</tg-emoji> "),
    (80, "<tg-emoji emoji-id='5271536653159149739'>🔥</tg-emoji> "), ]
_USER_CACHE_MEM: dict[int, tuple[str | None, str]] = {}
_BOT_STOP_CACHE: dict[int, set[int]] | None = None  # blocked_id -> {blocker_id, ...}

HERO_MASTERY_PER_PAGE = 10
HERO_GUESS_ROUNDS = {}
HERO_GUESS_STAGE_SECONDS = 30
HERO_GUESS_FIRST_REWARD = 450
HERO_GUESS_SECOND_REWARD = 200
HERO_GUESS_ALIASES = {  "angela": {"ангела"},  "karrie": {"карри", "кэрри"},}

HERO_RANK_THRESHOLDS = [(500, "Легенда"),
    (120, "Мастер"),
    (80, "Профи"),
    (70, "Отлично"),
    (45, "Класс"),
    (20, "Круто"),]
# --- Глобальные кэши приватности и бот стоп ---
_USER_CACHE_MEM: dict[int, tuple[str | None, str]] = {}
_BOT_STOP_CACHE: dict[int, set[int]] | None = None
_BOT_STOP_ENABLED_CACHE: bool | None = None
_BOT_STOP_WARN_TS: dict[tuple[int, int], float] = {}
BOT_STOP_WARN_COOLDOWN = 60.0
_BOT_STOP_BG_TASKS: set[asyncio.Task] = set()
_BOT_STOP_WARN_MSG_IDS: dict[tuple[int, int | None], list[int]] = {}
_BOT_STOP_DELETE_DELAY = 30.0  # секунд
BROADCAST_WIZARD_STATE: dict[int, dict] = {}
BROADCAST_PRESET_INTERVALS = {
    60: "раз в 1 час",
    120: "раз в 2 часа",
    240: "раз в 4 часа",
    720: "раз в 12 часов"}

POLL_NOMINATIONS = { 1: "Неудачник чата <tg-emoji emoji-id='5283159938468721240'>🔥</tg-emoji>",
    2: "Злюка чата <tg-emoji emoji-id='5283159938468721240'>🔥</tg-emoji>",
    3: "Любимка чата <tg-emoji emoji-id='5283159938468721240'>🔥</tg-emoji>",
    4: "Кринжуля <tg-emoji emoji-id='5283159938468721240'>🔥</tg-emoji>",
    5: "Глупец <tg-emoji emoji-id='5283159938468721240'>🔥</tg-emoji>",
    6: "Бездельник <tg-emoji emoji-id='5283159938468721240'>🔥</tg-emoji>",
    7: "Королева чата <tg-emoji emoji-id='5283159938468721240'>🔥</tg-emoji>",
    8: "Король чата <tg-emoji emoji-id='5283159938468721240'>🔥</tg-emoji>"}




# ==================== ПРАВИЛА ГРУППЫ И ПРАВА НА КОМАНДЫ ====================
PERM_MODE_LABELS = {
    "none": "❌ Никто",
    "all": "👥 Все",
    "helper": "⛑ Хелперы",
    "moderator": "👮 Модераторы",
}

PERM_COMMANDS = [
    ("rules", "/rules", "all"),
    ("staff", "/staff", "all"),
    ("warn", "варн/пред", "helper"),
    ("mute", "мут/размут", "moderator"),
    ("ban", "бан/разбан", "moderator"),
    ("pref", "преф/-преф", "moderator"),
]

# ==================== ПЕРСОНАЛЬНЫЕ КОМАНДЫ ЧАТА ====================

_CUSTOM_CMDS_CACHE: dict[int, dict[str, dict]] = {}
def init_custom_commands_table():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_custom_commands (
                    id SERIAL PRIMARY KEY,
                    chat_id BIGINT NOT NULL,
                    trigger_key TEXT NOT NULL,
                    trigger_display TEXT NOT NULL,
                    response_html TEXT NOT NULL,
                    reply_only BOOLEAN NOT NULL DEFAULT FALSE,
                    UNIQUE (chat_id, trigger_key)
                )
            """)
            cur.execute("""
                ALTER TABLE chat_custom_commands
                ADD COLUMN IF NOT EXISTS reply_only BOOLEAN NOT NULL DEFAULT FALSE
            """)
        conn.commit()
        init_custom_cmd_logs_table()

    finally:
        conn.close()



def init_custom_cmd_logs_table():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_cmd_usage_logs (
                    id BIGSERIAL PRIMARY KEY,
                    chat_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    target_id BIGINT,
                    cmd_key TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_cmd_usage_user 
                ON chat_cmd_usage_logs (chat_id, user_id, created_at DESC)
            """)
        conn.commit()
    finally:
        conn.close()


def _log_custom_cmd_usage_db(chat_id: int, user_id: int, target_id: int | None, cmd_key: str):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO chat_cmd_usage_logs (chat_id, user_id, target_id, cmd_key, created_at)
                VALUES (%s, %s, %s, %s, NOW())
                """,
                (chat_id, user_id, target_id, cmd_key),
            )
        conn.commit()
    finally:
        conn.close()


def _get_last_cmd_usage_db(chat_id: int, user_id: int) -> dict | None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT cmd_key, target_id, created_at
                FROM chat_cmd_usage_logs
                WHERE chat_id = %s AND user_id = %s
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (chat_id, user_id),
            )
            row = cur.fetchone()
            if not row:
                return None
            return {
                "cmd_key": row[0],
                "target_id": int(row[1]) if row[1] else None,
                "created_at": row[2],
            }
    finally:
        conn.close()



def _list_custom_cmds_db(chat_id: int) -> list[dict]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, trigger_key, trigger_display, response_html, reply_only
                FROM chat_custom_commands
                WHERE chat_id = %s
                ORDER BY id ASC
                """,
                (chat_id,),
            )
            return [
                {
                    "id": int(r[0]),
                    "trigger_key": r[1],
                    "trigger_display": r[2],
                    "response_html": r[3],
                    "reply_only": bool(r[4]),
                }
                for r in cur.fetchall()
            ]
    finally:
        conn.close()


def _get_custom_cmd_by_id_db(chat_id: int, cmd_id: int) -> dict | None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, trigger_key, trigger_display, response_html, reply_only
                FROM chat_custom_commands
                WHERE chat_id = %s AND id = %s
                """,
                (chat_id, cmd_id),
            )
            row = cur.fetchone()
            if not row:
                return None
            return {
                "id": int(row[0]),
                "trigger_key": row[1],
                "trigger_display": row[2],
                "response_html": row[3],
                "reply_only": bool(row[4]),
            }
    finally:
        conn.close()


def _load_custom_cmds_map_db(chat_id: int) -> dict[str, dict]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT trigger_key, response_html, reply_only
                FROM chat_custom_commands
                WHERE chat_id = %s
                """,
                (chat_id,),
            )
            return {
                str(r[0]).lower(): {
                    "response_html": str(r[1]),
                    "reply_only": bool(r[2]),
                }
                for r in cur.fetchall()
            }
    finally:
        conn.close()


def _create_custom_cmd_db(
    chat_id: int,
    trigger_display: str,
    response_html: str,
    reply_only: bool = False,
) -> tuple[bool, int | str]:
    trigger_clean = trigger_display.strip()
    trigger_key = trigger_clean.lower()
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id FROM chat_custom_commands WHERE chat_id = %s AND trigger_key = %s",
                (chat_id, trigger_key),
            )
            if cur.fetchone():
                return False, "Команда с таким названием уже существует."
            cur.execute(
                """
                INSERT INTO chat_custom_commands (chat_id, trigger_key, trigger_display, response_html, reply_only)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING id
                """,
                (chat_id, trigger_key, trigger_clean, response_html, bool(reply_only)),
            )
            new_id = int(cur.fetchone()[0])
        conn.commit()
        _CUSTOM_CMDS_CACHE.pop(chat_id, None)
        return True, new_id
    finally:
        conn.close()


def _toggle_custom_cmd_reply_only_db(chat_id: int, cmd_id: int) -> bool | None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE chat_custom_commands
                SET reply_only = NOT reply_only
                WHERE chat_id = %s AND id = %s
                RETURNING reply_only
                """,
                (chat_id, cmd_id),
            )
            row = cur.fetchone()
        conn.commit()
        _CUSTOM_CMDS_CACHE.pop(chat_id, None)
        return bool(row[0]) if row else None
    finally:
        conn.close()


def _update_custom_cmd_name_db(chat_id: int, cmd_id: int, trigger_display: str) -> tuple[bool, str]:
    trigger_clean = trigger_display.strip()
    trigger_key = trigger_clean.lower()
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id FROM chat_custom_commands
                WHERE chat_id = %s AND trigger_key = %s AND id <> %s
                """,
                (chat_id, trigger_key, cmd_id),
            )
            if cur.fetchone():
                return False, "Команда с таким названием уже существует."
            cur.execute(
                """
                UPDATE chat_custom_commands
                SET trigger_key = %s, trigger_display = %s
                WHERE chat_id = %s AND id = %s
                """,
                (trigger_key, trigger_clean, chat_id, cmd_id),
            )
        conn.commit()
        _CUSTOM_CMDS_CACHE.pop(chat_id, None)
        return True, ""
    finally:
        conn.close()


def _update_custom_cmd_response_db(chat_id: int, cmd_id: int, response_html: str):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE chat_custom_commands
                SET response_html = %s
                WHERE chat_id = %s AND id = %s
                """,
                (response_html, chat_id, cmd_id),
            )
        conn.commit()
        _CUSTOM_CMDS_CACHE.pop(chat_id, None)
    finally:
        conn.close()


def _delete_custom_cmd_db(chat_id: int, cmd_id: int):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM chat_custom_commands WHERE chat_id = %s AND id = %s",
                (chat_id, cmd_id),
            )
        conn.commit()
        _CUSTOM_CMDS_CACHE.pop(chat_id, None)
    finally:
        conn.close()


# --- Построители меню команд ---

def _build_custom_cmds_list_menu(chat_id: int, cmds: list[dict]) -> tuple[str, InlineKeyboardMarkup]:
    lines = [
        "<b>📱 Персональные команды</b>\n",
        "Создавайте свои команды-триггеры для этого чата.\n",
    ]
    if cmds:
        lines.append(f"Всего команд: <b>{len(cmds)}</b>")
    else:
        lines.append("<i>Команд пока нет. Нажмите «Добавить команду».</i>")

    kb = [[InlineKeyboardButton("➕ Добавить команду", callback_data=f"st:cmd_add:{chat_id}")]]
    row = []
    for c in cmds:
        label = c["trigger_display"]
        if len(label) > 22:
            label = label[:21] + "…"
        row.append(InlineKeyboardButton(label, callback_data=f"st:cmd_edit:{chat_id}:{c['id']}"))
        if len(row) == 2:
            kb.append(row)
            row = []
    if row:
        kb.append(row)

    kb.append([InlineKeyboardButton("⬅️ Назад", callback_data=f"st:chat:{chat_id}")])
    return "\n".join(lines), InlineKeyboardMarkup(kb)


def _build_custom_cmd_editor_menu(
    chat_id: int,
    cmd_id: int,
    trigger_display: str | None,
    response_html: str | None,
    reply_only: bool = False,
) -> tuple[str, InlineKeyboardMarkup]:
    title = "➕ Новая команда" if cmd_id == 0 else "✏️ Редактирование команды"
    name_str = f"<code>{html.escape(trigger_display)}</code> ✅" if trigger_display else "❌ не задано"
    resp_str = "✅ задан" if response_html else "❌ не задан"
    reply_str = "да ✅" if reply_only else "нет ❌"
    reply_btn = "↩️ Только реплаем ✅" if reply_only else "↩️ Только реплаем ❌"

    text = (
        f"<b>{title}</b>\n\n"
        f"🏷 <b>Название команды:</b> {name_str}\n"
        f"💬 <b>Ответ команды:</b> {resp_str}\n"
        f"↩️ <b>Только реплаем:</b> {reply_str}\n\n"
        "<i>Настройте параметры и нажмите «Сохранить» (для новой команды).</i>"
    )
    kb = [
        [InlineKeyboardButton("🏷 Название команды", callback_data=f"st:cmd_set:{chat_id}:{cmd_id}:name")],
        [InlineKeyboardButton("💬 Ответ команды", callback_data=f"st:cmd_set:{chat_id}:{cmd_id}:resp")],
        [InlineKeyboardButton(reply_btn, callback_data=f"st:cmd_rep:{chat_id}:{cmd_id}")],
        [InlineKeyboardButton("👀 Просмотр ответа", callback_data=f"st:cmd_view:{chat_id}:{cmd_id}")],
    ]
    if cmd_id == 0:
        kb.append([InlineKeyboardButton("✅ Сохранить команду", callback_data=f"st:cmd_save:{chat_id}")])
    else:
        kb.append([InlineKeyboardButton("🗑 Удалить команду", callback_data=f"st:cmd_del:{chat_id}:{cmd_id}")])
    kb.append([InlineKeyboardButton("⬅️ Назад", callback_data=f"st:cmd:{chat_id}")])
    return text, InlineKeyboardMarkup(kb)


# --- Обработка ввода текста (название / ответ) ---

async def _handle_custom_cmd_input(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    state: dict,
) -> bool:
    message = update.effective_message
    chat_id = state["chat_id"]
    cmd_id = int(state.get("cmd_id", 0))
    field = state.get("field")
    raw_text = (message.text or "").strip()
    async def _show_editor(notice: str = ""):
        if cmd_id == 0:
            draft = context.user_data.get("custom_cmd_draft") or {"chat_id": chat_id}
            trig = draft.get("trigger")
            resp = draft.get("response_html")
            rep_only = bool(draft.get("reply_only", False))
        else:
            item = await asyncio.to_thread(_get_custom_cmd_by_id_db, chat_id, cmd_id)
            if not item:
                cmds = await asyncio.to_thread(_list_custom_cmds_db, chat_id)
                t, m = _build_custom_cmds_list_menu(chat_id, cmds)
                await message.reply_text("Команда не найдена.\n\n" + t, parse_mode=ParseMode.HTML, reply_markup=m)
                return
            trig = item["trigger_display"]
            resp = item["response_html"]
            rep_only = bool(item.get("reply_only", False))
        t, m = _build_custom_cmd_editor_menu(chat_id, cmd_id, trig, resp, rep_only)
        full_text = f"{notice}\n\n{t}" if notice else t
        await message.reply_text(full_text, parse_mode=ParseMode.HTML, reply_markup=m)

    if raw_text.lower() == "отмена":
        context.user_data.pop("settings_input", None)
        await _show_editor("Отменено.")
        return True

    if field == "name":
        if not raw_text:
            await message.reply_text("❌ Отправь текстовое название команды (или «отмена»).")
            return True
        if len(raw_text) > 64:
            await message.reply_text("❌ Название команды не должно быть длиннее 64 символов.")
            return True

        if cmd_id == 0:
            draft = context.user_data.setdefault(
                "custom_cmd_draft",
                {"chat_id": chat_id, "trigger": None, "response_html": None},
            )
            draft["trigger"] = raw_text
            context.user_data.pop("settings_input", None)
            await _show_editor(f"✅ Название задано: <code>{html.escape(raw_text)}</code>")
            return True

        ok, err = await asyncio.to_thread(_update_custom_cmd_name_db, chat_id, cmd_id, raw_text)
        if not ok:
            await message.reply_text(f"❌ {err}\nОтправь другое название (или «отмена»).")
            return True
        context.user_data.pop("settings_input", None)
        await _show_editor("✅ Название команды обновлено!")
        return True

    if field == "resp":
        saved_html = message.text_html if message.entities else (message.text or "")
        if not saved_html.strip():
            await message.reply_text("❌ Отправь текст ответа для команды (или «отмена»).")
            return True

        if cmd_id == 0:
            draft = context.user_data.setdefault(
                "custom_cmd_draft",
                {"chat_id": chat_id, "trigger": None, "response_html": None},
            )
            draft["response_html"] = saved_html
            context.user_data.pop("settings_input", None)
            await _show_editor("✅ Ответ задан!")
            return True

        await asyncio.to_thread(_update_custom_cmd_response_db, chat_id, cmd_id, saved_html)
        context.user_data.pop("settings_input", None)
        await _show_editor("✅ Ответ команды обновлён!")
        return True

    return False


def _replace_cmd_placeholder(text: str, name: str, value: str) -> str:
    name_pat = (
        name.replace("e", "[eе]")
        .replace("a", "[aа]")
        .replace("o", "[oо]")
        .replace("c", "[cс]")

    )
    pattern = re.compile(
        rf"(?:\{{|&#123;|&lcub;)\s*(?:<[^>]+>\s*)*{name_pat}(?:\s*<[^>]+>)*\s*(?:\}}|&#125;|&rcub;)",
        flags=re.IGNORECASE,
    )
    return pattern.sub(lambda _: value, text)

def init_card_universe_table():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS user_card_universe (
                    user_id BIGINT PRIMARY KEY,
                    universe VARCHAR(64) NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
        conn.commit()
    finally:
        conn.close()


def _get_user_universe_db(user_id: int) -> str | None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT universe FROM user_card_universe WHERE user_id = %s",
                (user_id,),
            )
            row = cur.fetchone()
            return row[0] if row else None
    finally:
        conn.close()

CARD_UNIVERSES = {
    "love_iska": {
        "title": "Лав Иска",
        "emoji": "💖",
        "triggers": ("лав иска", "лависка", "/love_iska"),
    },
    "moba": {
        "title": "Моба",
        "emoji": "⚔️",
        "triggers": ("моба", "/moba"),
    },
    "abyss": {
        "title": "Абусс",
        "emoji": "🌌",
        "triggers": ("абусс", "абисс", "/abyss"),
    },
}
async def handle_universe_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    query = update.callback_query
    if not query or not query.data:
        return False

    data = query.data
    user = query.from_user

    if data == "univ:menu":
        await query.answer()
        cur_key = await asyncio.to_thread(_get_user_universe_db, user.id)
        cur_name = CARD_UNIVERSES.get(cur_key, {}).get("title", "Не выбрана")
        cur_emoji = CARD_UNIVERSES.get(cur_key, {}).get("emoji", "❓")
        text = (
            f"<b>🌌 Выбор вселенной карт</b>\n\n"
            f"Текущая вселенная: <b>{cur_emoji} {cur_name}</b>\n\n"
            f"Выберите вселенную, из которой вы хотите получать карты по команде <code>карта</code>:"
        )
        await query.edit_message_text(
            text,
            parse_mode=ParseMode.HTML,
            reply_markup=_build_universe_picker_markup(),
        )
        return True

    if data.startswith("univ:set:"):
        key = data.split(":", 2)[2]
        if key not in CARD_UNIVERSES:
            await query.answer("Неизвестная вселенная.", show_alert=True)
            return True

        await asyncio.to_thread(_set_user_universe_db, user.id, key)
        u_info = CARD_UNIVERSES[key]
        await query.answer(f"Вселенная установлена: {u_info['title']} ✅")

        text = (
            f"<blockquote>{u_info['emoji']} <b>Вселенная выбрана: {u_info['title']}</b></blockquote>\n"
            f"└ Теперь по команде <code>карта</code> или <code>карту</code> вы будете получать карточки этой вселенной!\n\n"
            f"<i>Вы всегда можете изменить её командой <code>моя вселенная</code>.</i>"
        )
        await query.edit_message_text(
            text,
            parse_mode=ParseMode.HTML,
        )
        return True

    return False


def _build_universe_picker_markup() -> InlineKeyboardMarkup:
    buttons = []
    for key, data in CARD_UNIVERSES.items():
        buttons.append([
            InlineKeyboardButton(
                f"{data['emoji']} {data['title']}",
                callback_data=f"univ:set:{key}",
            )
        ])
    return InlineKeyboardMarkup(buttons)

def _set_user_universe_db(user_id: int, universe: str) -> None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO user_card_universe (user_id, universe, updated_at)
                VALUES (%s, %s, NOW())
                ON CONFLICT (user_id) DO UPDATE
                SET universe = EXCLUDED.universe,
                    updated_at = NOW()
                """,
                (user_id, universe),
            )
        conn.commit()
    finally:
        conn.close()

async def handle_custom_command_trigger(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    message = update.effective_message
    if not message or not message.from_user or not message.chat or not message.text:
        return False
    if message.chat.type not in ("group", "supergroup"):
        return False

    chat_id = message.chat.id
    cmd_map = _CUSTOM_CMDS_CACHE.get(chat_id)
    if cmd_map is None:
        cmd_map = await asyncio.to_thread(_load_custom_cmds_map_db, chat_id)
        _CUSTOM_CMDS_CACHE[chat_id] = cmd_map

    if not cmd_map:
        return False

    key = message.text.strip().lower()
    cmd_cfg = cmd_map.get(key)
    if not cmd_cfg:
        return False

    sender = message.from_user

    # Определяем реального пользователя из реплая (игнорируем служебные события форума)
    reply_msg = message.reply_to_message
    target_user = None
    if (
        reply_msg
        and not getattr(reply_msg, "forum_topic_created", None)
        and not getattr(reply_msg, "forum_topic_edited", None)
        and reply_msg.from_user
    ):
        target_user = reply_msg.from_user

    # Проверка режима «Только реплаем»
    if cmd_cfg.get("reply_only"):
        if not target_user or target_user.id == sender.id:
            await message.reply_text("↩️ Эту команду нужно использовать ответом на сообщение другого пользователя.")
            return True

    raw_template = cmd_cfg["response_html"]
    logger.info(
        "CUSTOM CMD key=%r target=%s raw=%r",
        key,
        target_user.id if target_user else None,
        raw_template,
    )

    rendered = raw_template
    safe_name = html.escape(sender.first_name or "Участник")
    user_mention = f'<a href="tg://user?id={sender.id}">{safe_name}</a>'
    user_uname = html.escape(f"@{sender.username}" if sender.username else safe_name)

    rendered = _replace_cmd_placeholder(rendered, "user", user_mention)
    rendered = _replace_cmd_placeholder(rendered, "mention", user_mention)
    rendered = _replace_cmd_placeholder(rendered, "name", safe_name)
    rendered = _replace_cmd_placeholder(rendered, "username", user_uname)
    rendered = _replace_cmd_placeholder(rendered, "chat", html.escape(message.chat.title or ""))

    if target_user:
        t_name = html.escape(target_user.first_name or "Участник")
        t_mention = f'<a href="tg://user?id={target_user.id}">{t_name}</a>'
        t_uname = html.escape(f"@{target_user.username}" if target_user.username else t_name)

        rendered = _replace_cmd_placeholder(rendered, "target", t_mention)
        rendered = _replace_cmd_placeholder(rendered, "target_name", t_name)
        rendered = _replace_cmd_placeholder(rendered, "target_username", t_uname)

    try:
        await message.reply_text(
            rendered,
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )
        t_id = target_user.id if target_user else None
        await asyncio.to_thread(_log_custom_cmd_usage_db, chat_id, sender.id, t_id, key)
    except Exception:
        logger.exception("Ошибка отправки персональной команды %r в чат %s", key, chat_id)
    return True


def init_rules_tables():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_rules_settings (
                    chat_id BIGINT PRIMARY KEY,
                    text_html TEXT,
                    media_type TEXT,
                    media_file_id TEXT,
                    buttons_json TEXT,
                    media_below_text BOOLEAN NOT NULL DEFAULT FALSE
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_command_permissions (
                    chat_id BIGINT NOT NULL,
                    command TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    PRIMARY KEY (chat_id, command)
                )
            """)
            # Снимаем старый CHECK, если таблица уже была создана с 'admin'/'private'
            cur.execute("""
                ALTER TABLE chat_command_permissions
                DROP CONSTRAINT IF EXISTS chat_command_permissions_mode_check
            """)
            cur.execute("""
                UPDATE chat_command_permissions
                SET mode = 'moderator'
                WHERE mode = 'admin'
            """)
            cur.execute("""
                UPDATE chat_command_permissions
                SET mode = 'all'
                WHERE mode = 'private'
            """)
        conn.commit()
    finally:
        conn.close()

def _get_rules_settings_db(chat_id: int) -> dict:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT text_html, media_type, media_file_id, buttons_json, media_below_text
                FROM chat_rules_settings
                WHERE chat_id = %s
                """,
                (chat_id,),
            )
            row = cur.fetchone()
            if not row:
                return {
                    "chat_id": chat_id,
                    "text_html": None,
                    "media_type": None,
                    "media_file_id": None,
                    "buttons_json": None,
                    "media_below_text": False,
                }
            return {
                "chat_id": chat_id,
                "text_html": row[0],
                "media_type": row[1],
                "media_file_id": row[2],
                "buttons_json": row[3],
                "media_below_text": bool(row[4]),
            }
    finally:
        conn.close()


def _update_rules_field_db(chat_id: int, updates: dict):
    allowed = {"text_html", "media_type", "media_file_id", "buttons_json", "media_below_text"}
    clean = {k: v for k, v in updates.items() if k in allowed}
    if not clean:
        return
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO chat_rules_settings (chat_id) VALUES (%s) ON CONFLICT (chat_id) DO NOTHING",
                (chat_id,),
            )
            set_clause = ", ".join(f"{k} = %s" for k in clean.keys())
            values = list(clean.values()) + [chat_id]
            cur.execute(
                f"UPDATE chat_rules_settings SET {set_clause} WHERE chat_id = %s",
                values,
            )
        conn.commit()
    finally:
        conn.close()


def _get_command_perm_db(chat_id: int, command: str, default: str = "all") -> str:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT mode FROM chat_command_permissions WHERE chat_id = %s AND command = %s",
                (chat_id, command),
            )
            row = cur.fetchone()
            return row[0] if row and row[0] in PERM_MODE_LABELS else default
    finally:
        conn.close()


def _set_command_perm_db(chat_id: int, command: str, mode: str):
    if mode not in PERM_MODE_LABELS:
        return
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO chat_command_permissions (chat_id, command, mode)
                VALUES (%s, %s, %s)
                ON CONFLICT (chat_id, command) DO UPDATE SET mode = EXCLUDED.mode
                """,
                (chat_id, command, mode),
            )
        conn.commit()
    finally:
        conn.close()


def _build_rules_main_menu(chat_id: int) -> tuple[str, InlineKeyboardMarkup]:
    text = (
        "<b>📜 Правила группы</b>\n"
        "В этом меню вы можете управлять правилами группы, "
        "которые будут отображаться с командой <code>/rules</code>.\n\n"
        'Чтобы изменить, кто может использовать команду <code>/rules</code>, '
        'перейдите в раздел "Права на команды".'
    )
    kb = [
        [InlineKeyboardButton("✍🏻 Настроить сообщение", callback_data=f"st:rul_cfg:{chat_id}")],
        [InlineKeyboardButton("🕹 Права на команды", callback_data=f"st:perms:{chat_id}")],
        [InlineKeyboardButton("⬅️ Назад", callback_data=f"st:chat:{chat_id}")],
    ]
    return text, InlineKeyboardMarkup(kb)


def _build_rules_config_menu(chat_id: int, cfg: dict) -> tuple[str, InlineKeyboardMarkup]:
    has_text = "✅" if cfg.get("text_html") else "❌"
    has_media = "✅" if (cfg.get("media_type") and cfg.get("media_file_id")) else "❌"
    has_btns = "✅" if cfg.get("buttons_json") else "❌"
    media_below = "✅" if cfg.get("media_below_text") else "❌"

    text = (
        "<b>📜 Правила</b>\n\n"
        f"📄 Текст {has_text}\n"
        f"📸 Медиа {has_media}\n"
        f"🔠 URL - кнопки {has_btns}\n\n"
        "<i>👈 Используйте кнопки ниже, чтобы выбрать то, что вы хотите установить</i>"
    )
    kb = [
        [
            InlineKeyboardButton("📄 Текст", callback_data=f"st:rul_set:{chat_id}:text"),
            InlineKeyboardButton("👀 Просмотр", callback_data=f"st:rul_view:{chat_id}:text"),
        ],
        [
            InlineKeyboardButton("📸 Медиа", callback_data=f"st:rul_set:{chat_id}:media"),
            InlineKeyboardButton("👀 Просмотр", callback_data=f"st:rul_view:{chat_id}:media"),
        ],
        [
            InlineKeyboardButton("🔠 URL - кнопки", callback_data=f"st:rul_set:{chat_id}:buttons"),
            InlineKeyboardButton("👀 Просмотр", callback_data=f"st:rul_view:{chat_id}:buttons"),
        ],
        [InlineKeyboardButton(f"🖼 Медиа под текстом {media_below}", callback_data=f"st:rul_pos:{chat_id}")],
        [InlineKeyboardButton("👀 Полный предпросмотр", callback_data=f"st:rul_view:{chat_id}:full")],
        [InlineKeyboardButton("⬅️ Назад", callback_data=f"st:rul:{chat_id}")],
    ]
    return text, InlineKeyboardMarkup(kb)


def _build_cmd_perms_menu(chat_id: int, back_cb: str | None = None, origin: str = "rul") -> tuple[str, InlineKeyboardMarkup]:
    lines = [
        "<b>🕹 Права на Команды</b>",
        "В этом меню вы можете настроить права следующих команд.",
        "",
        "❌ = Никто  |  👥 = Все",
        "⛑ = Хелперы (и выше)",
        "👮 = Модераторы (и выше)",
        "<i>Владелец и Создатель наследуют все права.</i>",
        "",
    ]
    kb = [
        [
            InlineKeyboardButton("Команда", callback_data="st:noop"),
            InlineKeyboardButton("❌", callback_data="st:noop"),
            InlineKeyboardButton("👥", callback_data="st:noop"),
            InlineKeyboardButton("⛑", callback_data="st:noop"),
            InlineKeyboardButton("👮", callback_data="st:noop"),
        ]
    ]
    mode_buttons = [
        ("none", "❌"),
        ("all", "👥"),
        ("helper", "⛑"),
        ("moderator", "👮"),
    ]
    for cmd_key, cmd_label, default_mode in PERM_COMMANDS:
        current_mode = _get_command_perm_db(chat_id, cmd_key, default_mode)
        lines.append(f"• <code>{cmd_label}</code> » {PERM_MODE_LABELS[current_mode]}")
        row = [InlineKeyboardButton(cmd_label, callback_data="st:noop")]
        for mode_key, emoji in mode_buttons:
            extra = {"api_kwargs": {"style": "success"}} if mode_key == current_mode else {}
            row.append(
                InlineKeyboardButton(
                    emoji,
                    callback_data=f"st:perm_set:{chat_id}:{cmd_key}:{mode_key}:{origin}",
                    **extra,
                )
            )
        kb.append(row)

    default_back = f"st:mod:{chat_id}" if origin == "mod" else f"st:rul:{chat_id}"
    kb.append([InlineKeyboardButton("⬅️ Назад", callback_data=back_cb or default_back)])
    return "\n".join(lines), InlineKeyboardMarkup(kb)


async def _is_chat_admin_or_owner(bot, chat_id: int, user_id: int) -> bool:
    if user_id == ADMIN_ID:
        return True
    try:
        member = await bot.get_chat_member(chat_id, user_id)
        return member.status in ("creator", "administrator")
    except Exception:
        return False


async def _execute_rules_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if not message or not message.from_user or not message.chat:
        return
    chat = message.chat
    user = message.from_user

    if chat.type not in ("group", "supergroup"):
        await message.reply_text("Команда /rules работает в группах.")
        return

    perm = await asyncio.to_thread(_get_command_perm_db, chat.id, "rules", "all")
    if perm == "none":
        return
    if perm in ("helper", "moderator"):
        level = await get_user_mod_level(context.bot, chat.id, user.id)
        if level < MOD_ROLE_LEVELS[perm]:
            return


    # perm == "all" или разрешённый "admin"
    try:
        await _send_welcome_payload(
            context.bot,
            chat.id,
            cfg,
            user,
            chat_title,
            thread_id=getattr(message, "message_thread_id", None),
            only="full",
        )
    except Exception:
        logger.exception("Ошибка отправки правил в чат %s", chat.id)


async def rules_command_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await _execute_rules_command(update, context)


async def handle_rules_text_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    message = update.effective_message
    if not message or not message.text:
        return False
    if not re.match(r"^(?:/rules(?:@[A-Za-z0-9_]+)?|правила)$", message.text.strip(), flags=re.IGNORECASE):
        return False
    await _execute_rules_command(update, context)
    return True

# ==================== МОДЕРАЦИЯ: РОЛИ, АДМИНЫ, /staff ====================

MOD_ROLE_LEVELS = {
    "helper": 1,
    "moderator": 2,
    "owner": 3,
    "creator": 4,
}

MOD_ROLE_ORDER = ("creator", "owner", "moderator", "helper")

MOD_ROLE_META = {
    "creator": {
        "emoji": "🌟",
        "title": "Создатель",
        "card_html": (
            "<b>🌟 Создатель</b>\n"
            "➕ Имеет все права во всех группах, где есть бот\n"
            "➕ Нельзя снять или изменить эту роль\n"
            "➕ Может назначать и снимать модераторов и хелперов\n"
            "➕ Управляет настройками бота\n"
            "<b>Команды:</b> постоянная роль (ID владельца бота)"
        ),
    },
    "owner": {
        "emoji": "<tg-emoji emoji-id='5807868868886009920'>👑</tg-emoji>",
        "title": "Владелец",
        "card_html": (
            "<b><tg-emoji emoji-id='5807868868886009920'>👑</tg-emoji> Владелец</b>\n"
            "➕ Имеет все функции, кроме функций Создателя\n"
            "➕ Имеет все права Модератора и Хелпера\n"
            "➕ Может назначать и снимать модераторов и хелперов\n"
            "➖ Роль выдаётся автоматически создателю чата в Telegram\n"
            "<b>Команды:</b> выдаётся автоматически"
        ),
    },
    "moderator": {
        "emoji": "<tg-emoji emoji-id='5942877472163892475'>👮</tg-emoji>",
        "title": "Модератор",
        "card_html": (
            "<b><tg-emoji emoji-id='5942877472163892475'>👮</tg-emoji> Модератор</b>\n"
            "➕ Имеет все права Хелпера\n"
            "➕ Может выдавать бан, мут и предупреждения (пред)\n"
            "➕ Может назначать и снимать хелперов\n"
            "➖ Назначить/снять может только Владелец или Создатель\n"
            "<b>Команды:</b> <code>+модер</code> / <code>-модер</code>"
        ),
    },
    "helper": {
        "emoji": "<tg-emoji emoji-id='5942877472163892475'>⛑</tg-emoji>",
        "title": "Хелпер",
        "card_html": (
            "<b><tg-emoji emoji-id='5942877472163892475'>⛑</tg-emoji> Хелпер</b>\n"
            "➕ Может выдавать предупреждения (пред)\n"
            "➕ Может вызывать списки\n"
            "➕ Может подтверждать наказания\n"
            "➕ Может удалять сообщения\n"
            "➖ Назначить/снять может Модератор, Владелец или Создатель\n"
            "<b>Команды:</b> <code>+хелпер</code> / <code>-хелпер</code>"
        ),
    },
}


def init_moderation_tables():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_staff_roles (
                    chat_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    role TEXT NOT NULL CHECK (role IN ('moderator', 'helper')),
                    assigned_by BIGINT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (chat_id, user_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_hidden_admins (
                    chat_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    PRIMARY KEY (chat_id, user_id)
                )
            """)
        conn.commit()
    finally:
        conn.close()


def _get_staff_roles_db(chat_id: int) -> dict[int, str]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT user_id, role FROM chat_staff_roles WHERE chat_id = %s ORDER BY created_at ASC",
                (chat_id,),
            )
            return {int(r[0]): str(r[1]) for r in cur.fetchall()}
    finally:
        conn.close()


def _get_user_db_role(chat_id: int, user_id: int) -> str | None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT role FROM chat_staff_roles WHERE chat_id = %s AND user_id = %s",
                (chat_id, user_id),
            )
            row = cur.fetchone()
            return str(row[0]) if row else None
    finally:
        conn.close()


def _set_staff_role_db(chat_id: int, user_id: int, role: str, assigned_by: int):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO chat_staff_roles (chat_id, user_id, role, assigned_by, created_at)
                VALUES (%s, %s, %s, %s, NOW())
                ON CONFLICT (chat_id, user_id) DO UPDATE
                SET role = EXCLUDED.role,
                    assigned_by = EXCLUDED.assigned_by
                """,
                (chat_id, user_id, role, assigned_by),
            )
        conn.commit()
    finally:
        conn.close()


def _remove_staff_role_db(chat_id: int, user_id: int) -> bool:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM chat_staff_roles WHERE chat_id = %s AND user_id = %s",
                (chat_id, user_id),
            )
            deleted = cur.rowcount > 0
        conn.commit()
        return deleted
    finally:
        conn.close()


def _get_hidden_admins_db(chat_id: int) -> set[int]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT user_id FROM chat_hidden_admins WHERE chat_id = %s", (chat_id,))
            return {int(r[0]) for r in cur.fetchall()}
    finally:
        conn.close()


def _toggle_hidden_admin_db(chat_id: int, user_id: int) -> bool:
    """Возвращает True, если админ теперь скрыт."""
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM chat_hidden_admins WHERE chat_id = %s AND user_id = %s",
                (chat_id, user_id),
            )
            if cur.fetchone():
                cur.execute(
                    "DELETE FROM chat_hidden_admins WHERE chat_id = %s AND user_id = %s",
                    (chat_id, user_id),
                )
                hidden = False
            else:
                cur.execute(
                    "INSERT INTO chat_hidden_admins (chat_id, user_id) VALUES (%s, %s)",
                    (chat_id, user_id),
                )
                hidden = True
        conn.commit()
        return hidden
    finally:
        conn.close()


async def get_user_mod_level(bot, chat_id: int, user_id: int) -> int:
    if user_id == ADMIN_ID:
        return MOD_ROLE_LEVELS["creator"]
    try:
        member = await bot.get_chat_member(chat_id, user_id)
        if member.status == "creator":
            return MOD_ROLE_LEVELS["owner"]
    except Exception:
        pass
    db_role = await asyncio.to_thread(_get_user_db_role, chat_id, user_id)
    return MOD_ROLE_LEVELS.get(db_role or "", 0)


async def _collect_chat_staff_by_role(bot, chat_id: int) -> dict[str, list[dict]]:
    """Собирает участников по 4 ролям без дублей (по высшей роли)."""
    grouped: dict[str, list[dict]] = {r: [] for r in MOD_ROLE_ORDER}
    seen_ids: set[int] = set()

    # 1. Создатель (всегда ADMIN_ID)
    seen_ids.add(ADMIN_ID)
    grouped["creator"].append({"user_id": ADMIN_ID})

    # 2. Владелец (только creator чата в Telegram)
    try:
        tg_admins = await bot.get_chat_administrators(chat_id)
        for adm in tg_admins:
            u = adm.user
            if adm.status == "creator" and u.id not in seen_ids:
                seen_ids.add(u.id)
                grouped["owner"].append({"user_id": u.id, "user_obj": u})
    except Exception as e:
        logger.warning("Не удалось получить администраторов чата %s: %s", chat_id, e)

    # 3–4. Модераторы и хелперы из БД
    db_roles = await asyncio.to_thread(_get_staff_roles_db, chat_id)
    for uid, role in db_roles.items():
        if uid in seen_ids or role not in ("moderator", "helper"):
            continue
        seen_ids.add(uid)
        grouped[role].append({"user_id": uid})

    return grouped


async def _resolve_staff_display(bot, chat_id: int, entry: dict) -> tuple[str, str]:
    """Возвращает (short_label_for_button, html_mention_for_chat)."""
    uid = entry["user_id"]
    u = entry.get("user_obj")
    if not u:
        try:
            cm = await bot.get_chat_member(chat_id, uid)
            u = cm.user
        except Exception:
            u = None

    if u:
        uname = u.username
        fname = u.first_name or str(uid)
        if uname:
            return f"@{uname}", f"@{html.escape(uname)}"
        return fname[:24], f'<a href="tg://user?id={uid}">{html.escape(fname)}</a>'

    cached = _USER_CACHE_MEM.get(uid) if "_USER_CACHE_MEM" in globals() else None
    if cached:
        uname, fname = cached
        if uname:
            return f"@{uname}", f"@{html.escape(uname)}"
        if fname:
            return fname[:24], f'<a href="tg://user?id={uid}">{html.escape(fname)}</a>'

    return f"ID {uid}", f'<a href="tg://user?id={uid}">{uid}</a>'


# --- Построители меню «Модерация» ---
def _build_moderation_main_menu(chat_id: int) -> tuple[str, InlineKeyboardMarkup]:
    text = (
        "<b>🛡 Модерация</b>\n\n"
        "Управляйте ролями персонала, варнами, мутами, банами и правами команд в этом чате."
    )
    kb = [
        [
            InlineKeyboardButton("👥 Админы", callback_data=f"st:adm:{chat_id}"),
            InlineKeyboardButton("🕹 Команды", callback_data=f"st:perms:{chat_id}:mod"),
        ],
        [
            InlineKeyboardButton("⚠️ Настройки варнов", callback_data=f"st:warn_cfg:{chat_id}"),
        ],
        [
            InlineKeyboardButton("🔇 Список мутов", callback_data=f"st:mute_list:{chat_id}"),
            InlineKeyboardButton("⛔️ Бан-лист", callback_data=f"st:ban_list:{chat_id}"),
        ],
        [InlineKeyboardButton("⬅️ Назад", callback_data=f"st:chat:{chat_id}")],
    ]
    return text, InlineKeyboardMarkup(kb)


async def _build_admins_roles_menu(bot, chat_id: int) -> tuple[str, InlineKeyboardMarkup]:
    grouped = await _collect_chat_staff_by_role(bot, chat_id)
    hidden = await asyncio.to_thread(_get_hidden_admins_db, chat_id)

    lines = [
        "<b>👥 Роли пользователей</b>",
        "Выберите роль, чтобы посмотреть её права, список админов и скрыть/показать их в команде <code>админы</code>.",
        "",
    ]
    for role in MOD_ROLE_ORDER:
        meta = MOD_ROLE_META[role]
        count = len(grouped[role])
        hidden_count = sum(1 for e in grouped[role] if e["user_id"] in hidden)
        suffix = f" (скрыто: {hidden_count})" if hidden_count else ""
        lines.append(f"{meta['emoji']} <b>{meta['title']}</b>: {count}{suffix}")

    kb = [
        [
            InlineKeyboardButton("🌟 Создатель", callback_data=f"st:role:{chat_id}:creator"),
            InlineKeyboardButton("👑 Владелец", callback_data=f"st:role:{chat_id}:owner"),
        ],
        [
            InlineKeyboardButton("👮 Модератор", callback_data=f"st:role:{chat_id}:moderator"),
            InlineKeyboardButton("⛑ Хелпер", callback_data=f"st:role:{chat_id}:helper"),
        ],
        [InlineKeyboardButton("⬅️ Назад", callback_data=f"st:mod:{chat_id}")],
    ]
    return "\n".join(lines), InlineKeyboardMarkup(kb)


async def _build_role_card_menu(bot, chat_id: int, role: str) -> tuple[str, InlineKeyboardMarkup]:
    meta = MOD_ROLE_META[role]
    grouped = await _collect_chat_staff_by_role(bot, chat_id)
    hidden = await asyncio.to_thread(_get_hidden_admins_db, chat_id)
    members = grouped.get(role, [])

    lines = [meta["card_html"], ""]
    kb = []

    if members:
        lines.append("<b>Участники с этой ролью:</b>")
        for entry in members:
            uid = entry["user_id"]
            btn_name, html_name = await _resolve_staff_display(bot, chat_id, entry)
            is_hidden = uid in hidden
            status_mark = " (скрыт)" if is_hidden else ""
            lines.append(f"• {html_name}{status_mark}")
            if is_hidden:
                btn_text = f"👁 Показать {btn_name}"
            else:
                btn_text = f"🙈 Скрыть {btn_name}"
            kb.append([InlineKeyboardButton(btn_text, callback_data=f"st:adm_h:{chat_id}:{role}:{uid}")])
    else:
        lines.append("<i>С этой ролью пока никого нет.</i>")

    kb.append([InlineKeyboardButton("⬅️ Вернуться к ролям", callback_data=f"st:adm:{chat_id}")])
    return "\n".join(lines), InlineKeyboardMarkup(kb)


# --- Команда «админы» / «/staff» ---

async def _execute_staff_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if not message or not message.from_user or not message.chat:
        return
    chat = message.chat
    user = message.from_user

    if chat.type not in ("group", "supergroup"):
        await message.reply_text("Команда /staff (админы) работает в группах.")
        return

    perm = await asyncio.to_thread(_get_command_perm_db, chat.id, "staff", "all")
    if perm == "none":
        return
    if perm in ("helper", "moderator"):
        level = await get_user_mod_level(context.bot, chat.id, user.id)
        if level < MOD_ROLE_LEVELS[perm]:
            return

    grouped = await _collect_chat_staff_by_role(context.bot, chat.id)
    hidden = await asyncio.to_thread(_get_hidden_admins_db, chat.id)

    sections = ["<b><tg-emoji emoji-id='5875271289605722323'>🔥</tg-emoji> Состав администрации</b>"]
    any_shown = False

    for role in MOD_ROLE_ORDER:
        visible = [e for e in grouped[role] if e["user_id"] not in hidden]
        if not visible:
            continue
        any_shown = True
        meta = MOD_ROLE_META[role]
        lines = [f"\n<blockquote>{meta['emoji']} <b>{meta['title']}</b></blockquote>"]
        for entry in visible:
            _, html_name = await _resolve_staff_display(context.bot, chat.id, entry)
            lines.append(f"└ {html_name}")
        sections.append("\n".join(lines))
        
    if not any_shown:
        sections.append("\n<i>Список персонала пуст.</i>")
    staff_html = "\n".join(sections)
    await message.reply_text(  staff_html,  parse_mode=ParseMode.HTML,   disable_web_page_preview=True  )


async def staff_command_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await _execute_staff_command(update, context)


async def handle_staff_text_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    message = update.effective_message
    if not message or not message.text:
        return False
    if not re.match(r"^(?:/staff(?:@[A-Za-z0-9_]+)?|админы)$", message.text.strip(), flags=re.IGNORECASE):
        return False
    await _execute_staff_command(update, context)
    return True


# --- Команды назначения ролей: +модер / -модер / +хелпер / -хелпер ---

async def handle_mod_role_change_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    message = update.effective_message
    if not message or not message.from_user or not message.chat or not message.text:
        return False

    m = re.match(r"^([+-])\s*(модер(?:атор)?|хелпер)(?:\s+(.+))?$", message.text.strip(), flags=re.IGNORECASE)
    if not m:
        return False

    if message.chat.type not in ("group", "supergroup"):
        await message.reply_text("Эта команда работает только в группах.")
        return True

    sign = m.group(1)
    role_word = m.group(2).lower()
    raw_arg = m.group(3)
    target_role = "moderator" if role_word.startswith("модер") else "helper"
    role_title = MOD_ROLE_META[target_role]["title"]

    actor = message.from_user
    chat_id = message.chat.id
    actor_level = await get_user_mod_level(context.bot, chat_id, actor.id)

    # Проверка прав назначающего
    required_level = MOD_ROLE_LEVELS["owner"] if target_role == "moderator" else MOD_ROLE_LEVELS["moderator"]
    if actor_level < required_level:
        if target_role == "moderator":
            await message.reply_text("<tg-emoji emoji-id='5823396554345549784'>❌</tg-emoji> Назначать и снимать модераторов могут только Владелец и Создатель")
        else:
            await message.reply_text("<tg-emoji emoji-id='5823396554345549784'>❌</tg-emoji> Назначать и снимать хелперов могут только Модератор, Владелец и Создатель")
        return True

    target = await _resolve_target_user(message, raw_arg)
    if not target:
        return True

    target_id = target[0]
    if target_id == ADMIN_ID:
        await message.reply_text("❌ Нельзя изменить роль Создателя.")
        return True

    target_level = await get_user_mod_level(context.bot, chat_id, target_id)
    if target_level >= MOD_ROLE_LEVELS["owner"]:
        await message.reply_text("❌ Нельзя изменить роль Владельца чата.")
        return True

    # Модератор не может менять роль другого модератора
    if actor_level < MOD_ROLE_LEVELS["owner"] and target_level >= MOD_ROLE_LEVELS["moderator"]:
        await message.reply_text("❌ Вы не можете изменить роль Модератора.")
        return True

    _, target_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": target_id})
    role_emoji = MOD_ROLE_META[target_role]["emoji"]
    single_role_title = "Модератор" if target_role == "moderator" else "Хелпер"

    if sign == "+":
        await asyncio.to_thread(_set_staff_role_db, chat_id, target_id, target_role, actor.id)
        await message.reply_text(
            f"<blockquote>{role_emoji} <b>{single_role_title}</b></blockquote>\n"
            f"└ {target_html} назначен!",
            parse_mode=ParseMode.HTML,
        )
    else:
        cur_db_role = await asyncio.to_thread(_get_user_db_role, chat_id, target_id)
        if cur_db_role != target_role:
            await message.reply_text(
                f"У {target_html} сейчас нет роли <b>{single_role_title}</b>.",
                parse_mode=ParseMode.HTML,
            )
            return True
        await asyncio.to_thread(_remove_staff_role_db, chat_id, target_id)
        await message.reply_text(
            f"<blockquote>{role_emoji} <b>{single_role_title}</b></blockquote>\n"
            f"└ С {target_html} снята роль!",
            parse_mode=ParseMode.HTML,
        )
    return True

# ==================== МОДЕРАЦИЯ: ВАРНЫ, БАНЫ, ПРЕФИКСЫ ====================

WARN_ACTION_LABELS = {
    "off": "Выкл",
    "kick": "Исключить",
    "mute": "Ограничить",
    "ban": "Заблокировать",
}



def init_moderation_actions_tables():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                ALTER TABLE chat_warn_settings
                DROP CONSTRAINT IF EXISTS chat_warn_settings_action_check
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_mutes (
                    chat_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    muted_by BIGINT,
                    reason TEXT,
                    until_at TIMESTAMPTZ,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (chat_id, user_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_warns (
                    id BIGSERIAL PRIMARY KEY,
                    chat_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    moderator_id BIGINT,
                    reason TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_chat_warns_chat_user
                ON chat_warns (chat_id, user_id, id DESC)
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_bans (
                    chat_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    banned_by BIGINT,
                    reason TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (chat_id, user_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_prefixes (
                    chat_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    title TEXT NOT NULL,
                    added_by_bot BOOLEAN NOT NULL DEFAULT FALSE,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (chat_id, user_id)
                )
            """)
        conn.commit()
    finally:
        conn.close()


# --- Настройки и операции БД: варны ---

def _get_warn_settings_db(chat_id: int) -> dict:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT warn_limit, action, mute_minutes FROM chat_warn_settings WHERE chat_id = %s",
                (chat_id,),
            )
            row = cur.fetchone()
            if not row:
                return {"warn_limit": 3, "action": "mute", "mute_minutes": 60}
            return {
                "warn_limit": int(row[0]),
                "action": str(row[1]),
                "mute_minutes": int(row[2]),
            }
    finally:
        conn.close()


def _update_warn_settings_db(chat_id: int, updates: dict):
    allowed = {"warn_limit", "action", "mute_minutes"}
    clean = {k: v for k, v in updates.items() if k in allowed}
    if not clean:
        return
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO chat_warn_settings (chat_id) VALUES (%s) ON CONFLICT (chat_id) DO NOTHING",
                (chat_id,),
            )
            set_clause = ", ".join(f"{k} = %s" for k in clean.keys())
            values = list(clean.values()) + [chat_id]
            cur.execute(
                f"UPDATE chat_warn_settings SET {set_clause} WHERE chat_id = %s",
                values,
            )
        conn.commit()
    finally:
        conn.close()


def _add_warn_db(chat_id: int, user_id: int, moderator_id: int, reason: str | None) -> int:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO chat_warns (chat_id, user_id, moderator_id, reason)
                VALUES (%s, %s, %s, %s)
                """,
                (chat_id, user_id, moderator_id, reason),
            )
            cur.execute(
                "SELECT COUNT(*) FROM chat_warns WHERE chat_id = %s AND user_id = %s",
                (chat_id, user_id),
            )
            count = int(cur.fetchone()[0])
        conn.commit()
        return count
    finally:
        conn.close()


def _remove_last_warn_db(chat_id: int, user_id: int) -> tuple[bool, int]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id FROM chat_warns
                WHERE chat_id = %s AND user_id = %s
                ORDER BY id DESC
                LIMIT 1
                """,
                (chat_id, user_id),
            )
            row = cur.fetchone()
            removed = False
            if row:
                cur.execute("DELETE FROM chat_warns WHERE id = %s", (row[0],))
                removed = True
            cur.execute(
                "SELECT COUNT(*) FROM chat_warns WHERE chat_id = %s AND user_id = %s",
                (chat_id, user_id),
            )
            remaining = int(cur.fetchone()[0])
        conn.commit()
        return removed, remaining
    finally:
        conn.close()


def _clear_warns_db(chat_id: int, user_id: int):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM chat_warns WHERE chat_id = %s AND user_id = %s",
                (chat_id, user_id),
            )
        conn.commit()
    finally:
        conn.close()


# --- Операции БД: бан-лист ---

def _add_ban_db(chat_id: int, user_id: int, banned_by: int, reason: str | None):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO chat_bans (chat_id, user_id, banned_by, reason, created_at)
                VALUES (%s, %s, %s, %s, NOW())
                ON CONFLICT (chat_id, user_id) DO UPDATE
                SET banned_by = EXCLUDED.banned_by,
                    reason = EXCLUDED.reason,
                    created_at = NOW()
                """,
                (chat_id, user_id, banned_by, reason),
            )
        conn.commit()
    finally:
        conn.close()


def _remove_ban_db(chat_id: int, user_id: int) -> bool:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM chat_bans WHERE chat_id = %s AND user_id = %s",
                (chat_id, user_id),
            )
            removed = cur.rowcount > 0
        conn.commit()
        return removed
    finally:
        conn.close()


# --- Операции БД: префиксы ---

def _get_prefix_db(chat_id: int, user_id: int) -> dict | None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT title, added_by_bot FROM chat_prefixes WHERE chat_id = %s AND user_id = %s",
                (chat_id, user_id),
            )
            row = cur.fetchone()
            if not row:
                return None
            return {"title": str(row[0]), "added_by_bot": bool(row[1])}
    finally:
        conn.close()


def _set_prefix_db(chat_id: int, user_id: int, title: str, added_by_bot: bool):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO chat_prefixes (chat_id, user_id, title, added_by_bot, updated_at)
                VALUES (%s, %s, %s, %s, NOW())
                ON CONFLICT (chat_id, user_id) DO UPDATE
                SET title = EXCLUDED.title,
                    added_by_bot = EXCLUDED.added_by_bot,
                    updated_at = NOW()
                """,
                (chat_id, user_id, title, bool(added_by_bot)),
            )
        conn.commit()
    finally:
        conn.close()


def _remove_prefix_db(chat_id: int, user_id: int):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM chat_prefixes WHERE chat_id = %s AND user_id = %s",
                (chat_id, user_id),
            )
        conn.commit()
    finally:
        conn.close()

# --- Операции БД: муты и списки ---

def _add_mute_db(chat_id: int, user_id: int, muted_by: int, reason: str | None, until_at: datetime | None):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO chat_mutes (chat_id, user_id, muted_by, reason, until_at, created_at)
                VALUES (%s, %s, %s, %s, %s, NOW())
                ON CONFLICT (chat_id, user_id) DO UPDATE
                SET muted_by = EXCLUDED.muted_by,
                    reason = EXCLUDED.reason,
                    until_at = EXCLUDED.until_at,
                    created_at = NOW()
                """,
                (chat_id, user_id, muted_by, reason, until_at),
            )
        conn.commit()
    finally:
        conn.close()

def _remove_mute_db(chat_id: int, user_id: int) -> bool:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM chat_mutes WHERE chat_id = %s AND user_id = %s", (chat_id, user_id))
            removed = cur.rowcount > 0
        conn.commit()
        return removed
    finally:
        conn.close()

def _get_active_mute_db(chat_id: int, user_id: int) -> dict | None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT muted_by, reason, until_at
                FROM chat_mutes
                WHERE chat_id = %s AND user_id = %s
                """,
                (chat_id, user_id),
            )
            row = cur.fetchone()
            if not row:
                return None
            return {
                "muted_by": int(row[0]) if row[0] is not None else None,
                "reason": row[1],
                "until_at": row[2],
            }
    finally:
        conn.close()

def _list_mutes_with_reason_db(chat_id: int) -> list[tuple[int, datetime | None, str | None]]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT user_id, until_at, reason
                FROM chat_mutes
                WHERE chat_id = %s
                ORDER BY until_at ASC NULLS LAST, user_id ASC
                """,
                (chat_id,),
            )
            return [(int(r[0]), r[1], r[2]) for r in cur.fetchall()]
    finally:
        conn.close()
def _list_warns_with_reason_db(chat_id: int) -> list[tuple[int, str | None]]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT user_id, reason
                FROM chat_warns
                WHERE chat_id = %s
                ORDER BY user_id ASC, id ASC
                """,
                (chat_id,),
            )
            return [(int(r[0]), r[1]) for r in cur.fetchall()]
    finally:
        conn.close()


def _list_bans_with_reason_db(chat_id: int) -> list[tuple[int, str | None]]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT user_id, reason
                FROM chat_bans
                WHERE chat_id = %s
                ORDER BY user_id ASC
                """,
                (chat_id,),
            )
            return [(int(r[0]), r[1]) for r in cur.fetchall()]
    finally:
        conn.close()


def _list_warns_summary_db(chat_id: int) -> list[tuple[int, int]]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT user_id, COUNT(*) AS cnt
                FROM chat_warns
                WHERE chat_id = %s
                GROUP BY user_id
                ORDER BY cnt DESC, user_id ASC
                """,
                (chat_id,),
            )
            return [(int(r[0]), int(r[1])) for r in cur.fetchall()]
    finally:
        conn.close()

def _clear_all_warns_db(chat_id: int) -> int:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM chat_warns WHERE chat_id = %s", (chat_id,))
            deleted = cur.rowcount
        conn.commit()
        return deleted
    finally:
        conn.close()

def _list_mutes_db(chat_id: int) -> list[tuple[int, datetime | None]]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT user_id, until_at FROM chat_mutes WHERE chat_id = %s ORDER BY created_at DESC",
                (chat_id,),
            )
            return [(int(r[0]), r[1]) for r in cur.fetchall()]
    finally:
        conn.close()

def _clear_all_mutes_db(chat_id: int):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM chat_mutes WHERE chat_id = %s", (chat_id,))
        conn.commit()
    finally:
        conn.close()

def _list_bans_db(chat_id: int) -> list[tuple[int, str | None]]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT user_id, reason FROM chat_bans WHERE chat_id = %s ORDER BY created_at DESC",
                (chat_id,),
            )
            return [(int(r[0]), r[1]) for r in cur.fetchall()]
    finally:
        conn.close()

_DURATION_UNIT_PATTERN = (
    r"years?|yrs?|y|лет|год(?:а|ов)?|"
    r"months?|mons?|мес(?:яц(?:а|ев)?)?|"
    r"weeks?|wks?|w|нед(?:ел[яию]|ель)?|"
    r"days?|d|дн(?:я|ей)?|день|д|"
    r"hours?|hrs?|h|час(?:а|ов)?|ч|"
    r"minutes?|mins?|m|мин(?:ут[ыу]?)?|м|"
    r"seconds?|secs?|s|сек(?:унд[ыу]?)?|с"
)

_DURATION_TOKEN_RE = re.compile(
    rf"(\d+)\s*({_DURATION_UNIT_PATTERN})(?=$|[\s,;])",
    flags=re.IGNORECASE,
)
_DURATION_LEADING_RE = re.compile(
    rf"^\s*(\d+)\s*({_DURATION_UNIT_PATTERN})(?=$|[\s,;])[\s,;]*",
    flags=re.IGNORECASE,
)
def _unit_to_seconds(unit: str) -> int:
    u = unit.lower()
    if u in ("y", "yr", "yrs", "year", "years", "лет") or u.startswith("год"):
        return 365 * 86400
    if u.startswith(("month", "mon", "мес")):
        return 30 * 86400
    if u in ("w", "wk", "wks", "week", "weeks") or u.startswith("нед"):
        return 7 * 86400
    if u.startswith(("day", "д")):
        return 86400
    if u.startswith(("hour", "hr", "час", "ч", "h")):
        return 3600
    if u.startswith(("min", "мин", "м", "m")):
        return 60
    if u.startswith(("sec", "сек", "с", "s")):
        return 1
    return 0

def _parse_duration_to_seconds(raw: str) -> int | None:
    """Для настроек варнов: минимум 30 сек, максимум 365 дней."""
    if not raw:
        return None
    matches = _DURATION_TOKEN_RE.findall(raw)
    if not matches:
        return None
    total = sum(int(num_s) * _unit_to_seconds(unit_s) for num_s, unit_s in matches)
    if total < 30 or total > 365 * 86400:
        return None
    return total


def _extract_duration_and_reason(rest: str) -> tuple[int | None, str]:
    """Забирает срок из начала строки: '6767 минут спам', '88 лет', '2ч 30м флуд'."""
    text_left = (rest or "").strip()
    total = 0
    matched_any = False
    while text_left:
        m = _DURATION_LEADING_RE.match(text_left)
        if not m:
            break
        total += int(m.group(1)) * _unit_to_seconds(m.group(2))
        matched_any = True
        text_left = text_left[m.end():]
    if not matched_any:
        return None, text_left
    return total, text_left.strip()



async def _build_warns_list_menu(bot, chat_id: int) -> tuple[str, InlineKeyboardMarkup]:
    cfg = await asyncio.to_thread(_get_warn_settings_db, chat_id)
    rows = await asyncio.to_thread(_list_warns_summary_db, chat_id)
    lines = [f"<b>ПРЕДУПРЕЖДЕНИЯ ПОЛЬЗОВАТЕЛЕЙ (МАКС. {cfg['warn_limit']})</b>", ""]
    if not rows:
        lines.append("<i>Активных предупреждений нет.</i>")
    else:
        for uid, cnt in rows:
            _, u_html = await _resolve_staff_display(bot, chat_id, {"user_id": uid})
            lines.append(f"• {u_html} — <b>{cnt}/{cfg['warn_limit']}</b>")
    kb = [
        [InlineKeyboardButton("✅ Освободить всех", callback_data=f"st:warn_free_all:{chat_id}")],
        [InlineKeyboardButton("⬅️ Назад", callback_data=f"st:warn_cfg:{chat_id}")],
    ]
    return "\n".join(lines), InlineKeyboardMarkup(kb)

async def _build_mutes_list_menu(bot, chat_id: int) -> tuple[str, InlineKeyboardMarkup]:
    rows = await asyncio.to_thread(_list_mutes_db, chat_id)
    lines = ["<b>ОГРАНИЧЕННЫЕ ПОЛЬЗОВАТЕЛИ (МУТЫ)</b>", ""]
    if not rows:
        lines.append("<i>Активных мутов нет.</i>")
    else:
        for uid, until_at in rows:
            _, u_html = await _resolve_staff_display(bot, chat_id, {"user_id": uid})
            until_str = until_at.strftime("%d.%m %H:%M UTC") if until_at else "навсегда"
            lines.append(f"• {u_html} — до <code>{until_str}</code>")
    kb = [
        [InlineKeyboardButton("✅ Освободить всех", callback_data=f"st:mute_free_all:{chat_id}")],
        [InlineKeyboardButton("⬅️ Назад", callback_data=f"st:mod:{chat_id}")],
    ]
    return "\n".join(lines), InlineKeyboardMarkup(kb)

async def _build_bans_list_menu(bot, chat_id: int) -> tuple[str, InlineKeyboardMarkup]:
    rows = await asyncio.to_thread(_list_bans_db, chat_id)
    lines = ["<b>БАН-ЛИСТ ЧАТА</b>", ""]
    if not rows:
        lines.append("<i>Забаненных пользователей нет.</i>")
    else:
        for uid, reason in rows:
            _, u_html = await _resolve_staff_display(bot, chat_id, {"user_id": uid})
            r_txt = f" — {html.escape(reason)}" if reason else ""
            lines.append(f"• {u_html}{r_txt}")
    kb = [
        [InlineKeyboardButton("✅ Освободить всех", callback_data=f"st:ban_free_all:{chat_id}")],
        [InlineKeyboardButton("⬅️ Назад", callback_data=f"st:mod:{chat_id}")],
    ]
    return "\n".join(lines), InlineKeyboardMarkup(kb)

def _clear_all_bans_db(chat_id: int):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM chat_bans WHERE chat_id = %s", (chat_id,))
        conn.commit()
    finally:
        conn.close()

# --- Вспомогательные функции ---

def _format_mute_duration(minutes: int) -> str:
    days, rem = divmod(minutes, 1440)
    hours, mins = divmod(rem, 60)
    parts = []
    if days:
        parts.append(f"{days} д.")
    if hours:
        parts.append(f"{hours} ч.")
    if mins or not parts:
        parts.append(f"{mins} мин.")
    return " ".join(parts)
def _format_mute_time_left(until_at: datetime | None, now_utc: datetime) -> str:
    if not until_at:
        return "навсегда"

    target = until_at if until_at.tzinfo is not None else until_at.replace(tzinfo=timezone.utc)
    diff = target - now_utc
    total_seconds = int(diff.total_seconds())
    if total_seconds <= 0:
        return "истёк"

    def _decl(n: int, one: str, two: str, five: str) -> str:
        n_abs = abs(n) % 100
        n_rem = n_abs % 10
        if 11 <= n_abs <= 19:
            return f"{n} {five}"
        if n_rem == 1:
            return f"{n} {one}"
        if 2 <= n_rem <= 4:
            return f"{n} {two}"
        return f"{n} {five}"

    days, rem = divmod(total_seconds, 86400)
    hours, rem = divmod(rem, 3600)
    mins, secs = divmod(rem, 60)

    # Если больше или равно 24 часам — только дни и часы (без минут)
    if days >= 1:
        parts = [_decl(days, "день", "дня", "дней")]
        if hours > 0:
            parts.append(_decl(hours, "час", "часа", "часов"))
        return "ещё " + " ".join(parts)

    # Если меньше 24 часов — часы и минуты
    parts = []
    if hours > 0:
        parts.append(_decl(hours, "час", "часа", "часов"))
    if mins > 0:
        parts.append(_decl(mins, "минуту", "минуты", "минут"))

    if parts:
        return "ещё " + " ".join(parts)

    return f"ещё {_decl(max(1, secs), 'секунду', 'секунды', 'секунд')}"

def _warn_btn(text: str, callback_data: str, active: bool = False) -> InlineKeyboardButton:
    if active:
        return InlineKeyboardButton(text, callback_data=callback_data, api_kwargs={"style": "success"})
    return InlineKeyboardButton(text, callback_data=callback_data)


def _normalize_warn_action(raw_action: str | None) -> tuple[str, int | None]:
    act = (raw_action or "mute").lower()
    if act == "mute_1h":
        return "mute", 60
    if act == "mute_24h":
        return "mute", 1440
    if act in WARN_ACTION_LABELS:
        return act, None
    return "mute", None


def _build_warn_settings_menu(chat_id: int, cfg: dict) -> tuple[str, InlineKeyboardMarkup]:
    limit = int(cfg.get("warn_limit") or 3)
    action, fallback_mins = _normalize_warn_action(cfg.get("action"))
    mute_minutes = cfg.get("mute_minutes")
    if mute_minutes is None:
        mute_minutes = fallback_mins

    action_label = WARN_ACTION_LABELS.get(action, "Ограничить")
    dur_text = _format_mute_duration(int(mute_minutes)) if mute_minutes else "1 ч."
    dur_line = f"\n<b>Длительность ограничения:</b> {dur_text}" if action == "mute" else ""

    text = (
        "<b>❗️ Предупреждение пользователей</b>\n"
        "Система предупреждений позволяет выдавать <u>предупреждения пользователям</u> "
        "за их некорректное поведение в группе, прежде чем наказывать их.\n\n"
        "В этом меню вы можете установить:\n"
        "• <u>наказание</u> для пользователей, превысивших максимальное допустимое число предупреждений\n"
        "• <u>допустимое число</u> предупреждений\n\n"
        f"<b>Наказание:</b> {action_label}\n"
        f"<b>Количество предупреждений:</b> {limit}"
        f"{dur_line}"
    )

    keyboard = [
        [InlineKeyboardButton("📃 Список предупреждений", callback_data=f"st:warn_list:{chat_id}")],
        [
            _warn_btn("✖️ Выкл", f"st:warn_set:{chat_id}:act:off", active=(action == "off")),
            _warn_btn("❗️ Исключить", f"st:warn_set:{chat_id}:act:kick", active=(action == "kick")),
        ],
        [
            _warn_btn("🔇 Ограничить", f"st:warn_set:{chat_id}:act:mute", active=(action == "mute")),
            _warn_btn("🚷 Заблокировать", f"st:warn_set:{chat_id}:act:ban", active=(action == "ban")),
        ],
        [InlineKeyboardButton("🔇⏱️ Длительность ограничения", callback_data=f"st:warn_dur:{chat_id}")],
        [
            _warn_btn(
                f"{n} ✅" if n == limit else str(n),
                f"st:warn_set:{chat_id}:limit:{n}",
                active=(n == limit),
            )
            for n in (2, 3, 4, 5, 6)
        ],
        [InlineKeyboardButton("🔙 Назад", callback_data=f"st:mod:{chat_id}")],
    ]
    return text, InlineKeyboardMarkup(keyboard)


async def _parse_target_and_rest(message, raw_arg: str | None) -> tuple[int | None, str]:
    """
    Возвращает (target_user_id, остаток_текста).
    Примеры:
      реплай + 'варн спам' -> (id_из_реплая, 'спам')
      'варн @user спам'    -> (id_user, 'спам')
      'преф @user Котик'   -> (id_user, 'Котик')
    """
    arg = (raw_arg or "").strip()
    full_text = message.text or ""

    # 1. Проверяем text_mention сразу в начале аргумента
    if arg:
        arg_start = full_text.find(arg)
        for ent in (message.entities or ()):
            if ent.type == "text_mention" and ent.user and ent.offset == arg_start:
                rest = full_text[ent.offset + ent.length:].strip()
                return ent.user.id, rest

    # 2. Если аргумент начинается с @username или числового ID
    # 2. Если аргумент начинается с @username или числового ID (без реплая)
    if arg:
        parts = arg.split(maxsplit=1)
        first_tok = parts[0]
        rest = parts[1].strip() if len(parts) > 1 else ""
        if first_tok.startswith("@"):
            target = await _resolve_target_user(message, first_tok)
            if target:
                return target[0], rest
            # Если явно указан @username, но он не найден — не подставляем реплай случайно
            return None, rest
        if first_tok.isdigit() and len(first_tok) >= 6 and not message.reply_to_message:
            return int(first_tok), rest

    # 3. Реплай на реального пользователя (игнорируем служебные сообщения тем форума)
    reply_msg = message.reply_to_message
    if (
        reply_msg
        and not getattr(reply_msg, "forum_topic_created", None)
        and not getattr(reply_msg, "forum_topic_edited", None)
        and reply_msg.from_user
    ):
        return reply_msg.from_user.id, arg

    return None, arg


async def _check_mod_cmd_access(bot, chat_id: int, user_id: int, cmd_key: str, default_role: str = "moderator") -> bool:
    perm = await asyncio.to_thread(_get_command_perm_db, chat_id, cmd_key, default_role)
    if perm == "none":
        return False
    if perm == "all":
        return True
    level = await get_user_mod_level(bot, chat_id, user_id)
    return level >= MOD_ROLE_LEVELS.get(perm, MOD_ROLE_LEVELS["moderator"])

async def _apply_warn_punishment(bot, chat_id: int, target_id: int, target_html: str, cfg: dict) -> str:
    action = cfg["action"]
    mute_min = cfg["mute_minutes"]

    if action == "off":
        return "ℹ️ Наказание за лимит варнов отключено."

    if action == "ban":
        await bot.ban_chat_member(chat_id=chat_id, user_id=target_id)
        await asyncio.to_thread(_add_ban_db, chat_id, target_id, bot.id, "Достигнут лимит предупреждений")
        return f"🚫 {target_html} забанен(а) за превышение лимита варнов."

    if action == "kick":
        await bot.ban_chat_member(chat_id=chat_id, user_id=target_id)
        await bot.unban_chat_member(chat_id=chat_id, user_id=target_id, only_if_banned=True)
        return f"❗️ {target_html} исключён(а) из чата за превышение лимита варнов."

    until_dt = datetime.now(timezone.utc) + timedelta(minutes=mute_min)
    perms = ChatPermissions(can_send_messages=False,  can_send_audios=False,
        can_send_documents=False,  can_send_photos=False,
        can_send_videos=False, can_send_video_notes=False,
        can_send_voice_notes=False, can_send_polls=False,
        can_send_other_messages=False, can_add_web_page_previews=False )
    
    await bot.restrict_chat_member(chat_id=chat_id, user_id=target_id, permissions=perms, until_date=until_dt)
    await asyncio.to_thread(_add_mute_db, chat_id, target_id, bot.id, "Достигнут лимит предупреждений", until_dt)
    return f"<b><tg-emoji emoji-id='5890838600433536921'>🔇</tg-emoji> {target_html} ограничен(а) на {_format_mute_duration(mute_min)}</b> за превышение лимита варнов."


async def _reply_or_dm_mod(context, message, perm: str, text_html: str):
    if perm == "private":
        try:
            await context.bot.send_message(
                chat_id=message.from_user.id,
                text=text_html,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
            return
        except Exception:
            pass
    await message.reply_text(text_html, parse_mode=ParseMode.HTML, disable_web_page_preview=True)


# --- Основной обработчик команд: варн/пред, -варн/-пред, бан/разбан, преф/-преф ---

async def handle_moderation_actions_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    message = update.effective_message
    if not message or not message.from_user or not message.chat or not message.text:
        return False    
    if message.chat.type not in ("group", "supergroup"):
        return False

    text = message.text.strip()
    chat_id = message.chat.id
    actor = message.from_user
    # 0.5 ВАРН ЛИСТ / ПРЕД ЛИСТ
    # 0.5 ВАРН ЛИСТ / ПРЕД ЛИСТ
    if re.match(r"^(?:(?:варн|пред)\s*лист|/warnlist)(?:@[A-Za-z0-9_]+)?$", text, flags=re.IGNORECASE):
        if not await _check_mod_cmd_access(context.bot, chat_id, actor.id, "warn", "helper"):
            return True
        cfg = await asyncio.to_thread(_get_warn_settings_db, chat_id)
        warn_limit = int(cfg.get("warn_limit", 3))
        rows = await asyncio.to_thread(_list_warns_with_reason_db, chat_id)
        if not rows:
            await message.reply_text(
                "<tg-emoji emoji-id='5881702736843511327'>⚠️</tg-emoji> Активных предупреждений в чате нет",
                parse_mode=ParseMode.HTML,
            )
            return True

        grouped: dict[int, list[str | None]] = {}
        for uid, reason in rows:
            grouped.setdefault(uid, []).append(reason.strip() if reason and reason.strip() else None)

        lines = [f"<blockquote><tg-emoji emoji-id='5881702736843511327'>⚠️</tg-emoji> <b>Список варнов (макс. {warn_limit})</b></blockquote>"]
        for uid, user_reasons in grouped.items():
            _, u_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": uid})
            lines.append(f"└ {u_html} — {len(user_reasons)}/{warn_limit}")
            for r_text in user_reasons:
                if r_text:
                    lines.append(f"   └ {html.escape(r_text)}")

        await message.reply_text(
            "\n".join(lines),
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )
        return True

    

    
    # 1. ВАРН / ПРЕД
    m_warn = re.match(r"^(?:/warn|варн|пред)(?:@[A-Za-z0-9_]+)?(?:\s+(.*))?$", text, flags=re.IGNORECASE | re.DOTALL)
    if m_warn:
        if not await _check_mod_cmd_access(
            context.bot, chat_id, actor.id, "warn", "helper"
        ):
            return True
        perm = "all"

        target_id, reason = await _parse_target_and_rest(message, m_warn.group(1))
        if not target_id:
            return True
        if target_id == actor.id:
            await message.reply_text("<tg-emoji emoji-id='5985346521103604145'>❌</tg-emoji> Нельзя выдать варн самому себе")
            return True
        if target_id == context.bot.id:
            await message.reply_text("<tg-emoji emoji-id='5985346521103604145'>❌</tg-emoji> Нельзя выдать варн боту")
            return True
        if target_id == ADMIN_ID:
            await message.reply_text("<tg-emoji emoji-id='5985346521103604145'>❌</tg-emoji> Нельзя выдать варн Создателю")
            return True
        actor_lvl = await get_user_mod_level(context.bot, chat_id, actor.id)
        target_lvl = await get_user_mod_level(context.bot, chat_id, target_id)
        if actor.id != ADMIN_ID and target_lvl >= actor_lvl and target_lvl > 0:
            await message.reply_text("<tg-emoji emoji-id='5985346521103604145'>❌</tg-emoji> Нельзя выдать варн участнику с равной или более высокой ролью")
            return True

        _, target_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": target_id})
        cfg = await asyncio.to_thread(_get_warn_settings_db, chat_id)
        warn_count = await asyncio.to_thread(_add_warn_db, chat_id, target_id, actor.id, reason or None)
        reason_line = f"\n<blockquote> {html.escape(reason)}</blockquote>" if reason else ""

        if warn_count >= cfg["warn_limit"]:
            try:
                punish_text = await _apply_warn_punishment(context.bot, chat_id, target_id, target_html, cfg)
                await asyncio.to_thread(_clear_warns_db, chat_id, target_id)
                out = (
                    f"<tg-emoji emoji-id='5881702736843511327'>⚠️</tg-emoji> {target_html} получил(а) предупреждение <b>{warn_count}/{cfg['warn_limit']}</b>{reason_line}\n\n"
                    f"{punish_text}\n"
                    "<i>Счётчик варнов сброшен.</i>"
                )
            except Exception as e:
                logger.warning("Не удалось применить наказание за лимит варнов в %s: %s", chat_id, e)
                out = (
                    f"<tg-emoji emoji-id='5881702736843511327'>⚠️</tg-emoji> {target_html} получил(а) предупреждение <b>{warn_count}/{cfg['warn_limit']}</b>{reason_line}\n\n"
                    f"<tg-emoji emoji-id='5823396554345549784'>⛑</tg-emoji> Не удалось применить наказание (проверь права админа у бота): <code>{html.escape(str(e))}</code>"
                )
        else:
            out = (
                f"<tg-emoji emoji-id='5881702736843511327'>⚠️</tg-emoji> {target_html} получил(а) предупреждение "
                f"<b>{warn_count}/{cfg['warn_limit']}</b>{reason_line}"
            )
        await _reply_or_dm_mod(context, message, perm, out)
        return True

    # 2. -ВАРН / -ПРЕД
    m_unwarn = re.match(r"^(?:/unwarn|-\s*варн|-\s*пред)(?:@[A-Za-z0-9_]+)?(?:\s+(.*))?$", text, flags=re.IGNORECASE)
    if m_unwarn:
        if not await _check_mod_cmd_access(
            context.bot, chat_id, actor.id, "warn", "helper"
        ):
            return True
        perm = "all"

        target_id, _ = await _parse_target_and_rest(message, m_unwarn.group(1))
        if not target_id:
            return True
        _, target_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": target_id})
        cfg = await asyncio.to_thread(_get_warn_settings_db, chat_id)
        removed, remaining = await asyncio.to_thread(_remove_last_warn_db, chat_id, target_id)
        if not removed:
            await _reply_or_dm_mod(context, message, perm, f"ℹ️ У {target_html} нет активных предупреждений.")
        else:
            await _reply_or_dm_mod(
                context,
                message,
                perm,
                f"✅ С {target_html} снято 1 предупреждение. Осталось: <b>{remaining}/{cfg['warn_limit']}</b>",
            )
        return True
    # 2.5 БАН ЛИСТ
    if re.match(r"^(?:бан\s*лист|/banlist)(?:@[A-Za-z0-9_]+)?$", text, flags=re.IGNORECASE):
        if not await _check_mod_cmd_access(context.bot, chat_id, actor.id, "ban", "moderator"):
            return True
        rows = await asyncio.to_thread(_list_bans_with_reason_db, chat_id)
        if not rows:
            await message.reply_text("<tg-emoji emoji-id='5890838600433536921'>🚫</tg-emoji> Бан-лист чата пуст", parse_mode=ParseMode.HTML,)
            return True

        lines = ["<blockquote><tg-emoji emoji-id='5890838600433536921'>🚫</tg-emoji> <b>Список банов</b></blockquote>"]
        for uid, reason in rows:
            _, u_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": uid})
            lines.append(f"└ {u_html}")
            if reason and reason.strip():
                lines.append(f"   └ {html.escape(reason.strip())}")

        await message.reply_text(
            "\n".join(lines),
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )
        return True

    
    # 3. БАН
    m_ban = re.match(r"^(?:/ban|бан)(?:@[A-Za-z0-9_]+)?(?:\s+(.*))?$", text, flags=re.IGNORECASE | re.DOTALL)
    if m_ban:
        if not await _check_mod_cmd_access(
            context.bot, chat_id, actor.id, "ban", "moderator"
        ):
            return True
        perm = "all"

        target_id, reason = await _parse_target_and_rest(message, m_ban.group(1))
        if not target_id:
            return True
        if target_id == actor.id:
            await message.reply_text("❌ Нельзя забанить самого себя.")
            return True
        if target_id == context.bot.id:
            await message.reply_text("❌ Нельзя забанить бота.")
            return True
        if target_id == ADMIN_ID:
            await message.reply_text("❌ Нельзя забанить Создателя.")
            return True
        actor_lvl = await get_user_mod_level(context.bot, chat_id, actor.id)
        target_lvl = await get_user_mod_level(context.bot, chat_id, target_id)
        if actor.id != ADMIN_ID and target_lvl >= actor_lvl and target_lvl > 0:
            await message.reply_text("❌ Нельзя забанить участника с равной или более высокой ролью.")
            return True

        _, target_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": target_id})
        try:
            await context.bot.ban_chat_member(chat_id=chat_id, user_id=target_id)
            await asyncio.to_thread(_add_ban_db, chat_id, target_id, actor.id, reason or None)
            reason_line = f"\n📝 Причина: {html.escape(reason)}" if reason else ""
            await _reply_or_dm_mod(
                context,
                message,
                perm,
                f"<tg-emoji emoji-id='5879895758202735862'>⛔️</tg-emoji>{target_html} забанен(а) и добавлен(а) в бан-лист{reason_line}",
            )
        except Exception as e:
            logger.warning("Ошибка бана %s в %s: %s", target_id, chat_id, e)
            await message.reply_text(
                f"❌ Не удалось забанить пользователя (проверь право на блокировку у бота): <code>{html.escape(str(e))}</code>",
                parse_mode=ParseMode.HTML,
            )
        return True

    # 4. РАЗБАН
    m_unban = re.match(r"^(?:/unban|разбан)(?:@[A-Za-z0-9_]+)?(?:\s+(.*))?$", text, flags=re.IGNORECASE)
    if m_unban:
        if not await _check_mod_cmd_access(
            context.bot, chat_id, actor.id, "ban", "moderator"
        ):
            return True
        perm = "all"

        target_id, _ = await _parse_target_and_rest(message, m_unban.group(1))
        if not target_id:
            return True

        _, target_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": target_id})
        try:
            await context.bot.unban_chat_member(chat_id=chat_id, user_id=target_id, only_if_banned=True)
        except Exception as e:
            logger.warning("Ошибка разбана %s в %s: %s", target_id, chat_id, e)
            await message.reply_text(
                f"❌ Не удалось разбанить пользователя: <code>{html.escape(str(e))}</code>",
                parse_mode=ParseMode.HTML,
            )
            return True

        await asyncio.to_thread(_remove_ban_db, chat_id, target_id)

        # Создаём одноразовую ссылку-приглашение и пытаемся отправить в ЛС
        invite_note = ""
        try:
            invite = await context.bot.create_chat_invite_link(chat_id=chat_id, member_limit=1)
            safe_chat = html.escape(message.chat.title or "группу")
            try:
                await context.bot.send_message(
                    chat_id=target_id,
                    text=(
                        f"✅ Вы разбанены в чате <b>{safe_chat}</b>!\n\n"
                        f"Вот одноразовая ссылка для возвращения:\n{invite.invite_link}"
                    ),
                    parse_mode=ParseMode.HTML,
                    disable_web_page_preview=True,
                )
                invite_note = "\n📩 Приглашение отправлено пользователю в ЛС."
            except Exception:
                invite_note = (
                    "\n⚠️ Не удалось отправить приглашение в ЛС "
                    "(пользователь не запускал бота или заблокировал его)."
                )
        except Exception as e:
            logger.warning("Не удалось создать ссылку-приглашение в %s: %s", chat_id, e)
            invite_note = "\n⚠️ Не удалось создать приглашение (нужно право бота «Приглашать пользователей»)."

        await _reply_or_dm_mod(
            context,
            message,
            perm,
            f"✅ {target_html} разбанен(а) и убран(а) из бан-листа.{invite_note}",
        )
        return True

    # 5. ПРЕФ (выдать префикс)
    m_pref = re.match(r"^(?:/pref|преф)(?:@[A-Za-z0-9_]+)?(?:\s+(.*))?$", text, flags=re.IGNORECASE)
    if m_pref:
        if not await _check_mod_cmd_access(
            context.bot, chat_id, actor.id, "pref", "moderator"
        ):
            return True
        if message.chat.type != "supergroup":
            await message.reply_text(
                "<tg-emoji emoji-id='5881702736843511327'>⚠️</tg-emoji> Выдача префиксов доступна только в <b>супергруппах</b>.",
                parse_mode=ParseMode.HTML,
            )
            return True

        perm = "all"

        target_id, title = await _parse_target_and_rest(message, m_pref.group(1))
        title = title.strip()
        if not target_id or not title:
            await message.reply_text(
                parse_mode=ParseMode.HTML,
            )
            return True
        if len(title) > 16:
            await message.reply_text("❌ Префикс в Telegram не может быть длиннее 16 символов.")
            return True

        _, target_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": target_id})
        try:
            member = await context.bot.get_chat_member(chat_id, target_id)
        except Exception as e:
            await message.reply_text(f"❌ Не удалось получить участника: <code>{html.escape(str(e))}</code>", parse_mode=ParseMode.HTML)
            return True

        if member.status == "creator":
            await message.reply_text("❌ Telegram не позволяет менять префикс владельцу чата через бота.")
            return True

        added_by_bot = False
        existing_pref = await asyncio.to_thread(_get_prefix_db, chat_id, target_id)
        if existing_pref:
            added_by_bot = bool(existing_pref.get("added_by_bot"))

        try:
            # Если пользователь ещё НЕ админ — добавляем с минимальным безопасным флагом,
            # иначе НЕ трогаем его существующие права админа
            if member.status != "administrator":
                await context.bot.promote_chat_member(
                    chat_id=chat_id,
                    user_id=target_id,
                    is_anonymous=False,
                    can_manage_chat=True,
                    can_delete_messages=False,
                    can_manage_video_chats=False,
                    can_restrict_members=False,
                    can_promote_members=False,
                    can_change_info=False,
                    can_invite_users=False,
                    can_pin_messages=False,
                    can_manage_topics=False,
                )
                added_by_bot = True

            await context.bot.set_chat_administrator_custom_title(
                chat_id=chat_id,
                user_id=target_id,
                custom_title=title,
            )
            await asyncio.to_thread(_set_prefix_db, chat_id, target_id, title, added_by_bot)
            await _reply_or_dm_mod(
                context,
                message,
                perm,
                f"🏷 Пользователю {target_html} установлен префикс: <b>{html.escape(title)}</b>",
            )
        except Exception as e:
            logger.warning("Ошибка выдачи префикса %s в %s: %s", target_id, chat_id, e)
            await message.reply_text(
                "❌ Не удалось установить префикс. Убедитесь, что у бота включено право "
                "«Добавлять администраторов» (а если пользователь уже админ — что он был назначен этим же ботом).\n"
                f"<code>{html.escape(str(e))}</code>",
                parse_mode=ParseMode.HTML,
            )
        return True

    # 6. -ПРЕФ (убрать префикс)
    m_unpref = re.match(r"^(?:/unpref|-\s*преф)(?:@[A-Za-z0-9_]+)?(?:\s+(.*))?$", text, flags=re.IGNORECASE)
    if m_unpref:
        if not await _check_mod_cmd_access(
            context.bot, chat_id, actor.id, "pref", "moderator"
        ):
            return True

        if message.chat.type != "supergroup":
            await message.reply_text(
                "<tg-emoji emoji-id='5881702736843511327'>⚠️</tg-emoji> Выдача префиксов доступна только в <b>супергруппах</b>.",
                parse_mode=ParseMode.HTML,
            )
            return True

        perm = "all"

        target_id, _ = await _parse_target_and_rest(message, m_unpref.group(1))
        if not target_id:
            await message.reply_text(
                parse_mode=ParseMode.HTML,
            )
            return True

        _, target_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": target_id})
        existing_pref = await asyncio.to_thread(_get_prefix_db, chat_id, target_id)
        added_by_bot = bool(existing_pref and existing_pref.get("added_by_bot"))

        try:
            if added_by_bot:
                # Если админку выдавал бот ради префикса — аккуратно снимаем её целиком
                await context.bot.promote_chat_member(
                    chat_id=chat_id,
                    user_id=target_id,
                    is_anonymous=False,
                    can_manage_chat=False,
                    can_delete_messages=False,
                    can_manage_video_chats=False,
                    can_restrict_members=False,
                    can_promote_members=False,
                    can_change_info=False,
                    can_invite_users=False,
                    can_pin_messages=False,
                    can_manage_topics=False,
                )
            else:
                # Если это настоящий админ — убираем только приписку, не трогая его права
                await context.bot.set_chat_administrator_custom_title(
                    chat_id=chat_id,
                    user_id=target_id,
                    custom_title="",
                )
            await asyncio.to_thread(_remove_prefix_db, chat_id, target_id)
            await _reply_or_dm_mod(context, message, perm, f"🗑 С {target_html} снят префикс.")
        except Exception as e:
            logger.warning("Ошибка снятия префикса %s в %s: %s", target_id, chat_id, e)
            await message.reply_text(
                f"❌ Не удалось снять префикс: <code>{html.escape(str(e))}</code>",
                parse_mode=ParseMode.HTML,
            )
        return True

    # 6.5 МУТ ЛИСТ
    if re.match(r"^(?:мут\s*лист|/mutelist)(?:@[A-Za-z0-9_]+)?$", text, flags=re.IGNORECASE):
        if not await _check_mod_cmd_access(context.bot, chat_id, actor.id, "mute", "moderator"):
            return True
        rows = await asyncio.to_thread(_list_mutes_with_reason_db, chat_id)
        if not rows:
            await message.reply_text("<tg-emoji emoji-id='5890838600433536921'>🔇</tg-emoji> Активных мутов в чате нет.")
            return True

        now_utc = datetime.now(timezone.utc)
        lines = ["<blockquote><tg-emoji emoji-id='5890838600433536921'>🔇</tg-emoji> <b>Список мутов</b></blockquote>"]
        active_count = 0

        for uid, until_at, reason in rows:
            if until_at:
                u_dt = until_at if until_at.tzinfo is not None else until_at.replace(tzinfo=timezone.utc)
                if u_dt <= now_utc:
                    await asyncio.to_thread(_remove_mute_db, chat_id, uid)
                    continue

            _, u_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": uid})
            time_left_str = _format_mute_time_left(until_at, now_utc)
            lines.append(f"└ {u_html} — {time_left_str}")
            if reason and reason.strip():
                lines.append(f"   └ {html.escape(reason.strip())}")
            active_count += 1

        if not active_count:
            await message.reply_text("<tg-emoji emoji-id='5890838600433536921'>🔇</tg-emoji> Активных мутов в чате нет.")
            return True

        await message.reply_text(
            "\n".join(lines),
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )
        return True

    # 7. МУТ
    m_mute = re.match(r"^(?:/mute|мут)(?:@[A-Za-z0-9_]+)?(?:\s+(.*))?$", text, flags=re.IGNORECASE | re.DOTALL)
    if m_mute:
        if not await _check_mod_cmd_access(context.bot, chat_id, actor.id, "mute", "moderator"):
            return True
        target_id, rest = await _parse_target_and_rest(message, m_mute.group(1))
        if not target_id:
            await message.reply_text(
                "Укажите пользователя и время (например: <code>мут 2ч спам</code> или <code>мут @user 2ч</code>).",
                parse_mode=ParseMode.HTML,
            )
            return True

    
    # 7. МУТ
    m_mute = re.match(r"^(?:/mute|мут)(?:@[A-Za-z0-9_]+)?(?:\s+(.*))?$", text, flags=re.IGNORECASE | re.DOTALL)
    if m_mute:
        if not await _check_mod_cmd_access(context.bot, chat_id, actor.id, "mute", "moderator"):
            return True
        target_id, rest = await _parse_target_and_rest(message, m_mute.group(1))
        if not target_id:
            await message.reply_text(
                "Укажите пользователя и время (например: <code>мут 2ч спам</code> или <code>мут @user 2ч</code>).",
                parse_mode=ParseMode.HTML,
            )
            return True
        if target_id in (actor.id, context.bot.id, ADMIN_ID):
            await message.reply_text("❌ Нельзя выдать мут этому пользователю.")
            return True
        actor_lvl = await get_user_mod_level(context.bot, chat_id, actor.id)
        target_lvl = await get_user_mod_level(context.bot, chat_id, target_id)
        if actor.id != ADMIN_ID and target_lvl >= actor_lvl and target_lvl > 0:
            await message.reply_text("❌ Нельзя выдать мут участнику с равной или более высокой ролью.")
            return True

        _, target_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": target_id})

        # Проверяем, не замучен ли пользователь уже
        now_utc = datetime.now(timezone.utc)
        active_mute = await asyncio.to_thread(_get_active_mute_db, chat_id, target_id)
        if active_mute and active_mute["until_at"]:
            until_check = active_mute["until_at"]
            if until_check.tzinfo is None:
                until_check = until_check.replace(tzinfo=timezone.utc)
            if until_check <= now_utc:
                await asyncio.to_thread(_remove_mute_db, chat_id, target_id)
                active_mute = None

        tg_is_muted = False
        try:
            cm = await context.bot.get_chat_member(chat_id, target_id)
            tg_is_muted = (cm.status == "restricted" and not getattr(cm, "can_send_messages", True))
            if active_mute and not tg_is_muted:
                # Мута в Telegram уже нет (сняли вручную) — чистим старую запись
                await asyncio.to_thread(_remove_mute_db, chat_id, target_id)
                active_mute = None
        except Exception:
            pass

        if active_mute or tg_is_muted:
            if active_mute and active_mute.get("muted_by"):
                _, mod_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": active_mute["muted_by"]})
                by_text = f" модером: {mod_html}"
            else:
                by_text = ""
            if active_mute and active_mute.get("until_at"):
                until_str = active_mute["until_at"].strftime("%d.%m.%Y %H:%M UTC")
                until_line = f"\n⏱ До: <code>{until_str}</code>"
            elif active_mute:
                until_line = "\n⏱ Срок: <b>навсегда</b>"
            else:
                until_line = ""
            await message.reply_text(
                f"🔇 {target_html} уже замучен{by_text}{until_line}",
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
            return True

        dur_sec, reason = _extract_duration_and_reason(rest)
        if dur_sec is None:
            dur_sec = 3600  # по умолчанию 1 час, если срок не указан
        if dur_sec < 30:
            await message.reply_text("❌ Минимальный срок мута — 30 секунд.")
            return True

        # В Telegram Bot API срок больше 366 дней = мут навсегда
        is_permanent = dur_sec > 366 * 86400
        until_dt = None if is_permanent else (now_utc + timedelta(seconds=dur_sec))

        perms = ChatPermissions(
            can_send_messages=False,
            can_send_audios=False,
            can_send_documents=False,
            can_send_photos=False,
            can_send_videos=False,
            can_send_video_notes=False,
            can_send_voice_notes=False,
            can_send_polls=False,
            can_send_other_messages=False,
            can_add_web_page_previews=False,
        )
        try:
            if is_permanent:
                await context.bot.restrict_chat_member(chat_id=chat_id, user_id=target_id, permissions=perms)
                dur_label = "навсегда"
                msg_text = f"<tg-emoji emoji-id='5890838600433536921'>🔇</tg-emoji> {target_html} получил(а) мут <b>{dur_label}</b>"
            else:
                await context.bot.restrict_chat_member(
                    chat_id=chat_id,
                    user_id=target_id,
                    permissions=perms,
                    until_date=until_dt,
                )
                dur_label = _format_mute_duration(max(1, dur_sec // 60)) if dur_sec >= 60 else f"{dur_sec} сек."
                msg_text = f"<tg-emoji emoji-id='5890838600433536921'>🔇</tg-emoji> {target_html} получил(а) мут на <b>{dur_label}</b>"
            await asyncio.to_thread(_add_mute_db, chat_id, target_id, actor.id, reason or None, until_dt)
            if reason:
                msg_text += f"\n<blockquote>{html.escape(reason)}</blockquote>"
            await message.reply_text(msg_text, parse_mode=ParseMode.HTML)
        except Exception as e:
            await message.reply_text(
                f"❌ Не удалось выдать мут: <code>{html.escape(str(e))}</code>",
                parse_mode=ParseMode.HTML,
            )
        return True

    # 8. РАЗМУТ
    # 8. РАЗМУТ
    m_unmute = re.match(r"^(?:/unmute|размут)(?:@[A-Za-z0-9_]+)?(?:\s+(.*))?$", text, flags=re.IGNORECASE)
    if m_unmute:
        if not await _check_mod_cmd_access(context.bot, chat_id, actor.id, "mute", "moderator"):
            return True
        target_id, _ = await _parse_target_and_rest(message, m_unmute.group(1))
        if not target_id:
            return True
        _, target_html = await _resolve_staff_display(context.bot, chat_id, {"user_id": target_id})
        full_perms = ChatPermissions(
            can_send_messages=True,
            can_send_audios=True,
            can_send_documents=True,
            can_send_photos=True,
            can_send_videos=True,
            can_send_video_notes=True,
            can_send_voice_notes=True,
            can_send_polls=True,
            can_send_other_messages=True,
            can_add_web_page_previews=True,
        )
        try:
            await context.bot.restrict_chat_member(chat_id=chat_id, user_id=target_id, permissions=full_perms)
            await asyncio.to_thread(_remove_mute_db, chat_id, target_id)
            await message.reply_text(
                f"<tg-emoji emoji-id='5890997763331591703'>🔊</tg-emoji> {target_html} размучен(а)",
                parse_mode=ParseMode.HTML,
            )
        except Exception as e:
            await message.reply_text(
                f"❌ Не удалось снять мут: <code>{html.escape(str(e))}</code>",
                parse_mode=ParseMode.HTML,
            )
        return True
    return False

# ==================== ЦЕНТР НАСТРОЕК И ПРИВЕТСТВИЯ ====================

_KNOWN_CHATS_CACHE: dict[int, tuple[str, bool]] = {}
_WELCOME_DEDUP: dict[tuple[int, int], float] = {}


def init_settings_tables():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS bot_known_chats (
                    chat_id BIGINT PRIMARY KEY,
                    title TEXT NOT NULL,
                    chat_type TEXT NOT NULL DEFAULT 'supergroup',
                    is_forum BOOLEAN NOT NULL DEFAULT FALSE,
                    is_active BOOLEAN NOT NULL DEFAULT TRUE,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_welcome_settings (
                    chat_id BIGINT PRIMARY KEY,
                    enabled BOOLEAN NOT NULL DEFAULT FALSE,
                    mode TEXT NOT NULL DEFAULT 'always' CHECK (mode IN ('always', 'once')),
                    delete_last BOOLEAN NOT NULL DEFAULT FALSE,
                    text_html TEXT,
                    media_type TEXT,
                    media_file_id TEXT,
                    buttons_json TEXT,
                    media_below_text BOOLEAN NOT NULL DEFAULT FALSE,
                    topic_id INTEGER,
                    last_message_id BIGINT
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS welcome_sent_users (
                    chat_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    PRIMARY KEY (chat_id, user_id)
                )
            """)
        conn.commit()
    finally:
        conn.close()


def _upsert_known_chat_db(chat_id: int, title: str, chat_type: str, is_forum: bool, is_active: bool = True):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO bot_known_chats (chat_id, title, chat_type, is_forum, is_active, updated_at)
                VALUES (%s, %s, %s, %s, %s, NOW())
                ON CONFLICT (chat_id) DO UPDATE
                SET title = EXCLUDED.title,
                    chat_type = EXCLUDED.chat_type,
                    is_forum = EXCLUDED.is_forum,
                    is_active = EXCLUDED.is_active,
                    updated_at = NOW()
                """,
                (chat_id, title or str(chat_id), chat_type, bool(is_forum), bool(is_active)),
            )
        conn.commit()
    finally:
        conn.close()


def _get_known_chats_db() -> list[dict]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT chat_id, title, chat_type, is_forum
                FROM bot_known_chats
                WHERE is_active = TRUE
                ORDER BY updated_at DESC
                """
            )
            return [
                {"chat_id": int(r[0]), "title": r[1], "chat_type": r[2], "is_forum": bool(r[3])}
                for r in cur.fetchall()
            ]
    finally:
        conn.close()


def _get_known_chat_title_db(chat_id: int) -> str:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT title FROM bot_known_chats WHERE chat_id = %s", (chat_id,))
            row = cur.fetchone()
            return row[0] if row and row[0] else str(chat_id)
    finally:
        conn.close()


def _get_welcome_settings_db(chat_id: int) -> dict:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT enabled, mode, delete_last, text_html, media_type, media_file_id,
                       buttons_json, media_below_text, topic_id, last_message_id
                FROM chat_welcome_settings
                WHERE chat_id = %s
                """,
                (chat_id,),
            )
            row = cur.fetchone()
            if not row:
                return {
                    "chat_id": chat_id,
                    "enabled": False,
                    "mode": "always",
                    "delete_last": False,
                    "text_html": None,
                    "media_type": None,
                    "media_file_id": None,
                    "buttons_json": None,
                    "media_below_text": False,
                    "topic_id": None,
                    "last_message_id": None,
                }
            return {
                "chat_id": chat_id,
                "enabled": bool(row[0]),
                "mode": row[1] or "always",
                "delete_last": bool(row[2]),
                "text_html": row[3],
                "media_type": row[4],
                "media_file_id": row[5],
                "buttons_json": row[6],
                "media_below_text": bool(row[7]),
                "topic_id": int(row[8]) if row[8] is not None else None,
                "last_message_id": int(row[9]) if row[9] is not None else None,
            }
    finally:
        conn.close()


def _update_welcome_field_db(chat_id: int, updates: dict):
    allowed = {
        "enabled", "mode", "delete_last", "text_html", "media_type",
        "media_file_id", "buttons_json", "media_below_text", "topic_id", "last_message_id",
    }
    clean = {k: v for k, v in updates.items() if k in allowed}
    if not clean:
        return
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO chat_welcome_settings (chat_id) VALUES (%s) ON CONFLICT (chat_id) DO NOTHING",
                (chat_id,),
            )
            set_clause = ", ".join(f"{k} = %s" for k in clean.keys())
            values = list(clean.values()) + [chat_id]
            cur.execute(
                f"UPDATE chat_welcome_settings SET {set_clause} WHERE chat_id = %s",
                values,
            )
        conn.commit()
    finally:
        conn.close()


def _welcome_mark_sent_if_new_db(chat_id: int, user_id: int) -> bool:
    """Возвращает True, если пользователю ещё не отправляли приветствие."""
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO welcome_sent_users (chat_id, user_id)
                VALUES (%s, %s)
                ON CONFLICT (chat_id, user_id) DO NOTHING
                """,
                (chat_id, user_id),
            )
            is_new = cur.rowcount > 0
        conn.commit()
        return is_new
    finally:
        conn.close()


# --- Парсинг URL-кнопок ---

_TG_EMOJI_RE = re.compile(
    r"<tg-emoji\s+[^>]*emoji-id=[\"'](\d+)[\"'][^>]*>(.*?)</tg-emoji>",
    re.IGNORECASE | re.DOTALL,
)


def _parse_url_buttons_text(raw: str) -> list[list[dict]]:
    """
    Формат:
      🔥 Правила - https://t.me/channel
      Кнопка 2 - https://t.me/a | Кнопка 3 - https://t.me/b
    Поддерживаются обычные и премиум-эмодзи (и <tg-emoji emoji-id="...">...</tg-emoji>).
    """
    rows = []
    for line in (raw or "").splitlines():
        line = line.strip()
        if not line:
            continue
        row = []
        for part in line.split("|"):
            part = part.strip()
            if not part:
                continue
            sep = None
            for candidate in (" - ", " — ", " – "):
                if candidate in part:
                    sep = candidate
                    break
            if not sep:
                continue
            label_raw, url_raw = part.rsplit(sep, 1)

            # Вытаскиваем первый премиум-эмодзи (если есть) в icon_custom_emoji_id
            emoji_match = _TG_EMOJI_RE.search(label_raw)
            icon_emoji_id = emoji_match.group(1) if emoji_match else None
            emoji_fallback = emoji_match.group(2).strip() if emoji_match else ""

            label_clean = _TG_EMOJI_RE.sub("", label_raw)
            label_clean = re.sub(r"<[^>]+>", "", label_clean)
            label_clean = html.unescape(label_clean).strip()
            if not label_clean:
                label_clean = emoji_fallback

            url_clean = re.sub(r"<[^>]+>", "", url_raw)
            url_clean = html.unescape(url_clean).strip()

            if label_clean and url_clean.startswith(("http://", "https://", "tg://")):
                btn_data = {"text": label_clean, "url": url_clean}
                if icon_emoji_id:
                    btn_data["icon_custom_emoji_id"] = icon_emoji_id
                row.append(btn_data)
        if row:
            rows.append(row)
    return rows


def _buttons_json_to_markup(buttons_json: str | None) -> InlineKeyboardMarkup | None:
    if not buttons_json:
        return None
    try:
        rows_data = json.loads(buttons_json)
    except Exception:
        return None
    kb = []
    for row in rows_data:
        btns = []
        for b in row:
            if not (b.get("text") and b.get("url")):
                continue
            api_kwargs = {}
            if b.get("icon_custom_emoji_id"):
                api_kwargs["icon_custom_emoji_id"] = str(b["icon_custom_emoji_id"])
            if b.get("style"):
                api_kwargs["style"] = str(b["style"])
            if api_kwargs:
                btns.append(InlineKeyboardButton(text=b["text"], url=b["url"], api_kwargs=api_kwargs))
            else:
                btns.append(InlineKeyboardButton(text=b["text"], url=b["url"]))
        if btns:
            kb.append(btns)
    return InlineKeyboardMarkup(kb) if kb else None


def _format_welcome_text(template: str | None, user, chat_title: str) -> str:
    if not template:
        return ""
    safe_name = html.escape(user.first_name or "Участник")
    mention = f'<a href="tg://user?id={user.id}">{safe_name}</a>'
    username = f"@{user.username}" if user.username else safe_name
    safe_chat = html.escape(chat_title or "")
    return (
        template
        .replace("{user}", mention)
        .replace("{mention}", mention)
        .replace("{name}", safe_name)
        .replace("{username}", html.escape(username))
        .replace("{chat}", safe_chat)
    )


async def _send_welcome_payload(
    bot,
    target_chat_id: int,
    cfg: dict,
    user,
    chat_title: str,
    thread_id: int | None = None,
    only: str = "full",
):
    """only: 'full' | 'text' | 'media' | 'buttons'."""
    text = _format_welcome_text(cfg.get("text_html"), user, chat_title)
    markup = _buttons_json_to_markup(cfg.get("buttons_json"))
    media_type = cfg.get("media_type")
    media_id = cfg.get("media_file_id")
    caption_above = bool(cfg.get("media_below_text"))

    kwargs_common = {"chat_id": target_chat_id}
    if thread_id:
        kwargs_common["message_thread_id"] = thread_id

    if only == "text":
        return await bot.send_message(
            text=text or "Текст не задан.",
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
            **kwargs_common,
        )

    if only == "buttons":
        return await bot.send_message(
            text="Предпросмотр URL-кнопок:",
            reply_markup=markup,
            **kwargs_common,
        )

    if only == "media":
        caption = None
        use_markup = None
    else:
        caption = text or None
        use_markup = markup

    if media_type and media_id:
        # Telegram ограничивает подпись к медиа 1024 символами
        if caption and len(caption) > 1024:
            await bot.send_message(
                text=caption,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
                **kwargs_common,
            )
            caption = None

        media_kwargs = dict(kwargs_common)
        if caption:
            media_kwargs["caption"] = caption
            media_kwargs["parse_mode"] = ParseMode.HTML
        if use_markup:
            media_kwargs["reply_markup"] = use_markup

        if media_type == "photo":
            return await bot.send_photo(
                photo=media_id,
                show_caption_above_media=caption_above,
                **media_kwargs,
            )
        if media_type == "video":
            return await bot.send_video(
                video=media_id,
                show_caption_above_media=caption_above,
                **media_kwargs,
            )
        if media_type == "animation":
            return await bot.send_animation(
                animation=media_id,
                show_caption_above_media=caption_above,
                **media_kwargs,
            )
        if media_type == "document":
            return await bot.send_document(
                document=media_id,
                **media_kwargs,
            )

    # Без медиа — только текст + кнопки
    return await bot.send_message(
        text=text or "Добро пожаловать!",
        parse_mode=ParseMode.HTML,
        reply_markup=use_markup,
        disable_web_page_preview=True,
        **kwargs_common,
    )


# --- Построители меню ---

def _build_chats_list_menu(chats: list[dict]) -> tuple[str, InlineKeyboardMarkup]:
    if not chats:
        text = (
            "<b>⚙️ НАСТРОЙКИ</b>\n\n"
            "Пока не сохранено ни одного чата.\n"
            "Добавь бота в группу или напиши любое сообщение в группе, "
            "чтобы чат появился здесь."
        )
        return text, InlineKeyboardMarkup([[InlineKeyboardButton("❌ Закрыть", callback_data="st:close")]])

    text = (
        "<b>⚙️ НАСТРОЙКИ</b>\n\n"
        "<i>Выберите чат, параметры которого хотите изменить:</i>"
    )
    kb = [
        [InlineKeyboardButton(f"👥 {c['title'][:40]}", callback_data=f"st:chat:{c['chat_id']}")]
        for c in chats
    ]
    kb.append([InlineKeyboardButton("❌ Закрыть", callback_data="st:close")])
    return text, InlineKeyboardMarkup(kb)


def _build_chat_params_menu(chat_id: int, chat_title: str) -> tuple[str, InlineKeyboardMarkup]:
    safe_title = html.escape(chat_title)
    bstop_on = True
    if "_is_bot_stop_enabled_db" in globals():
        bstop_on = globals()["_is_bot_stop_enabled_db"]()
    bstop_label = "🚫 Бот-стоп ✅" if bstop_on else "🚫 Бот-стоп ❌"

    text = (
        "<b>⚙️ ПАРАМЕТРЫ</b>\n"
        f"<b>Группа:</b> {safe_title}\n\n"
        "<i>Выберите один из параметров, который вы хотите изменить.</i>"
    )
    kb = [
        [
            InlineKeyboardButton("🛡 Модерация", callback_data=f"st:mod:{chat_id}"),
            InlineKeyboardButton("📜 Правила", callback_data=f"st:rul:{chat_id}"),
        ],
        [
            InlineKeyboardButton("💬 Приветствие", callback_data=f"st:wel:{chat_id}"),
            InlineKeyboardButton("📱 Команды", callback_data=f"st:cmd:{chat_id}"),
        ],
        [
            InlineKeyboardButton("📢 Рассылка", callback_data=f"st:bcast:{chat_id}"),
            InlineKeyboardButton(bstop_label, callback_data=f"st:bstop:{chat_id}"),
        ],
        [
            InlineKeyboardButton("⬅️ К списку чатов", callback_data="st:chats"),
            InlineKeyboardButton("❌ Закрыть", callback_data="st:close"),
        ],
    ]

    return text, InlineKeyboardMarkup(kb)


def _build_welcome_main_menu(chat_id: int, cfg: dict) -> tuple[str, InlineKeyboardMarkup]:
    status_str = "Включено ✅" if cfg["enabled"] else "Отключено ❌"
    if cfg["mode"] == "once":
        mode_str = "отправка приветствия 1 раз для каждого пользователя"
    else:
        mode_str = "отправка приветствия при каждом присоединении пользователей в группе"
    del_mark = " ✅" if cfg["delete_last"] else " ❌"
    always_label = "🔔 всегда отправл... ✅" if cfg["mode"] == "always" else "🔔 всегда отправл..."
    once_label = "1️⃣ отправить 1 раз ✅" if cfg["mode"] == "once" else "1️⃣ отправить 1 раз"

    text = (
        "<b>💬 Приветственное сообщение</b>\n\n"
        "В этом меню вы можете установить приветственное сообщение, "
        "которое будет отправлено, когда пользователь присоединяется к группе.\n\n"
        f"<b>Статус:</b> {status_str}\n"
        f"<b>Режим:</b> {mode_str}"
    )
    kb = [
        [
            InlineKeyboardButton("❌ Отключить", callback_data=f"st:wel_off:{chat_id}"),
            InlineKeyboardButton("✔️ Включить", callback_data=f"st:wel_on:{chat_id}"),
        ],
        [InlineKeyboardButton("✍🏻 Настроить сообщение", callback_data=f"st:wel_cfg:{chat_id}")],
        [
            InlineKeyboardButton(always_label, callback_data=f"st:wel_mode:{chat_id}:always"),
            InlineKeyboardButton(once_label, callback_data=f"st:wel_mode:{chat_id}:once"),
        ],
        [InlineKeyboardButton(f"♻️ Удалять последнее сообщение{del_mark}", callback_data=f"st:wel_del:{chat_id}")],
        [InlineKeyboardButton("⬅️ Назад", callback_data=f"st:chat:{chat_id}")],
    ]
    return text, InlineKeyboardMarkup(kb)


def _build_welcome_config_menu(chat_id: int, cfg: dict) -> tuple[str, InlineKeyboardMarkup]:
    has_text = "✅" if cfg.get("text_html") else "❌"
    has_media = "✅" if (cfg.get("media_type") and cfg.get("media_file_id")) else "❌"
    has_btns = "✅" if cfg.get("buttons_json") else "❌"
    media_below = "✅" if cfg.get("media_below_text") else "❌"
    topic_label = f"📁 Тема: {cfg['topic_id']}" if cfg.get("topic_id") else "📁 Выбрать Тему"

    text = (
        "<b>💬 Приветственное сообщение</b>\n\n"
        f"📄 Текст {has_text}\n"
        f"📸 Медиа {has_media}\n"
        f"🔠 URL - кнопки {has_btns}\n\n"
        "<i>👈 Используйте кнопки ниже, чтобы выбрать то, что вы хотите установить</i>"
    )
    kb = [
        [
            InlineKeyboardButton("📄 Текст", callback_data=f"st:wel_set:{chat_id}:text"),
            InlineKeyboardButton("👀 Просмотр", callback_data=f"st:wel_view:{chat_id}:text"),
        ],
        [
            InlineKeyboardButton("📸 Медиа", callback_data=f"st:wel_set:{chat_id}:media"),
            InlineKeyboardButton("👀 Просмотр", callback_data=f"st:wel_view:{chat_id}:media"),
        ],
        [
            InlineKeyboardButton("🔠 URL - кнопки", callback_data=f"st:wel_set:{chat_id}:buttons"),
            InlineKeyboardButton("👀 Просмотр", callback_data=f"st:wel_view:{chat_id}:buttons"),
        ],
        [InlineKeyboardButton(f"🖼 Медиа под текстом {media_below}", callback_data=f"st:wel_pos:{chat_id}")],
        [InlineKeyboardButton("👀 Полный предпросмотр", callback_data=f"st:wel_view:{chat_id}:full")],
        [InlineKeyboardButton(topic_label, callback_data=f"st:wel_set:{chat_id}:topic")],
        [InlineKeyboardButton("⬅️ Назад", callback_data=f"st:wel:{chat_id}")],
    ]
    return text, InlineKeyboardMarkup(kb)


async def _safe_edit_settings_msg(query, text: str, markup: InlineKeyboardMarkup):
    try:
        await query.edit_message_text(
            text=text,
            parse_mode=ParseMode.HTML,
            reply_markup=markup,
            disable_web_page_preview=True,
        )
    except BadRequest as e:
        if "message is not modified" not in str(e).lower():
            raise


# --- Автоматическое отслеживание чатов, где есть бот ---

async def track_bot_chat_membership(update: Update, context: ContextTypes.DEFAULT_TYPE):
    member = update.my_chat_member
    if not member or not member.chat:
        return
    chat = member.chat
    if chat.type not in ("group", "supergroup"):
        return
    status = member.new_chat_member.status
    is_active = status in ("member", "administrator")
    title = chat.title or str(chat.id)
    is_forum = bool(getattr(chat, "is_forum", False))
    _KNOWN_CHATS_CACHE[chat.id] = (title, is_forum)
    await asyncio.to_thread(_upsert_known_chat_db, chat.id, title, chat.type, is_forum, is_active)


async def _track_chat_from_message(message):
    if not message or not message.chat or message.chat.type not in ("group", "supergroup"):
        return
    chat = message.chat
    title = chat.title or str(chat.id)
    is_forum = bool(getattr(chat, "is_forum", False))
    if _KNOWN_CHATS_CACHE.get(chat.id) != (title, is_forum):
        _KNOWN_CHATS_CACHE[chat.id] = (title, is_forum)
        await asyncio.to_thread(_upsert_known_chat_db, chat.id, title, chat.type, is_forum, True)


# --- Команда «настройки» ---

async def handle_settings_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    message = update.effective_message
    if not message or not message.from_user or not message.text:
        return False
    if not re.match(r"^(?:/settings|настройки)$", message.text.strip(), flags=re.IGNORECASE):
        return False

    # Только у админа и только в ЛС — в группах бот полностью молчит
    if message.from_user.id != ADMIN_ID:
        return False
    if message.chat.type != "private":
        return True

    context.user_data.pop("settings_input", None)
    chats = await asyncio.to_thread(_get_known_chats_db)
    existing_ids = {c["chat_id"] for c in chats}

    # Автоматически подтягиваем основные чаты прямо из ЛС
    for known_id in (GROUP_CHAT_ID, NOTIFY_LOG_CHAT_ID):
        if known_id in existing_ids:
            continue
        try:
            chat_obj = await context.bot.get_chat(known_id)
            if chat_obj and chat_obj.type in ("group", "supergroup"):
                title = chat_obj.title or str(chat_obj.id)
                is_forum = bool(getattr(chat_obj, "is_forum", False))
                _KNOWN_CHATS_CACHE[chat_obj.id] = (title, is_forum)
                await asyncio.to_thread(
                    _upsert_known_chat_db,
                    chat_obj.id,
                    title,
                    chat_obj.type,
                    is_forum,
                    True,
                )
        except Exception as e:
            logger.warning("Не удалось получить чат %s для настроек: %s", known_id, e)

    chats = await asyncio.to_thread(_get_known_chats_db)
    text, markup = _build_chats_list_menu(chats)
    await message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
    return True


# --- Ввод текста / кнопок / темы ---

async def handle_settings_input_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    message = update.effective_message
    if not message or not message.from_user or message.chat.type != "private":
        return False
    if message.from_user.id != ADMIN_ID:
        return False
    state = context.user_data.get("settings_input")
    if not state:
        return False
    if state.get("section") == "custom_cmd":
        return await _handle_custom_cmd_input(update, context, state)
    if state.get("section") == "warn_duration":
        chat_id = state["chat_id"]
        raw_text = (message.text or "").strip()
        if raw_text.lower() == "отмена":
            context.user_data.pop("settings_input", None)
            cfg = await asyncio.to_thread(_get_warn_settings_db, chat_id)
            t, m = _build_warn_settings_menu(chat_id, cfg)
            await message.reply_text("Отменено.\n\n" + t, parse_mode=ParseMode.HTML, reply_markup=m)
            return True
        sec = _parse_duration_to_seconds(raw_text)
        if not sec:
            await message.reply_text(
                "❌ Не удалось распознать длительность (минимум 30 секунд, максимум 365 дней).\n"
                "Пример: <code>3 month, 2 days, 12 hours, 4 minutes, 34 seconds</code> или <code>2ч</code>",
                parse_mode=ParseMode.HTML,
            )
            return True
        minutes = max(1, sec // 60)
        await asyncio.to_thread(_update_warn_settings_db, chat_id, {"mute_minutes": minutes})
        context.user_data.pop("settings_input", None)
        cfg = await asyncio.to_thread(_get_warn_settings_db, chat_id)
        t, m = _build_warn_settings_menu(chat_id, cfg)
        await message.reply_text(
            f"✅ Длительность ограничения обновлена: <b>{_format_mute_duration(minutes)}</b>\n\n" + t,
            parse_mode=ParseMode.HTML,
            reply_markup=m,
        )
        return True

    field = state.get("field")
    chat_id = state["chat_id"]
    section = state.get("section", "welcome")
    is_rules = (section == "rules")
    update_fn = _update_rules_field_db if is_rules else _update_welcome_field_db
    get_cfg_fn = _get_rules_settings_db if is_rules else _get_welcome_settings_db
    build_menu_fn = _build_rules_config_menu if is_rules else _build_welcome_config_menu
    label_ru = "правил" if is_rules else "приветствия"

    raw_text = (message.text or "").strip()
    if raw_text.lower() == "отмена":
        context.user_data.pop("settings_input", None)
        cfg = await asyncio.to_thread(get_cfg_fn, chat_id)
        text, markup = build_menu_fn(chat_id, cfg)
        await message.reply_text("Отменено.\n\n" + text, parse_mode=ParseMode.HTML, reply_markup=markup)
        return True

    if field == "media":
        await message.reply_text("Сейчас я жду фото, видео, GIF или документ (или напиши «отмена»).")
        return True

    if field == "text":
        # Если в сообщении есть форматирование или премиум-эмодзи Telegram — берём text_html
        if message.entities:
            saved_html = message.text_html
        else:
            saved_html = message.text or ""
        await asyncio.to_thread(update_fn, chat_id, {"text_html": saved_html})
        context.user_data.pop("settings_input", None)
        cfg = await asyncio.to_thread(get_cfg_fn, chat_id)
        menu_text, markup = build_menu_fn(chat_id, cfg)
        await message.reply_text(
            f"✅ Текст {label_ru} сохранён!\n\n" + menu_text,
            parse_mode=ParseMode.HTML,
            reply_markup=markup,
        )
        return True

    if field == "buttons":
        has_custom_emoji = any(ent.type == "custom_emoji" for ent in (message.entities or ()))
        buttons_raw = message.text_html if has_custom_emoji else (message.text or "")
        rows = _parse_url_buttons_text(buttons_raw)

        if not rows:
            await message.reply_text(
                "❌ Не удалось распознать кнопки.\n"
                "Используй формат:\n"
                "<code>Чат - https://t.me/ссылка</code>\n"
                "Несколько в ряд — через <code>|</code>:\n"
                "<code>Правила - https://t.me/a | Канал - https://t.me/b</code>",
                parse_mode=ParseMode.HTML,
            )
            return True
        await asyncio.to_thread(
            update_fn,
            chat_id,
            {"buttons_json": json.dumps(rows, ensure_ascii=False)},
        )
        context.user_data.pop("settings_input", None)
        cfg = await asyncio.to_thread(get_cfg_fn, chat_id)
        menu_text, markup = build_menu_fn(chat_id, cfg)
        await message.reply_text(
            "✅ URL-кнопки сохранены!\n\n" + menu_text,
            parse_mode=ParseMode.HTML,
            reply_markup=markup,
        )
        return True

    if field == "topic":
        topic_id = None
        if raw_text.lower() not in ("0", "сброс", "основная", "general"):
            m_link = re.search(r"t\.me/(?:c/\d+|[A-Za-z0-9_]+)/(\d+)", raw_text)
            if m_link:
                topic_id = int(m_link.group(1))
            elif raw_text.isdigit():
                topic_id = int(raw_text)
            else:
                await message.reply_text(
                    "❌ Отправь числовой ID темы, ссылку на сообщение в теме "
                    "(например <code>https://t.me/c/.../123</code>) или <code>0</code> для сброса.",
                    parse_mode=ParseMode.HTML,
                )
                return True
        await asyncio.to_thread(_update_welcome_field_db, chat_id, {"topic_id": topic_id})
        context.user_data.pop("settings_input", None)
        cfg = await asyncio.to_thread(_get_welcome_settings_db, chat_id)
        menu_text, markup = _build_welcome_config_menu(chat_id, cfg)
        status_note = f"✅ Выбрана тема <code>{topic_id}</code>!" if topic_id else "✅ Тема сброшена (основной чат)."
        await message.reply_text(status_note + "\n\n" + menu_text, parse_mode=ParseMode.HTML, reply_markup=markup)
        return True

    return False
# --- Обработчик кнопок меню настроек ---
async def handle_settings_input_media(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if not message or not message.from_user or message.chat.type != "private":
        return
    if message.from_user.id != ADMIN_ID:
        return
    state = context.user_data.get("settings_input")
    if not state or state.get("field") != "media":
        return

    media_type = None
    file_id = None
    if message.photo:
        media_type = "photo"
        file_id = message.photo[-1].file_id
    elif message.video:
        media_type = "video"
        file_id = message.video.file_id
    elif message.animation:
        media_type = "animation"
        file_id = message.animation.file_id
    elif message.document:
        media_type = "document"
        file_id = message.document.file_id

    if not media_type or not file_id:
        return

    chat_id = state["chat_id"]
    is_rules = (state.get("section") == "rules")
    update_fn = _update_rules_field_db if is_rules else _update_welcome_field_db
    get_cfg_fn = _get_rules_settings_db if is_rules else _get_welcome_settings_db
    build_menu_fn = _build_rules_config_menu if is_rules else _build_welcome_config_menu

    await asyncio.to_thread(
        update_fn,
        chat_id,
        {"media_type": media_type, "media_file_id": file_id},
    )
    context.user_data.pop("settings_input", None)
    cfg = await asyncio.to_thread(get_cfg_fn, chat_id)
    menu_text, markup = build_menu_fn(chat_id, cfg)
    await message.reply_text(
        "✅ Медиа сохранено!\n\n" + menu_text,
        parse_mode=ParseMode.HTML,
        reply_markup=markup,
    )
    raise ApplicationHandlerStop
async def _clear_settings_previews(context: ContextTypes.DEFAULT_TYPE):
    items = context.user_data.pop("settings_preview_msgs", [])
    for p_chat_id, p_msg_id in items:
        try:
            await context.bot.delete_message(chat_id=p_chat_id, message_id=p_msg_id)
        except Exception:
            pass


def _remember_settings_preview(context: ContextTypes.DEFAULT_TYPE, sent_msg):
    if not sent_msg:
        return
    items = context.user_data.setdefault("settings_preview_msgs", [])
    items.append((sent_msg.chat_id, sent_msg.message_id))

async def settings_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user:
        return
    if query.from_user.id != ADMIN_ID:
        await query.answer("❌ Только администратор может менять настройки.", show_alert=True)
        return

    data = query.data or ""
    if data != "st:noop":
        await _clear_settings_previews(context)
    if data == "st:close":
        context.user_data.pop("settings_input", None)
        await query.answer()
        try:
            await query.message.delete()
        except Exception:
            pass
        return

    if data == "st:chats":
        context.user_data.pop("settings_input", None)
        await query.answer()
        chats = await asyncio.to_thread(_get_known_chats_db)
        text, markup = _build_chats_list_menu(chats)
        await _safe_edit_settings_msg(query, text, markup)
        return

    parts = data.split(":")
    action = parts[1] if len(parts) > 1 else ""

    if action == "chat":
        context.user_data.pop("settings_input", None)
        chat_id = int(parts[2])
        await query.answer()
        title = await asyncio.to_thread(_get_known_chat_title_db, chat_id)
        text, markup = _build_chat_params_menu(chat_id, title)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "bstop":
        chat_id = int(parts[2])
        if "_set_bot_stop_enabled_db" in globals() and "_is_bot_stop_enabled_db" in globals():
            cur_val = await asyncio.to_thread(globals()["_is_bot_stop_enabled_db"])
            new_val = not cur_val
            await asyncio.to_thread(globals()["_set_bot_stop_enabled_db"], new_val)
            globals()["_BOT_STOP_ENABLED_CACHE"] = new_val
            await query.answer(
                "Бот-стоп разрешён для всех!" if new_val else "Бот-стоп отключён для всех!",
                show_alert=True,
            )
        else:
            await query.answer("Функция бот-стоп не найдена.", show_alert=True)
        title = await asyncio.to_thread(_get_known_chat_title_db, chat_id)
        text, markup = _build_chat_params_menu(chat_id, title)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "bcast":
        chat_id = int(parts[2])
        await query.answer()
        title = html.escape(await asyncio.to_thread(_get_known_chat_title_db, chat_id))
        text = (
            "<b>📢 Рассылка</b>\n"
            f"<b>Чат:</b> {title}\n\n"
            "Чтобы открыть конструктор рассылки, отправь команду:\n"
            "<code>е.рассылка</code>"
        )
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Назад", callback_data=f"st:chat:{chat_id}")]])
        await _safe_edit_settings_msg(query, text, kb)
        return

    if action == "wel":
        context.user_data.pop("settings_input", None)
        chat_id = int(parts[2])
        await query.answer()
        cfg = await asyncio.to_thread(_get_welcome_settings_db, chat_id)
        text, markup = _build_welcome_main_menu(chat_id, cfg)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action in ("wel_on", "wel_off"):
        chat_id = int(parts[2])
        enabled = (action == "wel_on")
        await asyncio.to_thread(_update_welcome_field_db, chat_id, {"enabled": enabled})
        await query.answer("Приветствие включено ✅" if enabled else "Приветствие отключено ❌")
        cfg = await asyncio.to_thread(_get_welcome_settings_db, chat_id)
        text, markup = _build_welcome_main_menu(chat_id, cfg)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "wel_mode":
        chat_id = int(parts[2])
        mode = parts[3] if len(parts) > 3 and parts[3] in ("always", "once") else "always"
        await asyncio.to_thread(_update_welcome_field_db, chat_id, {"mode": mode})
        await query.answer("Режим обновлён")
        cfg = await asyncio.to_thread(_get_welcome_settings_db, chat_id)
        text, markup = _build_welcome_main_menu(chat_id, cfg)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "wel_del":
        chat_id = int(parts[2])
        cfg = await asyncio.to_thread(_get_welcome_settings_db, chat_id)
        new_val = not cfg["delete_last"]
        await asyncio.to_thread(_update_welcome_field_db, chat_id, {"delete_last": new_val})
        await query.answer("Автоудаление прошлого включено" if new_val else "Автоудаление прошлого выключено")
        cfg["delete_last"] = new_val
        text, markup = _build_welcome_main_menu(chat_id, cfg)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "wel_cfg":
        context.user_data.pop("settings_input", None)
        chat_id = int(parts[2])
        await query.answer()
        cfg = await asyncio.to_thread(_get_welcome_settings_db, chat_id)
        text, markup = _build_welcome_config_menu(chat_id, cfg)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "wel_pos":
        chat_id = int(parts[2])
        cfg = await asyncio.to_thread(_get_welcome_settings_db, chat_id)
        new_val = not cfg["media_below_text"]
        await asyncio.to_thread(_update_welcome_field_db, chat_id, {"media_below_text": new_val})
        await query.answer("Медиа будет под текстом ✅" if new_val else "Медиа будет над текстом")
        cfg["media_below_text"] = new_val
        text, markup = _build_welcome_config_menu(chat_id, cfg)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "wel_set":
        chat_id = int(parts[2])
        field = parts[3]
        await query.answer()
        context.user_data["settings_input"] = {"chat_id": chat_id, "field": field}

        prompts = {
            "text": (
                "<b>📄 Отправь текст приветствия</b>\n\n"
                "Поддерживаются форматирование, премиум-эмодзи и переменные:\n"
                "• <code>{user}</code> — упоминание новичка\n"
                "• <code>{name}</code> — имя\n"
                "• <code>{username}</code> — @username\n"
                "• <code>{chat}</code> — название чата"
            ),
            "media": (
                "<b>📸 Отправь медиа для приветствия</b>\n\n"
                "Подойдёт фото, видео, GIF или документ."
            ),
            "buttons": (
                "<b>🔠 Отправь URL-кнопки</b>\n\n"
                "Формат:\n"
                "<code>Чат - https://t.me/ссылка</code>\n"
                "Несколько кнопок в один ряд — через <code>|</code>:\n"
                "<code>Правила - https://t.me/a | Канал - https://t.me/b</code>"
            ),
            "topic": (
                "<b>📁 Выбрать тему (для форум-групп)</b>\n\n"
                "Отправь ID темы, ссылку на любое сообщение в теме "
                "или <code>0</code>, чтобы отправлять в основной чат."
            ),
        }
        kb_rows = []
        if field in ("text", "media", "buttons"):
            kb_rows.append([InlineKeyboardButton("🗑 Удалить текущее", callback_data=f"st:wel_clr:{chat_id}:{field}")])
        kb_rows.append([InlineKeyboardButton("❌ Отмена", callback_data=f"st:wel_cfg:{chat_id}")])
        await _safe_edit_settings_msg(query, prompts.get(field, "Отправь значение:"), InlineKeyboardMarkup(kb_rows))
        return
    if action == "noop":
        await query.answer()
        return

    if action == "rul":
        context.user_data.pop("settings_input", None)
        chat_id = int(parts[2])
        await query.answer()
        text, markup = _build_rules_main_menu(chat_id)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "rul_cfg":
        context.user_data.pop("settings_input", None)
        chat_id = int(parts[2])
        await query.answer()
        cfg = await asyncio.to_thread(_get_rules_settings_db, chat_id)
        text, markup = _build_rules_config_menu(chat_id, cfg)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "rul_pos":
        chat_id = int(parts[2])
        cfg = await asyncio.to_thread(_get_rules_settings_db, chat_id)
        new_val = not cfg["media_below_text"]
        await asyncio.to_thread(_update_rules_field_db, chat_id, {"media_below_text": new_val})
        await query.answer("Медиа будет под текстом ✅" if new_val else "Медиа будет над текстом")
        cfg["media_below_text"] = new_val
        text, markup = _build_rules_config_menu(chat_id, cfg)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "rul_set":
        chat_id = int(parts[2])
        field = parts[3]
        await query.answer()
        context.user_data["settings_input"] = {"section": "rules", "chat_id": chat_id, "field": field}

        prompts = {
            "text": (
                "<b>📄 Отправь текст правил</b>\n\n"
                "Поддерживаются форматирование, премиум-эмодзи и переменные:\n"
                "• <code>{user}</code> — упоминание\n"
                "• <code>{name}</code> — имя\n"
                "• <code>{username}</code> — @username\n"
                "• <code>{chat}</code> — название чата"
            ),
            "media": (
                "<b>📸 Отправь медиа для правил</b>\n\n"
                "Подойдёт фото, видео, GIF или документ."
            ),
            "buttons": (
                "<b>🔠 Отправь URL-кнопки</b>\n\n"
                "Формат:\n"
                "<code>Чат - https://t.me/ссылка</code>\n"
                "Несколько кнопок в один ряд — через <code>|</code>:\n"
                "<code>Чат - https://t.me/a | Канал - https://t.me/b</code>"
            ),
        }
        kb_rows = [
            [InlineKeyboardButton("🗑 Удалить текущее", callback_data=f"st:rul_clr:{chat_id}:{field}")],
            [InlineKeyboardButton("❌ Отмена", callback_data=f"st:rul_cfg:{chat_id}")],
        ]
        await _safe_edit_settings_msg(query, prompts.get(field, "Отправь значение:"), InlineKeyboardMarkup(kb_rows))
        return

    if action == "rul_clr":
        chat_id = int(parts[2])
        field = parts[3]
        if field == "text":
            await asyncio.to_thread(_update_rules_field_db, chat_id, {"text_html": None})
        elif field == "media":
            await asyncio.to_thread(_update_rules_field_db, chat_id, {"media_type": None, "media_file_id": None})
        elif field == "buttons":
            await asyncio.to_thread(_update_rules_field_db, chat_id, {"buttons_json": None})
        context.user_data.pop("settings_input", None)
        await query.answer("Удалено ✅")
        cfg = await asyncio.to_thread(_get_rules_settings_db, chat_id)
        text, markup = _build_rules_config_menu(chat_id, cfg)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "rul_view":
        chat_id = int(parts[2])
        only = parts[3]
        cfg = await asyncio.to_thread(_get_rules_settings_db, chat_id)
        if only == "text" and not cfg.get("text_html"):
            await query.answer("Текст ещё не задан.", show_alert=True)
            return
        if only == "media" and not (cfg.get("media_type") and cfg.get("media_file_id")):
            await query.answer("Медиа ещё не задано.", show_alert=True)
            return
        if only == "buttons" and not cfg.get("buttons_json"):
            await query.answer("URL-кнопки ещё не заданы.", show_alert=True)
            return
        await query.answer()
        chat_title = await asyncio.to_thread(_get_known_chat_title_db, chat_id)
        try:
            sent_preview = await _send_welcome_payload(
                context.bot,
                query.message.chat_id,
                cfg,
                query.from_user,
                chat_title,
                only=only,
            )
            _remember_settings_preview(context, sent_preview)
        except Exception as e:

            logger.exception("Ошибка предпросмотра правил: %s", e)
            await query.message.reply_text(f"❌ Ошибка предпросмотра: {e}")
        return

    if action == "perms":
        chat_id = int(parts[2])
        origin = parts[3] if len(parts) > 3 else "rul"
        await query.answer()
        text, markup = await asyncio.to_thread(_build_cmd_perms_menu, chat_id, None, origin)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "perm_set":
        chat_id = int(parts[2])
        cmd_key = parts[3]
        mode_key = parts[4]
        origin = parts[5] if len(parts) > 5 else "rul"
        await asyncio.to_thread(_set_command_perm_db, chat_id, cmd_key, mode_key)
        await query.answer(f"Сохранено: {PERM_MODE_LABELS.get(mode_key, mode_key)}")
        text, markup = await asyncio.to_thread(_build_cmd_perms_menu, chat_id, None, origin)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "mod":
        context.user_data.pop("settings_input", None)
        chat_id = int(parts[2])
        await query.answer()
        text, markup = _build_moderation_main_menu(chat_id)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "adm":
        chat_id = int(parts[2])
        await query.answer()
        text, markup = await _build_admins_roles_menu(context.bot, chat_id)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "role":
        chat_id = int(parts[2])
        role = parts[3]
        if role not in MOD_ROLE_META:
            await query.answer("Неизвестная роль.", show_alert=True)
            return
        await query.answer()
        text, markup = await _build_role_card_menu(context.bot, chat_id, role)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "adm_h":
        chat_id = int(parts[2])
        role = parts[3]
        target_uid = int(parts[4])
        hidden = await asyncio.to_thread(_toggle_hidden_admin_db, chat_id, target_uid)
        await query.answer("Скрыт из списка «админы» 🙈" if hidden else "Снова отображается в списке 👁")
        text, markup = await _build_role_card_menu(context.bot, chat_id, role)
        await _safe_edit_settings_msg(query, text, markup)
        return

    
    if action == "wel_clr":
        chat_id = int(parts[2])
        field = parts[3]
        if field == "text":
            await asyncio.to_thread(_update_welcome_field_db, chat_id, {"text_html": None})
        elif field == "media":
            await asyncio.to_thread(_update_welcome_field_db, chat_id, {"media_type": None, "media_file_id": None})
        elif field == "buttons":
            await asyncio.to_thread(_update_welcome_field_db, chat_id, {"buttons_json": None})
        context.user_data.pop("settings_input", None)
        await query.answer("Удалено ✅")
        cfg = await asyncio.to_thread(_get_welcome_settings_db, chat_id)
        text, markup = _build_welcome_config_menu(chat_id, cfg)
        await _safe_edit_settings_msg(query, text, markup)
        return
    if action == "cmd":
        context.user_data.pop("settings_input", None)
        context.user_data.pop("custom_cmd_draft", None)
        chat_id = int(parts[2])
        await query.answer()
        cmds = await asyncio.to_thread(_list_custom_cmds_db, chat_id)
        text, markup = _build_custom_cmds_list_menu(chat_id, cmds)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "cmd_add":
        context.user_data.pop("settings_input", None)
        chat_id = int(parts[2])
        await query.answer()
        context.user_data["custom_cmd_draft"] = {
            "chat_id": chat_id,
            "trigger": None,
            "response_html": None,
            "reply_only": False,
        }

        text, markup = _build_custom_cmd_editor_menu(chat_id, 0, None, None)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "cmd_edit":
        context.user_data.pop("settings_input", None)
        context.user_data.pop("custom_cmd_draft", None)
        chat_id = int(parts[2])
        cmd_id = int(parts[3])
        item = await asyncio.to_thread(_get_custom_cmd_by_id_db, chat_id, cmd_id)
        if not item:
            await query.answer("Команда не найдена.", show_alert=True)
            cmds = await asyncio.to_thread(_list_custom_cmds_db, chat_id)
            text, markup = _build_custom_cmds_list_menu(chat_id, cmds)
            await _safe_edit_settings_msg(query, text, markup)
            return
        await query.answer()
        text, markup = _build_custom_cmd_editor_menu(
            chat_id, cmd_id, item["trigger_display"], item["response_html"], item.get("reply_only", False)
        )

        await _safe_edit_settings_msg(query, text, markup)
        return
    if action == "warn_cfg":
        context.user_data.pop("settings_input", None)
        chat_id = int(parts[2])
        await query.answer()
        cfg = await asyncio.to_thread(_get_warn_settings_db, chat_id)
        text, markup = _build_warn_settings_menu(chat_id, cfg)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "warn_set":
        chat_id = int(parts[2])
        kind = parts[3]
        val = parts[4]
        if kind == "limit":
            await asyncio.to_thread(_update_warn_settings_db, chat_id, {"warn_limit": int(val)})
            await query.answer(f"Лимит варнов: {val} ✅")
        elif kind == "act":
            if val == "mute_60":
                await asyncio.to_thread(_update_warn_settings_db, chat_id, {"action": "mute", "mute_minutes": 60})
                await query.answer("Наказание: мут 1 ч. ✅")
            elif val == "mute_1440":
                await asyncio.to_thread(_update_warn_settings_db, chat_id, {"action": "mute", "mute_minutes": 1440})
                await query.answer("Наказание: мут 24 ч. ✅")
            elif val in ("kick", "ban"):
                await asyncio.to_thread(_update_warn_settings_db, chat_id, {"action": val})
                await query.answer(f"Наказание: {WARN_ACTION_LABELS[val]} ✅")
        cfg = await asyncio.to_thread(_get_warn_settings_db, chat_id)
        text, markup = _build_warn_settings_menu(chat_id, cfg)
        await _safe_edit_settings_msg(query, text, markup)
        return


    
    if action == "cmd_set":
        chat_id = int(parts[2])
        cmd_id = int(parts[3])
        field = parts[4]
        await query.answer()
        context.user_data["settings_input"] = {
            "section": "custom_cmd",
            "chat_id": chat_id,
            "cmd_id": cmd_id,
            "field": field,
        }
        if field == "name":
            prompt = (
                "<b>🏷 Отправь название команды</b>\n\n"
                "Это слово или фраза, на которую будет отвечать бот (например: <code>прайс</code>, "
                "<code>инфо</code> или <code>/info</code>). Регистр не важен."
            )
        else:
            prompt = (
                "<b>💬 Отправь ответ команды</b>\n\n"
                "Поддерживаются форматирование, премиум-эмодзи и переменные:\n"
                "• <code>{user}</code> — упоминание\n"
                "• <code>{name}</code> — имя\n"
                "• <code>{username}</code> — @username\n"
                "• <code>{chat}</code> — название чата"
            )
        back_cb = f"st:cmd_back:{chat_id}:{cmd_id}"
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Отмена", callback_data=back_cb)]])
        await _safe_edit_settings_msg(query, prompt, kb)
        return

    if action == "cmd_back":
        context.user_data.pop("settings_input", None)
        chat_id = int(parts[2])
        cmd_id = int(parts[3])
        await query.answer()
        if cmd_id == 0:
            draft = context.user_data.get("custom_cmd_draft") or {"chat_id": chat_id}
            text, markup = _build_custom_cmd_editor_menu(
                chat_id, 0, draft.get("trigger"), draft.get("response_html"), bool(draft.get("reply_only", False))
            )

        else:
            item = await asyncio.to_thread(_get_custom_cmd_by_id_db, chat_id, cmd_id)
            if not item:
                cmds = await asyncio.to_thread(_list_custom_cmds_db, chat_id)
                text, markup = _build_custom_cmds_list_menu(chat_id, cmds)
            else:
                text, markup = _build_custom_cmd_editor_menu(
                chat_id, cmd_id, item["trigger_display"], item["response_html"], bool(item.get("reply_only", False))
            )

        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "cmd_save":
        chat_id = int(parts[2])
        draft = context.user_data.get("custom_cmd_draft")
        if not draft or draft.get("chat_id") != chat_id:
            await query.answer("Черновик не найден, начни заново.", show_alert=True)
            cmds = await asyncio.to_thread(_list_custom_cmds_db, chat_id)
            text, markup = _build_custom_cmds_list_menu(chat_id, cmds)
            await _safe_edit_settings_msg(query, text, markup)
            return
        trig = (draft.get("trigger") or "").strip()
        resp = draft.get("response_html") or ""
        if not trig or not resp.strip():
            await query.answer("Сначала задай название и ответ команды!", show_alert=True)
            return
        ok, res = await asyncio.to_thread(
            _create_custom_cmd_db,
            chat_id,
            trig,
            resp,
            bool(draft.get("reply_only", False)),
        )
        if not ok:
            await query.answer(str(res), show_alert=True)
            return
        context.user_data.pop("custom_cmd_draft", None)
        context.user_data.pop("settings_input", None)
        await query.answer("Команда сохранена ✅", show_alert=True)
        cmds = await asyncio.to_thread(_list_custom_cmds_db, chat_id)
        text, markup = _build_custom_cmds_list_menu(chat_id, cmds)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "cmd_rep":
        chat_id = int(parts[2])
        cmd_id = int(parts[3])
        if cmd_id == 0:
            draft = context.user_data.setdefault(
                "custom_cmd_draft",
                {"chat_id": chat_id, "trigger": None, "response_html": None, "reply_only": False},
            )
            new_val = not bool(draft.get("reply_only", False))
            draft["reply_only"] = new_val
            await query.answer("Только реплаем: ВКЛ ✅" if new_val else "Только реплаем: ВЫКЛ ❌")
            text, markup = _build_custom_cmd_editor_menu(
                chat_id, 0, draft.get("trigger"), draft.get("response_html"), new_val
            )
            await _safe_edit_settings_msg(query, text, markup)
            return

        new_val = await asyncio.to_thread(_toggle_custom_cmd_reply_only_db, chat_id, cmd_id)
        if new_val is None:
            await query.answer("Команда не найдена.", show_alert=True)
            cmds = await asyncio.to_thread(_list_custom_cmds_db, chat_id)
            text, markup = _build_custom_cmds_list_menu(chat_id, cmds)
            await _safe_edit_settings_msg(query, text, markup)
            return
        item = await asyncio.to_thread(_get_custom_cmd_by_id_db, chat_id, cmd_id)
        await query.answer("Только реплаем: ВКЛ ✅" if new_val else "Только реплаем: ВЫКЛ ❌")
        text, markup = _build_custom_cmd_editor_menu(
            chat_id, cmd_id, item["trigger_display"], item["response_html"], new_val
        )
        await _safe_edit_settings_msg(query, text, markup)
        return


    
    if action == "cmd_del":
        chat_id = int(parts[2])
        cmd_id = int(parts[3])
        await asyncio.to_thread(_delete_custom_cmd_db, chat_id, cmd_id)
        context.user_data.pop("settings_input", None)
        await query.answer("Команда удалена 🗑")
        cmds = await asyncio.to_thread(_list_custom_cmds_db, chat_id)
        text, markup = _build_custom_cmds_list_menu(chat_id, cmds)
        await _safe_edit_settings_msg(query, text, markup)
        return

    if action == "cmd_view":
        chat_id = int(parts[2])
        cmd_id = int(parts[3])
        if cmd_id == 0:
            draft = context.user_data.get("custom_cmd_draft") or {}
            resp = draft.get("response_html")
        else:
            item = await asyncio.to_thread(_get_custom_cmd_by_id_db, chat_id, cmd_id)
            resp = item["response_html"] if item else None
        if not resp:
            await query.answer("Ответ ещё не задан.", show_alert=True)
            return
        await query.answer()
        chat_title = await asyncio.to_thread(_get_known_chat_title_db, chat_id)
        rendered = _format_welcome_text(resp, query.from_user, chat_title)
        try:
            sent_preview = await context.bot.send_message(
                chat_id=query.message.chat_id,
                text=rendered,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
            if "_remember_settings_preview" in globals():
                globals()["_remember_settings_preview"](context, sent_preview)
        except Exception as e:
            logger.exception("Ошибка предпросмотра команды: %s", e)
            await query.message.reply_text(f"❌ Ошибка предпросмотра: {e}")
        return
    if action == "wel_view":
        chat_id = int(parts[2])
        only = parts[3]
        cfg = await asyncio.to_thread(_get_welcome_settings_db, chat_id)
        if only == "text" and not cfg.get("text_html"):
            await query.answer("Текст ещё не задан.", show_alert=True)
            return
        if only == "media" and not (cfg.get("media_type") and cfg.get("media_file_id")):
            await query.answer("Медиа ещё не задано.", show_alert=True)
            return
        if only == "buttons" and not cfg.get("buttons_json"):
            await query.answer("URL-кнопки ещё не заданы.", show_alert=True)
            return
        await query.answer()
        chat_title = await asyncio.to_thread(_get_known_chat_title_db, chat_id)
        try:
            sent_preview = await _send_welcome_payload(
                context.bot,
                query.message.chat_id,
                cfg,
                query.from_user,
                chat_title,
                only=only,
            )
            _remember_settings_preview(context, sent_preview)
        except Exception as e:
            logger.exception("Ошибка предпросмотра приветствия: %s", e)
            await query.message.reply_text(f"❌ Ошибка предпросмотра: {e}")
        return

    await query.answer()


# --- Отправка приветствия при входе нового участника ---

async def _deliver_welcome_for_member(bot, chat, member, thread_fallback: int | None = None):
    if member.is_bot:
        return

    cfg = await asyncio.to_thread(_get_welcome_settings_db, chat.id)
    logger.info(
        "JOIN check chat=%s (%s) user=%s enabled=%s mode=%s has_text=%s has_media=%s topic=%s",
        chat.id,
        chat.title,
        member.id,
        cfg.get("enabled"),
        cfg.get("mode"),
        bool(cfg.get("text_html")),
        bool(cfg.get("media_file_id")),
        cfg.get("topic_id"),
    )

    if not cfg.get("enabled"):
        return
    if not cfg.get("text_html") and not cfg.get("media_file_id"):
        return

    now_ts = time.monotonic()
    dedup_key = (chat.id, member.id)
    if now_ts - _WELCOME_DEDUP.get(dedup_key, 0.0) < 15.0:
        return
    _WELCOME_DEDUP[dedup_key] = now_ts

    if cfg["mode"] == "once":
        is_new = await asyncio.to_thread(_welcome_mark_sent_if_new_db, chat.id, member.id)
        if not is_new:
            logger.info("Welcome skipped (mode=once, already sent) chat=%s user=%s", chat.id, member.id)
            return

    if cfg["delete_last"] and cfg.get("last_message_id"):
        try:
            await bot.delete_message(chat_id=chat.id, message_id=cfg["last_message_id"])
        except Exception:
            pass

    target_thread = cfg.get("topic_id") or thread_fallback
    try:
        sent = await _send_welcome_payload(
            bot,
            chat.id,
            cfg,
            member,
            chat.title or "",
            thread_id=target_thread,
            only="full",
        )
        logger.info("Welcome SENT chat=%s user=%s msg_id=%s", chat.id, member.id, sent.message_id if sent else None)
        if sent and cfg["delete_last"]:
            await asyncio.to_thread(
                _update_welcome_field_db,
                chat.id,
                {"last_message_id": sent.message_id},
            )
    except Exception:
        logger.exception("Ошибка отправки приветствия в чат %s", chat.id)


async def send_welcome_on_join(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if not message or not message.chat or not message.new_chat_members:
        return
    chat = message.chat
    if chat.type not in ("group", "supergroup"):
        return

    await _track_chat_from_message(message)
    for member in message.new_chat_members:
        await _deliver_welcome_for_member(
            context.bot,
            chat,
            member,
            thread_fallback=getattr(message, "message_thread_id", None),
        )


async def handle_chat_member_welcome(update: Update, context: ContextTypes.DEFAULT_TYPE):
    cmu = update.chat_member
    if not cmu or not cmu.chat:
        return
    chat = cmu.chat
    if chat.type not in ("group", "supergroup"):
        return

    old_m = cmu.old_chat_member
    new_m = cmu.new_chat_member
    old_in = old_m.status in ("creator", "administrator", "member") or (
        old_m.status == "restricted" and bool(getattr(old_m, "is_member", False))
    )
    new_in = new_m.status in ("creator", "administrator", "member") or (
        new_m.status == "restricted" and bool(getattr(new_m, "is_member", False))
    )
    # Срабатываем только на сам факт входа (не был в чате -> стал в чате)
    if not old_in and new_in:
        await _deliver_welcome_for_member(context.bot, chat, new_m.user)


def init_privacy_and_stop_tables():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS bot_user_cache (
                    user_id BIGINT PRIMARY KEY,
                    username TEXT,
                    first_name TEXT
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS account_privacy (
                    user_id BIGINT PRIMARY KEY,
                    is_private BOOLEAN NOT NULL DEFAULT FALSE
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS account_privacy_list (
                    owner_id BIGINT NOT NULL,
                    target_id BIGINT NOT NULL,
                    mode TEXT NOT NULL CHECK (mode IN ('allow', 'deny')),
                    PRIMARY KEY (owner_id, target_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS bot_stop_rules (
                    blocker_id BIGINT NOT NULL,
                    blocked_id BIGINT NOT NULL,
                    PRIMARY KEY (blocker_id, blocked_id)
                )
            """)
        conn.commit()
    finally:
        conn.close()


async def _delete_bot_stop_msg_later(
    bot,
    chat_id: int,
    thread_id: int | None,
    message_id: int,
    delay: float = _BOT_STOP_DELETE_DELAY,
):
    try:
        await asyncio.sleep(delay)
        try:
            await bot.delete_message(chat_id=chat_id, message_id=message_id)
        except Exception:
            pass
        key = (chat_id, thread_id)
        ids = _BOT_STOP_WARN_MSG_IDS.get(key)
        if ids and message_id in ids:
            ids.remove(message_id)
            if not ids:
                _BOT_STOP_WARN_MSG_IDS.pop(key, None)
    except asyncio.CancelledError:
        pass
def _upsert_user_cache(user_id: int, username_lower: str | None, first_name: str):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO bot_user_cache (user_id, username, first_name)
                VALUES (%s, %s, %s)
                ON CONFLICT (user_id) DO UPDATE
                SET username = EXCLUDED.username,
                    first_name = EXCLUDED.first_name
                """,
                (user_id, username_lower, first_name),
            )
        conn.commit()
    finally:
        conn.close()


def _find_user_by_username(username_lower: str):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT user_id, first_name, username
                FROM bot_user_cache
                WHERE LOWER(username) = %s
                LIMIT 1
                """,
                (username_lower,),
            )
            row = cur.fetchone()
            if row:
                return int(row[0]), (row[1] or row[2] or "Пользователь"), row[2]
    finally:
        conn.close()
    return None


def _get_usernames_for_ids(user_ids: set[int]) -> set[str]:
    if not user_ids:
        return set()
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT LOWER(username)
                FROM bot_user_cache
                WHERE user_id = ANY(%s) AND username IS NOT NULL AND username <> ''
                """,
                (list(user_ids),),
            )
            return {r[0] for r in cur.fetchall() if r[0]}
    finally:
        conn.close()


def _load_bot_stop_cache_db() -> dict[int, set[int]]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT blocker_id, blocked_id FROM bot_stop_rules")
            rows = cur.fetchall()
    finally:
        conn.close()

    cache: dict[int, set[int]] = {}
    for blocker_id, blocked_id in rows:
        cache.setdefault(int(blocked_id), set()).add(int(blocker_id))
    return cache


def _toggle_bot_stop_db(blocker_id: int, blocked_id: int) -> bool:
    """Возвращает True, если запрет включён, False — если снят."""
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM bot_stop_rules WHERE blocker_id = %s AND blocked_id = %s",
                (blocker_id, blocked_id),
            )
            exists = cur.fetchone() is not None
            if exists:
                cur.execute(
                    "DELETE FROM bot_stop_rules WHERE blocker_id = %s AND blocked_id = %s",
                    (blocker_id, blocked_id),
                )
                active = False
            else:
                cur.execute(
                    "INSERT INTO bot_stop_rules (blocker_id, blocked_id) VALUES (%s, %s)",
                    (blocker_id, blocked_id),
                )
                active = True
        conn.commit()
        return active
    finally:
        conn.close()


def _set_account_privacy_global(owner_id: int, is_private: bool):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO account_privacy (user_id, is_private)
                VALUES (%s, %s)
                ON CONFLICT (user_id) DO UPDATE SET is_private = EXCLUDED.is_private
                """,
                (owner_id, is_private),
            )
            if not is_private:
                # «+аккаунт» открывает для всех — сбрасываем чёрный список
                cur.execute(
                    "DELETE FROM account_privacy_list WHERE owner_id = %s AND mode = 'deny'",
                    (owner_id,),
                )
        conn.commit()
    finally:
        conn.close()


def _set_account_privacy_user(owner_id: int, target_id: int, mode: str):
    """mode: 'allow' (+аккаунт @user) или 'deny' (-аккаунт @user)."""
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO account_privacy_list (owner_id, target_id, mode)
                VALUES (%s, %s, %s)
                ON CONFLICT (owner_id, target_id) DO UPDATE SET mode = EXCLUDED.mode
                """,
                (owner_id, target_id, mode),
            )
        conn.commit()
    finally:
        conn.close()


def can_view_account(owner_id: int, viewer_id: int) -> bool:
    if owner_id == viewer_id:
        return True
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT is_private FROM account_privacy WHERE user_id = %s",
                (owner_id,),
            )
            row = cur.fetchone()
            is_private = bool(row[0]) if row else False

            cur.execute(
                "SELECT mode FROM account_privacy_list WHERE owner_id = %s AND target_id = %s",
                (owner_id, viewer_id),
            )
            entry = cur.fetchone()
            mode = entry[0] if entry else None

            if is_private:
                # Закрытый аккаунт: смотреть могут только те, кто в списке allow
                return mode == "allow"
            # Открытый аккаунт: смотреть могут все, кроме тех, кто в списке deny
            return mode != "deny"
    finally:
        conn.close()


async def _resolve_target_user(message, raw_arg: str | None = None):
    """
    Возвращает (user_id, display_name, username) или None.
    Приоритет: text_mention -> @username -> reply_to_message.
    """
    for ent in (message.entities or ()):
        if ent.type == "text_mention" and ent.user:
            u = ent.user
            uname_low = (u.username or "").lower() or None
            fname = u.first_name or ""
            _USER_CACHE_MEM[u.id] = (uname_low, fname)
            await asyncio.to_thread(_upsert_user_cache, u.id, uname_low, fname)
            return u.id, (u.first_name or u.username or "Пользователь"), u.username

    if raw_arg:
        cleaned = raw_arg.strip().split()[0]
        if cleaned.startswith("@"):
            uname = cleaned[1:].strip().lower()
            if uname:
                found = await asyncio.to_thread(_find_user_by_username, uname)
                if found:
                    return found
        return None

    reply = message.reply_to_message
    if reply and reply.from_user:
        u = reply.from_user
        uname_low = (u.username or "").lower() or None
        fname = u.first_name or ""
        _USER_CACHE_MEM[u.id] = (uname_low, fname)
        await asyncio.to_thread(_upsert_user_cache, u.id, uname_low, fname)
        return u.id, (u.first_name or u.username or "Пользователь"), u.username

    return None

VOTE_WIZARD_STATE = {} 
def init_poll_tables():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""CREATE TABLE IF NOT EXISTS poll_participants (
                    user_id BIGINT PRIMARY KEY,
                    full_name TEXT NOT NULL,
                    username TEXT ) """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS poll_votes (
                    voter_id BIGINT NOT NULL,
                    nomination_id INTEGER NOT NULL,
                    candidate_id BIGINT NOT NULL,
                    PRIMARY KEY (voter_id, nomination_id, candidate_id)  )  """)
            cur.execute(""" CREATE TABLE IF NOT EXISTS poll_status (
                    id SERIAL PRIMARY KEY,
                    is_registration_open BOOLEAN DEFAULT FALSE,
                    is_voting_open BOOLEAN DEFAULT FALSE,
                    poll_number INTEGER NOT NULL DEFAULT 0 )  """)
            cur.execute(""" ALTER TABLE poll_status
                ADD COLUMN IF NOT EXISTS poll_number INTEGER NOT NULL DEFAULT 0 """)
            cur.execute("INSERT INTO poll_status (id) VALUES (1) ON CONFLICT DO NOTHING")
        conn.commit()
    finally:
        conn.close()

async def handle_account_privacy_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    message = update.effective_message
    if not message or not message.from_user or not message.text:
        return False

    text_clean = message.text.strip()
    m = re.match(r"^([+-])\s*аккаунт(?:\s+(.+))?$", text_clean, flags=re.IGNORECASE)
    if not m:
        return False

    sign = m.group(1)
    raw_arg = m.group(2)
    owner_id = message.from_user.id

    has_target_hint = bool(raw_arg) or bool(message.reply_to_message)
    if has_target_hint:
        target = await _resolve_target_user(message, raw_arg)
        if not target:
            await message.reply_text(
                "Не удалось найти пользователя. Ответьте реплаем на его сообщение "
                "или укажите @username (пользователь должен хотя бы раз написать в чат)."
            )
            return True

        target_id, target_name, target_username = target
        if target_id == owner_id:
            await message.reply_text("Нельзя применить эту команду к самому себе.")
            return True

        label = f"@{target_username}" if target_username else target_name
        safe_label = html.escape(str(label))

        if sign == "-":
            await asyncio.to_thread(_set_account_privacy_user, owner_id, target_id, "deny")
            await message.reply_text(
                f"🔒 Ваш аккаунт скрыт от {safe_label}",
                parse_mode=ParseMode.HTML,
            )
        else:
            await asyncio.to_thread(_set_account_privacy_user, owner_id, target_id, "allow")
            await message.reply_text(
                f"🔓 Ваш аккаунт открыт для {safe_label}",
                parse_mode=ParseMode.HTML,
            )
        return True

    # Без реплая и без @ — глобальная настройка аккаунта
    if sign == "-":
        await asyncio.to_thread(_set_account_privacy_global, owner_id, True)
        await message.reply_text("🔒 Ваш аккаунт скрыт от посторонних глаз")
    else:
        await asyncio.to_thread(_set_account_privacy_global, owner_id, False)
        await message.reply_text("🔓 Ваш аккаунт открыт для всех")
    return True

import time

# (sender_id, blocker_id) -> время последнего предупреждения
_BOT_STOP_WARN_TS: dict[tuple[int, int], float] = {}
BOT_STOP_WARN_COOLDOWN = 60.0  # 1 минута


async def enforce_bot_stop_and_cache(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global _BOT_STOP_CACHE
    message = update.effective_message
    if not message or not message.from_user or not message.chat:
        return
    if message.chat.type not in ("group", "supergroup"):
        return

    sender = message.from_user
    uname_low = (sender.username or "").lower() or None
    fname = sender.first_name or ""

    # Кэшируем данные отправителя
    if _USER_CACHE_MEM.get(sender.id) != (uname_low, fname):
        _USER_CACHE_MEM[sender.id] = (uname_low, fname)
        await asyncio.to_thread(_upsert_user_cache, sender.id, uname_low, fname)

    # Инициализация кэша правил при старте
    if _BOT_STOP_CACHE is None:
        _BOT_STOP_CACHE = await asyncio.to_thread(_load_bot_stop_cache_db)

    blockers = _BOT_STOP_CACHE.get(sender.id)
    if not blockers:
        return

    hit_blocker_id = None

    # 1. Проверка реплая на заблокировавшего пользователя
    reply = message.reply_to_message
    if reply and reply.from_user and reply.from_user.id in blockers:
        hit_blocker_id = reply.from_user.id

    # 2. Проверка скрытого упоминания (text_mention)
    if hit_blocker_id is None:
        all_entities = list(message.entities or ()) + list(message.caption_entities or ())
        for ent in all_entities:
            if ent.type == "text_mention" and ent.user and ent.user.id in blockers:
                hit_blocker_id = ent.user.id
                break

    # 3. Проверка упоминания по @username
    if hit_blocker_id is None:
        text = message.text or message.caption or ""
        mentions = {x.lower() for x in re.findall(r"@([A-Za-z0-9_]{3,32})", text)}
        if mentions:
            blocker_usernames = await asyncio.to_thread(_get_usernames_for_ids, blockers)
            if mentions & blocker_usernames:
                # Берём первого из blockers для ключа антиспама
                hit_blocker_id = next(iter(blockers))

    if hit_blocker_id is not None:
        text_raw = (message.text or "").strip()
        ran_custom = False
        # Выполняем команды (в том числе персональные, например .ап) до удаления
        if text_raw:
            await handle_account_privacy_command(update, context)
            await handle_bot_stop_command(update, context)
            if ran_custom and "handle_custom_command_trigger" in globals():
                ran_custom = bool(await handle_custom_command_trigger(update, context))

        # Если сработала команда (.ап / реп) — не спамим предупреждением бот стоп
        if not ran_custom:
            now_ts = time.monotonic()
            warn_key = (sender.id, hit_blocker_id)
            last_ts = _BOT_STOP_WARN_TS.get(warn_key, 0.0)
            if now_ts - last_ts >= BOT_STOP_WARN_COOLDOWN:
                _BOT_STOP_WARN_TS[warn_key] = now_ts
                thread_id = getattr(message, "message_thread_id", None)
                chat_key = (message.chat_id, thread_id)

                prev_ids = _BOT_STOP_WARN_MSG_IDS.pop(chat_key, [])
                for old_msg_id in prev_ids:
                    try:
                        await context.bot.delete_message(
                            chat_id=message.chat_id,
                            message_id=old_msg_id,
                        )
                    except Exception:
                        pass

                try:
                    sent_warn = await context.bot.send_message(
                        chat_id=message.chat_id,
                        message_thread_id=thread_id,
                        text="<tg-emoji emoji-id='5291966640060147778'>🔥</tg-emoji> Ты не можешь реплить и отмечать этого пользователя",
                        parse_mode=ParseMode.HTML,
                        reply_to_message_id=message.message_id,
                        allow_sending_without_reply=True,
                    )
                    _BOT_STOP_WARN_MSG_IDS[chat_key] = [sent_warn.message_id]
                    task = asyncio.create_task(
                        _delete_bot_stop_msg_later(
                            context.bot,
                            message.chat_id,
                            thread_id,
                            sent_warn.message_id,
                            _BOT_STOP_DELETE_DELAY,
                        )
                    )
                    _BOT_STOP_BG_TASKS.add(task)
                    task.add_done_callback(_BOT_STOP_BG_TASKS.discard)
                except Exception as e:
                    logger.warning("Не удалось отправить предупреждение бот стоп: %s", e)

        # Удаляем сообщение нарушителя (если хочешь оставлять .ап в чате — добавь `if ran_custom: raise ApplicationHandlerStop` строкой выше)
        try:
            await message.delete()
        except Exception as e:
            logger.warning(
                "Бот не смог удалить сообщение по бот стоп: %s. "
                "Убедитесь, что у бота есть право на удаление сообщений!",
                e,
            )
        raise ApplicationHandlerStop


def _is_bot_stop_enabled_db() -> bool:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT value FROM system_settings WHERE key = 'bot_stop_enabled'"
            )
            row = cur.fetchone()
            if not row or row[0] is None:
                return True  # По умолчанию команда разрешена
            return str(row[0]).strip().lower() in ("1", "true", "yes", "on")
    finally:
        conn.close()

def _set_bot_stop_enabled_db(enabled: bool):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO system_settings (key, value)
                VALUES ('bot_stop_enabled', %s)
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
                """,
                ("1" if enabled else "0",),
            )
        conn.commit()
    finally:
        conn.close()


async def handle_bot_stop_toggle_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    global _BOT_STOP_ENABLED_CACHE
    message = update.effective_message
    if not message or not message.from_user or not message.text:
        return False

    m = re.match(r"^([+-])\s*бот\s+стоп$", message.text.strip(), flags=re.IGNORECASE)
    if not m:
        return False

    if message.from_user.id != ADMIN_ID:
        return True

    sign = m.group(1)
    enabled = (sign == "+")
    await asyncio.to_thread(_set_bot_stop_enabled_db, enabled)
    _BOT_STOP_ENABLED_CACHE = enabled

    if enabled:
        await message.reply_text("<tg-emoji emoji-id='5294468883711830578'>🔥</tg-emoji><tg-emoji emoji-id='5292153715950661923'>🔥</tg-emoji> Команда <b>«бот стоп»</b> разрешена для всех", parse_mode=ParseMode.HTML)
    else:
        await message.reply_text("<tg-emoji emoji-id='5294403183597104813'>🔥</tg-emoji><tg-emoji emoji-id='5291919657412898545'>🔥</tg-emoji> Команда <b>«бот стоп»</b> запрещена для всех", parse_mode=ParseMode.HTML)
    return True



async def handle_bot_stop_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    global _BOT_STOP_CACHE
    message = update.effective_message
    if not message or not message.from_user or not message.text:
        return False

    text_clean = message.text.strip()
    m = re.match(r"^бот\s+стоп(?:\s+(.+))?$", text_clean, flags=re.IGNORECASE)
    if not m:
        return False
    global _BOT_STOP_ENABLED_CACHE
    if _BOT_STOP_ENABLED_CACHE is None:
        _BOT_STOP_ENABLED_CACHE = await asyncio.to_thread(_is_bot_stop_enabled_db)
    if not _BOT_STOP_ENABLED_CACHE and message.from_user.id != ADMIN_ID:
        await message.reply_text("🚫 Команда «бот стоп» сейчас отключена администратором.")
        return True

    raw_arg = m.group(1)
    target = await _resolve_target_user(message, raw_arg)
    if not target:
        await message.reply_text(
            "<tg-emoji emoji-id='5292005646953131289'>🔥</tg-emoji> Используй команду «бот стоп» реплаем или через @user",
            parse_mode=ParseMode.HTML,
        )
        return True

    blocker_id = message.from_user.id
    target_id, target_name, target_username = target
    if target_id == blocker_id:
        await message.reply_text("Нельзя использовать «бот стоп» на самого себя.")
        return True
    if target_id == context.bot.id:
        await message.reply_text("Нельзя использовать «бот стоп» на бота.")
        return True

    active = await asyncio.to_thread(_toggle_bot_stop_db, blocker_id, target_id)

    # Загружаем / обновляем кэш в памяти
    if _BOT_STOP_CACHE is None:
        _BOT_STOP_CACHE = await asyncio.to_thread(_load_bot_stop_cache_db)
    if active:
        _BOT_STOP_CACHE.setdefault(target_id, set()).add(blocker_id)
    else:
        blockers = _BOT_STOP_CACHE.get(target_id)
        if blockers:
            blockers.discard(blocker_id)
            if not blockers:
                _BOT_STOP_CACHE.pop(target_id, None)

    label = f"@{target_username}" if target_username else target_name
    safe_label = html.escape(str(label))
    if active:
        await message.reply_text(
            f"<tg-emoji emoji-id='5294184281998930812'>🔥</tg-emoji> Пользователь больше не может реплить или отмечать тебя",
            parse_mode=ParseMode.HTML,
        )
    else:
        await message.reply_text(
            f"<tg-emoji emoji-id='5294468883711830578'>🔥</tg-emoji><tg-emoji emoji-id='5292153715950661923'>🔥</tg-emoji> Пользователь снова может реплить и отмечать тебя",
            parse_mode=ParseMode.HTML,
        )
    return True
async def handle_account_profile_routing(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    message = update.effective_message
    if not message or not message.from_user or not message.text:
        return False

    text_clean = message.text.strip()
    m = re.match(r"^(?:/account|/profile|аккаунт|профиль)(?:\s+(.+))?$", text_clean, flags=re.IGNORECASE)
    if not m:
        return False

    raw_arg = m.group(1)
    is_private_chat = message.chat.type == "private"
    viewer = message.from_user
    viewer_id = viewer.id

    has_target = bool(raw_arg) or bool(message.reply_to_message)

    # 🛑 В ЛС запрещён просмотр чужих аккаунтов (по @USER или реплаю)
    if is_private_chat and has_target:
        await message.reply_text("❌ В личных сообщениях можно смотреть только свой аккаунт.")
        return True

    target_id = viewer_id
    if has_target:
        target = await _resolve_target_user(message, raw_arg)
        if not target:
            await message.reply_text(
                "Не удалось найти пользователя. Укажите @username или ответьте реплаем."
            )
            return True
        target_id = target[0]

    # Проверка прав доступа (приватность)
    if target_id != viewer_id:
        allowed = await asyncio.to_thread(can_view_account, target_id, viewer_id)
        if not allowed:
            await message.reply_text("🔒 Этот пользователь скрыл свой аккаунт.")
            return True

    # Сохраняем целевого пользователя для функции показа профиля
    context.user_data["target_profile_user_id"] = target_id
    context.args = [str(target_id)]

    # Вызываем твою существующую функцию отображения профиля
    if "show_user_profile" in globals():
        await globals()["show_user_profile"](update, context)
    elif "moba_profile_command" in globals():
        await globals()["moba_profile_command"](update, context)
    elif "profile" in globals():
        await globals()["profile"](update, context)
    else:
        # Резервный вызов через команду аккаунт
        user_data = await asyncio.to_thread(get_moba_user, target_id)
        if not user_data:
            await message.reply_text("❌ Пользователь не найден в базе бота.")
            return True
        # Если есть функция построения профиля - вызываем её
        await message.reply_text(
            f"👤 <b>Профиль пользователя:</b> ID <code>{target_id}</code>",
            parse_mode=ParseMode.HTML,
        )
    return True

def _get_poll_config():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute( "SELECT is_registration_open, is_voting_open, poll_number "
                "FROM poll_status WHERE id = 1")
            return cur.fetchone()
    finally:
        conn.close()


def _update_poll_config(reg=None, vote=None):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            if reg is not None:
                cur.execute("UPDATE poll_status SET is_registration_open = %s WHERE id = 1", (reg,))
            if vote is not None:
                cur.execute("UPDATE poll_status SET is_voting_open = %s WHERE id = 1", (vote,))
        conn.commit()
    finally:
        conn.close()


def _start_new_poll_db() -> int:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE poll_status
                SET is_registration_open = TRUE,
                    is_voting_open = FALSE,
                    poll_number = poll_number + 1
                WHERE id = 1
                RETURNING poll_number
            """)
            poll_num = int(cur.fetchone()[0])
            cur.execute("DELETE FROM poll_participants")
            cur.execute("DELETE FROM poll_votes")
        conn.commit()
        return poll_num
    finally:
        conn.close()


def _toggle_participant(user_id, name, username):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO poll_participants (user_id, full_name, username)
                VALUES (%s, %s, %s)
                ON CONFLICT (user_id) DO NOTHING
                """,
                (user_id, name, username),
            )
            added = cur.rowcount > 0
        conn.commit()
        return added  # True — только что зарегистрировался, False — уже был в списке
    finally:
        conn.close()



def _get_participants():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT user_id, full_name, username FROM poll_participants ORDER BY full_name")
            return cur.fetchall()
    finally:
        conn.close()


async def poll_setup_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id != ADMIN_ID:
        return
    cfg = await asyncio.to_thread(_get_poll_config)
    if cfg and (cfg[0] or cfg[1]):
        is_reg, is_vote, poll_num = cfg
        stage = "идёт регистрация" if is_reg else "идёт голосование"
        await update.effective_message.reply_text(f"⚠️ Нельзя начать новое голосование: сейчас активно <b>голосование #{poll_num}</b> ({stage}).\n"
            f"Сначала завершите его командой /poll_close.",
            parse_mode=ParseMode.HTML )
        return
    poll_num = await asyncio.to_thread(_start_new_poll_db)
    thread_id = getattr(update.effective_message, "message_thread_id", None)
    rich_html = ("<tg-emoji emoji-id='5283209111549293224'>🔥</tg-emoji>"
    "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                  
   "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                  
    "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5285493956841352582'>🔥</tg-emoji>"
   f"\n<b>Новогоднее голосование! <tg-emoji emoji-id='5373322520466317639'>🔥</tg-emoji></b>"
        "<blockquote>Чтобы участвовать в голосовании регистрируйся по кнопке ниже <tg-emoji emoji-id='5283159938468721240'>🔥</tg-emoji></blockquote>"
        "<b>Голосование начнется 24 декабря! </b>"
        "<tg-button-row>"
        '<tg-button type="callback_data" data="poll_reg" style="success">Зарегистрироваться</tg-button>'
        "</tg-button-row>" 
        "<tg-button-row>"
        '<tg-button type="callback_data" data="poll_list">Участники</tg-button>'
        "</tg-button-row>"  )
    await send_rich_message( bot_token=context.bot.token,  chat_id=update.effective_chat.id,  html_content=rich_html,  message_thread_id=thread_id, )


async def poll_close_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id != ADMIN_ID:
        return
    cfg = await asyncio.to_thread(_get_poll_config)
    if not cfg or (not cfg[0] and not cfg[1]):
        await update.effective_message.reply_text("Сейчас нет активного голосования.")
        return
    poll_num = cfg[2]
    await asyncio.to_thread(_update_poll_config, False, False)
    await update.effective_message.reply_text(f"🏁 Голосование <b>#{poll_num}</b> завершено!\n"
        f"Теперь можно посмотреть итоги (/poll_results) или начать новое (/poll_setup).",
        parse_mode=ParseMode.HTML)


async def poll_open_voting_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id != ADMIN_ID:
        return
    cfg = await asyncio.to_thread(_get_poll_config)
    if not cfg or (not cfg[0] and not cfg[1]):
        await update.effective_message.reply_text("Сначала запустите голосование командой /poll_setup." )
        return
    poll_num = cfg[2]
    await asyncio.to_thread(_update_poll_config, None, True)
    thread_id = getattr(update.effective_message, "message_thread_id", None)

    reg_note = (" Регистрация при этом продолжается — можно записываться и сразу голосовать!"
        if cfg[0]
        else " Регистрация закрыта." )
    group_html = ("<tg-emoji emoji-id='5283209111549293224'>🔥</tg-emoji>"
    "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                  
   "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                  
    "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5285493956841352582'>🔥</tg-emoji>"
                  
        f"<blockquote>Теперь каждый может выбрать лучших в каждой номинации "
        f"(от 1 до 3 человек). Голосование проходит анонимно в ЛС бота.{reg_note}</blockquote>"
        "<tg-button-row>"
        f'<tg-button type="url" url="https://t.me/{context.bot.username}?start=vote">'
        "🗳 Перейти к голосованию</tg-button>"
        "</tg-button-row>")

    
    await send_rich_message(  bot_token=context.bot.token, chat_id=update.effective_chat.id, html_content=group_html, message_thread_id=thread_id,)
    participants = await asyncio.to_thread(_get_participants)
    dm_html = ("<tg-emoji emoji-id='5283209111549293224'>🔥</tg-emoji>"
    "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                  
   "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                  
    "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
   "<tg-emoji emoji-id='5285493956841352582'>🔥</tg-emoji><br>"
    "<b>Голосование началось</b><tg-emoji emoji-id='5373322520466317639'>🔥</tg-emoji>"
    

        "<blockquote>Выберите от 1 до 3 человек в каждой номинации. "
        "Голосовать и менять свои голоса можно до окончания регистрации</blockquote>"
         "<b>Регистрация будет закрыта 30 декабря!</b>"

        "<tg-button-row>"
        '<tg-button type="callback_data" data="v_start_new" style="success">'
        "Голосовать<tg-emoji emoji-id='5373322520466317639'>🔥</tg-emoji></tg-button>"
        "</tg-button-row>")

    sent_ok = 0
    failed = []
    for p_id, full_name, username in participants:
        sent = await send_rich_message(
            bot_token=context.bot.token,
            chat_id=p_id,
            html_content=dm_html,
        )
        if sent:
            sent_ok += 1
        else:
            label = f"{full_name} (@{username})" if username else str(full_name)
            failed.append(html.escape(label))
        await asyncio.sleep(0.05)

    report_html = (
        "<b>📬 Уведомления участникам</b>"
        f"<blockquote>Отправлено в ЛС: <b>{sent_ok} из {len(participants)}</b></blockquote>"
    )
    if failed:
        report_html += (
            "<blockquote>Не удалось отправить (нужно нажать /start в ЛС бота):<br>"
            f"{'<br>'.join(failed)}</blockquote>"
        )

    await send_rich_message(
        bot_token=context.bot.token,
        chat_id=update.effective_chat.id,
        html_content=report_html,
        message_thread_id=thread_id,
    )
async def poll_close_reg_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id != ADMIN_ID:
        return

    cfg = await asyncio.to_thread(_get_poll_config)
    if not cfg or not cfg[0]:
        await update.effective_message.reply_text("Регистрация сейчас не открыта.")
        return

    poll_num = cfg[2]
    # Закрываем только регистрацию, voting оставляем без изменений
    await asyncio.to_thread(_update_poll_config, False, None)

    vote_note = (
        "Голосование продолжается — можно голосовать и менять голоса."
        if cfg[1]
        else "Голосование ещё не запущено (/poll_start_voting)."
    )
    await update.effective_message.reply_text(
        f"🔒 Регистрация в голосовании <b>#{poll_num}</b> закрыта.\n{vote_note}",
        parse_mode=ParseMode.HTML,
    )


def _get_user_votes_by_nomination(user_id: int) -> dict[int, list[str]]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute( """
                SELECT v.nomination_id, p.full_name
                FROM poll_votes v
                JOIN poll_participants p ON v.candidate_id = p.user_id
                WHERE v.voter_id = %s
                ORDER BY v.nomination_id ASC, p.full_name ASC
                """, (user_id,), )
            rows = cur.fetchall()
    finally:
        conn.close()
    grouped: dict[int, list[str]] = {}
    for nom_id, full_name in rows:
        grouped.setdefault(int(nom_id), []).append(str(full_name))
    return grouped


async def poll_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.data:
        return

    data = query.data
    user_id = query.from_user.id

    if data == "poll_reg":
        cfg = await asyncio.to_thread(_get_poll_config)
        if not cfg or not cfg[0]:
            await query.answer("Регистрация уже закрыта!", show_alert=True)
            return

        display_name = query.from_user.first_name or query.from_user.username or "Участник"
        added = await asyncio.to_thread(
            _toggle_participant,
            user_id,
            display_name,
            query.from_user.username,
        )
        pts = await asyncio.to_thread(_get_participants)
        count = len(pts)

        if added:
            # Лог в специальную группу (только при первой регистрации)
            log_name = html.escape(str(display_name))
            log_user = (
                f"@{html.escape(str(query.from_user.username))}"
                if query.from_user.username
                else f"id: <code>{user_id}</code>"
            )
            log_html = (
                "<b>🗳 Лог голосования</b>"
                "<blockquote>"
                f"Зарегистрировался на голосование: <b>{log_name}</b> ({log_user})<br>"
                f"Всего участников: <b>{count}</b>"
                "</blockquote>"
            )
            await send_rich_message(
                bot_token=context.bot.token,
                chat_id=NOTIFY_LOG_CHAT_ID,
                message_thread_id=NOTIFY_LOG_THREAD_ID,
                html_content=log_html,
            )

            dm_reg_html = (
                "<tg-emoji emoji-id='5283209111549293224'>🔥</tg-emoji>"
                "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
                "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
                "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
                "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
                "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
                "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
                "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
                "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
                "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
                "<tg-emoji emoji-id='5285493956841352582'>🔥</tg-emoji><br>"
                "<b>Вы зарегистрировались на новогоднюю номинацию!</b>"
                "<blockquote>"
                "24 декабря • начало голосования!<br>"
                "30 декабря • конец регистрации! Закрепление голосов<br>"
                "31 декабря • конец и результаты голосования!"
                "</blockquote>"
                "<tg-button-row>"
                '<tg-button type="callback_data" data="poll_list">Участники</tg-button>'
                "</tg-button-row>"
            )
            sent_dm = await send_rich_message(
                bot_token=context.bot.token,
                chat_id=user_id,
                html_content=dm_reg_html,
            )
            if sent_dm:
                msg = "Вы успешно зарегистрировались на голосование!"
            else:
                msg = (
                    "Вы зарегистрировались!\n"
                    "Чтобы получать уведомления в ЛС, откройте бота и нажмите /start"
                )
        else:
            msg = "Вы уже зарегистрированы в голосовании!"

        await query.answer(msg, show_alert=True)
        return


    if data == "poll_list":
        pts = await asyncio.to_thread(_get_participants)
        if not pts:
            await query.answer("Список участников пока пуст.", show_alert=True)
            return
        if user_id not in {p[0] for p in pts}:
            await query.answer(
                "Чтобы посмотреть список участников, сначала зарегистрируйтесь!",
                show_alert=True,
            )
            return

        lines = []
        for _, full_name, username in pts:
            safe_name = html.escape(str(full_name))
            if username:
                lines.append(f"• {safe_name} (@{html.escape(str(username))})")
            else:
                lines.append(f"• {safe_name}")

        rich_text = (
           "<tg-emoji emoji-id='5283209111549293224'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                  
           "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                  
           "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5285493956841352582'>🔥</tg-emoji><br>"
            
            f"<tg-emoji emoji-id='5373322520466317639'>🔥</tg-emoji><b>Список участников ({len(pts)}):</b>"
            f"<blockquote>{'<br>'.join(lines)}</blockquote>"
        )
        sent = await send_rich_message(
            bot_token=context.bot.token,
            chat_id=user_id,
            html_content=rich_text,
        )
        if sent:
            is_private = (
                query.message
                and query.message.chat.type == "private"
            )
            if is_private:
                await query.answer()
            else:
                await query.answer(
                    "Список участников отправлен вам в ЛС!",
                    show_alert=True,
                )
        else:
            await query.answer(
                "Не могу отправить список в ЛС. Откройте бота и нажмите /start.",
                show_alert=True,
            )
        return


    # Проверка, что голосование активно для всех действий v_*
    if (
        data in ("v_start_new", "v_change_votes")
        or data.startswith("v_sel:")
        or data.startswith("v_step:")
        or data == "v_finish"
    ):
        cfg = await asyncio.to_thread(_get_poll_config)
        if not cfg or not cfg[1]:
            await query.answer("Голосование уже завершено!", show_alert=True)
            return


    # Открытие нового сообщения с голосованием (сохраняет предыдущее сообщение)
    if data == "v_start_new":
        await query.answer()
        await _show_nomination_step(query, context, 1, send_new=True)
        return
    if data == "v_change_votes":
        await query.answer()
        if query.message:
            try:
                await context.bot.delete_message(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id,
                )
            except Exception:
                logger.exception("Не удалось удалить сообщение при смене голосов")
        await _show_nomination_step(query, context, 1, send_new=True)
        return

    # Логика голосования в ЛС
    if data.startswith("v_sel:"):
        _, nom_id_str, cand_id_str = data.split(":")
        nom_id, cand_id = int(nom_id_str), int(cand_id_str)
        if cand_id == user_id:
            await query.answer("За себя голосовать нельзя!", show_alert=True)
            return

        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT candidate_id FROM poll_votes WHERE voter_id = %s AND nomination_id = %s",
                    (user_id, nom_id),
                )
                selected = [r[0] for r in cur.fetchall()]

                if cand_id in selected:
                    cur.execute(
                        "DELETE FROM poll_votes WHERE voter_id = %s AND nomination_id = %s AND candidate_id = %s",
                        (user_id, nom_id, cand_id),
                    )
                    answer_text = "Голос убран"
                else:
                    if len(selected) >= 3:
                        await query.answer(
                            "Максимум 3 человека в одной номинации!",
                            show_alert=True,
                        )
                        return
                    cur.execute(
                        "INSERT INTO poll_votes (voter_id, nomination_id, candidate_id) VALUES (%s, %s, %s)",
                        (user_id, nom_id, cand_id),
                    )
                    answer_text = "Выбрано!"
            conn.commit()
        finally:
            conn.close()

        await query.answer(answer_text)
        await _show_nomination_step(query, context, nom_id)
        return

    if data.startswith("v_step:"):
        nom_id = int(data.split(":")[1])
        await query.answer()
        await _show_nomination_step(query, context, nom_id)
        return

    if data == "v_finish":
        votes_by_nom = await asyncio.to_thread(_get_user_votes_by_nomination, user_id)
        summary_lines = []
        for nid, nom_name in POLL_NOMINATIONS.items():
            chosen = votes_by_nom.get(nid, [])
            if chosen:
                chosen_text = ", ".join(html.escape(name) for name in chosen)
            else:
                chosen_text = "<i>не выбрано</i>"
            # nom_name не экранируем, чтобы срабатывал <tg-emoji>
            summary_lines.append(
                f"<b>{nid}. {nom_name}</b> — {chosen_text}"
            )

        finish_html = (
           "<tg-emoji emoji-id='5283209111549293224'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                  
           "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                  
           "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5285493956841352582'>🔥</tg-emoji><br>"
            
            "<b> Спасибо! Твои голоса учтены!</b>"
            f"<blockquote>{'<br>'.join(summary_lines)}</blockquote>"
            "<tg-button-row>"
            '<tg-button type="callback_data" data="v_change_votes" style="primary">'
            " Поменять голоса</tg-button>"
            "</tg-button-row>"
        )
        await query.answer("Голоса приняты!")
        if query.message:
            await edit_rich_message(
                bot_token=context.bot.token,
                chat_id=query.message.chat_id,
                message_id=query.message.message_id,
                html_content=finish_html,
            )
        return


async def _show_nomination_step(query, context, nom_id, send_new: bool = False):
    user_id = query.from_user.id
    # Не экранируем POLL_NOMINATIONS, чтобы рендерились <tg-emoji>
    nom_name = POLL_NOMINATIONS.get(nom_id, "Голосование")
    pts = await asyncio.to_thread(_get_participants)
    pts = [p for p in pts if p[0] != user_id]

    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT candidate_id FROM poll_votes WHERE voter_id = %s AND nomination_id = %s",
                (user_id, nom_id),
            )
            voted_ids = {r[0] for r in cur.fetchall()}
    finally:
        conn.close()

    header_html = (
           "<tg-emoji emoji-id='5283209111549293224'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                  
           "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5285072418686150966'>🔥</tg-emoji>"
                  
           "<tg-emoji emoji-id='5282861348047334186'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283248212931554495'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5283096162499342388'>🔥</tg-emoji>"
           "<tg-emoji emoji-id='5285493956841352582'>🔥</tg-emoji><br>"
        
        f"<b>{nom_name} {nom_id}/{len(POLL_NOMINATIONS)}</b>"
        f"<blockquote>Выберите от 1 до 3 человек</blockquote>"
    )

    btn_rows = ""
    current_row = []
    for p_id, p_name, _ in pts:
        safe_name = html.escape(str(p_name))
        style_attr = ' style="success"' if p_id in voted_ids else ""
        current_row.append(
            f'<tg-button type="callback_data" data="v_sel:{nom_id}:{p_id}"{style_attr}>'
            f"{safe_name}</tg-button>"
        )
        if len(current_row) == 2:
            btn_rows += f"<tg-button-row>{''.join(current_row)}</tg-button-row>"
            current_row = []
    if current_row:
        btn_rows += f"<tg-button-row>{''.join(current_row)}</tg-button-row>"

    nav_btns = []
    if nom_id > 1:
        nav_btns.append(
            f'<tg-button type="callback_data" data="v_step:{nom_id - 1}">< Назад</tg-button>'
        )
    if nom_id < len(POLL_NOMINATIONS):
        nav_btns.append(
            f'<tg-button type="callback_data" data="v_step:{nom_id + 1}" style="primary">Далее ></tg-button>'
        )
    else:
        nav_btns.append(
            '<tg-button type="callback_data" data="v_finish" style="success">  Завершить</tg-button>'
        )



    
    btn_rows += f"<tg-button-row>{''.join(nav_btns)}</tg-button-row>"

    full_html = header_html + btn_rows
    if send_new:
        await send_rich_message(
            bot_token=context.bot.token,
            chat_id=user_id,
            html_content=full_html,
        )
    elif query.message:
        await edit_rich_message(
            bot_token=context.bot.token,
            chat_id=query.message.chat_id,
            message_id=query.message.message_id,
            html_content=full_html,
        )

async def poll_results_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID: return
    conn = get_db_connection(); cur = conn.cursor()
    results = []
    for nid, name in POLL_NOMINATIONS.items():
        cur.execute("""SELECT p.full_name, COUNT(v.candidate_id) as votes
            FROM poll_votes v
            JOIN poll_participants p ON v.candidate_id = p.user_id
            WHERE v.nomination_id = %s
            GROUP BY p.full_name
            ORDER BY votes DESC LIMIT 1""", (nid,))
        row = cur.fetchone()
        winner = f"🏆 <b>{row[0]}</b> ({row[1]} гол.)" if row else "<i>нет голосов</i>"
        results.append(f"<b>{nid}. {name}</b>\n└ {winner}")
    conn.close()
    await send_rich_message(context.bot.token, update.effective_chat.id, "<b>📊 Итоги голосования:</b>\n\n" + "\n\n".join(results))


def init_scheduled_broadcast_tables():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""CREATE TABLE IF NOT EXISTS admin_scheduled_broadcasts (
                    id SERIAL PRIMARY KEY,
                    created_by BIGINT NOT NULL,
                    target_chat_id TEXT NOT NULL,
                    target_chat_title TEXT,
                    thread_id INTEGER,
                    html_content TEXT NOT NULL,
                    interval_minutes INTEGER NOT NULL,
                    max_sends INTEGER,
                    sent_count INTEGER NOT NULL DEFAULT 0,
                    is_active BOOLEAN NOT NULL DEFAULT TRUE,
                    next_run_at TIMESTAMPTZ NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    last_error TEXT)""")
        conn.commit()
    finally:
        conn.close()


def _cast_broadcast_chat_id(target_chat_id: str | int) -> int | str:
    val = str(target_chat_id).strip()
    if re.fullmatch(r"-?\d+", val):
        return int(val)
    return val


def _format_broadcast_schedule(interval_minutes: int, max_sends: int | None) -> str:
    if max_sends is None and interval_minutes in BROADCAST_PRESET_INTERVALS:
        return f"{BROADCAST_PRESET_INTERVALS[interval_minutes]} (до остановки)"
    if max_sends is None:
        return f"каждые {interval_minutes} мин (до остановки)"
    return f"{max_sends} раз(а), интервал {interval_minutes} мин"


def _render_telegram_entities_rich_html(raw_text: str, entities) -> str:
    if not raw_text:
        return ""
    utf16 = raw_text.encode("utf-16-le")
    total_units = len(utf16) // 2
    if not entities:
        return html.escape(raw_text, quote=False)
    block_types = {"blockquote", "expandable_blockquote", "pre"}
    events = []
    for idx, ent in enumerate(entities):
        start = max(0, min(ent.offset, total_units))
        end = max(start, min(ent.offset + ent.length, total_units))
        if start == end:
            continue
        etype = ent.type
        open_tag = None
        close_tag = None
        if etype == "bold":
            open_tag, close_tag = "<b>", "</b>"
        elif etype == "italic":
            open_tag, close_tag = "<i>", "</i>"
        elif etype == "underline":
            open_tag, close_tag = "<u>", "</u>"
        elif etype == "strikethrough":
            open_tag, close_tag = "<s>", "</s>"
        elif etype == "spoiler":
            open_tag, close_tag = "<tg-spoiler>", "</tg-spoiler>"
        elif etype == "code":
            open_tag, close_tag = "<code>", "</code>"
        elif etype == "pre":
            lang = getattr(ent, "language", None)
            if lang:
                open_tag = f'<pre><code class="language-{html.escape(lang, quote=True)}">'
                close_tag = "</code></pre>"
            else:
                open_tag, close_tag = "<pre>", "</pre>"
        elif etype == "text_link" and getattr(ent, "url", None):
            open_tag = f'<a href="{html.escape(ent.url, quote=True)}">'
            close_tag = "</a>"
        elif etype == "text_mention" and getattr(ent, "user", None):
            open_tag = f'<a href="tg://user?id={ent.user.id}">'
            close_tag = "</a>"
        elif etype == "blockquote":
            open_tag, close_tag = "<blockquote>", "</blockquote>"
        elif etype == "expandable_blockquote":
            open_tag, close_tag = "<blockquote expandable>", "</blockquote>"
        elif etype == "custom_emoji" and getattr(ent, "custom_emoji_id", None):
            safe_id = html.escape(str(ent.custom_emoji_id), quote=True)
            open_tag, close_tag = f'<tg-emoji emoji-id="{safe_id}">', "</tg-emoji>"
        if open_tag and close_tag:
            length = end - start
            prio = 0 if etype in block_types else 1
            events.append((start, 1, prio, -length, idx, open_tag))
            events.append((end, 0, -prio, length, -idx, close_tag))
    events.sort(key=lambda item: (item[0], item[1], item[2], item[3], item[4]))
    parts = []
    pos = 0
    for boundary, _, _, _, _, tag in events:
        if boundary > pos:
            chunk = utf16[pos * 2 : boundary * 2].decode("utf-16-le")
            parts.append(html.escape(chunk, quote=False))
            pos = boundary
        parts.append(tag)
    if pos < total_units:
        tail = utf16[pos * 2 :].decode("utf-16-le")
        parts.append(html.escape(tail, quote=False))
    return "".join(parts)


def _extract_broadcast_rich_html(message) -> str:
    raw_text = message.text or ""
    html_text = _render_telegram_entities_rich_html(raw_text, message.entities)
    html_text = re.sub(  r"&lt;(/?tg-button(?:-row)?(?:\s+(?:(?!&lt;|&gt;).)*?)?)&gt;", r"<\1>",  html_text, flags=re.IGNORECASE | re.DOTALL,   )
    html_text = re.sub( r"[ \t]*\n[ \t]*(?=(?:</?tg-button(?:-row)?\b|</?blockquote\b))", "",  html_text,  flags=re.IGNORECASE, )
    html_text = re.sub( r"(</(?:blockquote|tg-button-row|tg-button)>|<tg-button-row\b[^>]*>)[ \t]*\n[ \t]*", r"\1", html_text,flags=re.IGNORECASE )
    return html_text.replace("\n", "<br>")


def _parse_target_chat_link(text: str) -> tuple[int | str | None, int | None, str | None]:
    raw = text.strip().split()[0]
    raw = raw.split("?", 1)[0].split("#", 1)[0].rstrip("/")
    if re.search(r"(?:^|/)joinchat/|t\.me/\+", raw, re.IGNORECASE):
        return ( None, None,
            "Инвайт-ссылка (<code>t.me/+...</code>) не подходит для Bot API. "
            "Пришли <code>@username</code>, ссылку <code>https://t.me/username</code>, "
            "ссылку на тему <code>https://t.me/c/.../...</code> или числовой ID чата (<code>-100...</code>).", )
    m_private_topic = re.match(r"^(?:https?://)?t\.me/c/(\d+)/(\d+)$", raw, re.IGNORECASE)
    if m_private_topic:
        return int(f"-100{m_private_topic.group(1)}"), int(m_private_topic.group(2)), None
    m_private = re.match(r"^(?:https?://)?t\.me/c/(\d+)$", raw, re.IGNORECASE)
    if m_private:
        return int(f"-100{m_private.group(1)}"), None, None
    m_public_topic = re.match(r"^(?:https?://)?t\.me/([A-Za-z0-9_]{4,})/(\d+)$", raw, re.IGNORECASE)
    if m_public_topic:
        return f"@{m_public_topic.group(1)}", int(m_public_topic.group(2)), None
    m_public = re.match(r"^(?:https?://)?t\.me/([A-Za-z0-9_]{4,})$", raw, re.IGNORECASE)
    if m_public:
        return f"@{m_public.group(1)}", None, None
    m_username = re.match(r"^@([A-Za-z0-9_]{4,})$", raw)
    if m_username:
        return f"@{m_username.group(1)}", None, None
    m_id = re.match(r"^(-?\d+)(?:/(\d+))?$", raw)
    if m_id:
        thread_id = int(m_id.group(2)) if m_id.group(2) else None
        return int(m_id.group(1)), thread_id, None
    return (None, None, "Не смог распознать ссылку. Пришли <code>@username</code>, "
        "<code>https://t.me/username</code>, <code>https://t.me/c/ID/тема</code> "
        "или числовой ID чата (<code>-100...</code>)." )


def _create_scheduled_broadcast_db( created_by: int,  target_chat_id: int | str, target_chat_title: str,thread_id: int | None, html_content: str, interval_minutes: int,  max_sends: int | None) -> int:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute( """
                INSERT INTO admin_scheduled_broadcasts (
                    created_by, target_chat_id, target_chat_title, thread_id,
                    html_content, interval_minutes, max_sends, next_run_at )
                VALUES (%s, %s, %s, %s,
                    %s, %s, %s, NOW() + make_interval(mins => %s))
                RETURNING id
                """,(created_by,
                    str(target_chat_id),
                    target_chat_title,
                    thread_id,
                    html_content,
                    interval_minutes,
                    max_sends,
                    interval_minutes, ), )
            bid = int(cur.fetchone()[0])
        conn.commit()
        return bid
    finally:
        conn.close()


def _finish_broadcast_send_db(bid: int, ok: bool, error_text: str | None = None) -> tuple[int, int | None, bool]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            if ok:
                cur.execute(
                    """
                    UPDATE admin_scheduled_broadcasts
                    SET
                        sent_count = sent_count + 1,
                        last_error = NULL,
                        is_active = CASE
                            WHEN max_sends IS NOT NULL AND sent_count + 1 >= max_sends THEN FALSE
                            ELSE is_active
                        END
                    WHERE id = %s
                    RETURNING sent_count, max_sends, is_active
                    """,
                    (bid,),
                )
            else:
                cur.execute(
                    """
                    UPDATE admin_scheduled_broadcasts
                    SET last_error = %s
                    WHERE id = %s
                    RETURNING sent_count, max_sends, is_active
                    """,
                    (error_text, bid),
                )
            row = cur.fetchone()
        conn.commit()
        if not row:
            return 0, None, False
        return int(row[0]), (int(row[1]) if row[1] is not None else None), bool(row[2])
    finally:
        conn.close()


def _claim_due_broadcasts_db() -> list[dict]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                WITH due AS (
                    SELECT id
                    FROM admin_scheduled_broadcasts
                    WHERE is_active = TRUE AND next_run_at <= NOW()
                    ORDER BY id ASC
                    LIMIT 10
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE admin_scheduled_broadcasts AS b
                SET next_run_at = NOW() + make_interval(mins => b.interval_minutes)
                FROM due
                WHERE b.id = due.id
                RETURNING b.id, b.target_chat_id, b.thread_id, b.html_content
                """
            )
            rows = cur.fetchall()
        conn.commit()
    finally:
        conn.close()

    return [
        {
            "id": int(r[0]),
            "target_chat_id": r[1],
            "thread_id": r[2],
            "html_content": r[3],
        }
        for r in rows
    ]


def _stop_scheduled_broadcast_db(bid: int) -> dict | None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE admin_scheduled_broadcasts
                SET is_active = FALSE
                WHERE id = %s AND is_active = TRUE
                RETURNING id, target_chat_title, sent_count
                """,
                (bid,),
            )
            row = cur.fetchone()
        conn.commit()
    finally:
        conn.close()
    if not row:
        return None
    return {"id": int(row[0]), "title": row[1] or "", "sent_count": int(row[2])}


def _list_active_broadcasts_db() -> list[dict]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, target_chat_title, target_chat_id, thread_id,
                       interval_minutes, max_sends, sent_count, next_run_at, last_error
                FROM admin_scheduled_broadcasts
                WHERE is_active = TRUE
                ORDER BY id ASC
                """
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    return [
        {
            "id": int(r[0]),
            "title": r[1] or str(r[2]),
            "chat_id": r[2],
            "thread_id": r[3],
            "interval_minutes": int(r[4]),
            "max_sends": (int(r[5]) if r[5] is not None else None),
            "sent_count": int(r[6]),
            "next_run_at": r[7],
            "last_error": r[8],
        }
        for r in rows
    ]


async def scheduled_broadcast_tick(context: ContextTypes.DEFAULT_TYPE):
    due_rows = await asyncio.to_thread(_claim_due_broadcasts_db)
    for row in due_rows:
        chat_id = _cast_broadcast_chat_id(row["target_chat_id"])
        sent = await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat_id,
            html_content=row["html_content"],
            message_thread_id=row["thread_id"],
        )
        if sent:
            await asyncio.to_thread(_finish_broadcast_send_db, row["id"], True, None)
        else:
            logger.warning("Рассылка #%s: ошибка отправки в чат %s", row["id"], chat_id)
            await asyncio.to_thread(
                _finish_broadcast_send_db,
                row["id"],
                False,
                "sendRichMessage вернул None (проверь логи)",
            )


def _interval_menu_rich_html() -> str:
    return (
        "<b>⏱ Как часто рассылать сообщение?</b>"
        "<blockquote>Выбери готовый интервал или нажми <b>Свой интервал</b> "
        "(формат <code>количество/минуты</code>, например <code>1/15</code>).</blockquote>"
        "<tg-button-row>"
        '<tg-button type="callback_data" data="ebc:iv:60">Раз в 1 час</tg-button>'
        '<tg-button type="callback_data" data="ebc:iv:120">Раз в 2 часа</tg-button>'
        "</tg-button-row>"
        "<tg-button-row>"
        '<tg-button type="callback_data" data="ebc:iv:240">Раз в 4 часа</tg-button>'
        '<tg-button type="callback_data" data="ebc:iv:720">Раз в 12 часов</tg-button>'
        "</tg-button-row>"
        "<tg-button-row>"
        '<tg-button type="callback_data" data="ebc:iv:custom" style="primary">✍️ Свой интервал</tg-button>'
        '<tg-button type="callback_data" data="ebc:cancel" style="danger">❌ Отмена</tg-button>'
        "</tg-button-row>" )


async def handle_admin_broadcast_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    message = update.effective_message
    user = update.effective_user
    chat = update.effective_chat
    if not message or not message.text or not user or not chat:
        return False
    if user.id != ADMIN_ID:
        return False
    text = message.text.strip()
    text_lower = text.lower()
    thread_id = getattr(message, "message_thread_id", None)
    stop_match = re.match(r"^е\.стопрассылка(?:\s+#?(\d+))?$", text_lower)
    if stop_match:
        bid_str = stop_match.group(1)
        if not bid_str:
            await message.reply_text(   "Укажи ID рассылки: <code>е.стопрассылка 1</code>",   parse_mode=ParseMode.HTML, )
            return True
        stopped = await asyncio.to_thread(_stop_scheduled_broadcast_db, int(bid_str))
        if stopped:
            await message.reply_text(  f"🛑 Рассылка <b>#{stopped['id']}</b> ({html.escape(stopped['title'])}) остановлена.\n"
                f"Всего отправлено: <b>{stopped['sent_count']}</b>", parse_mode=ParseMode.HTML, )
        else:
            await message.reply_text(  f"Активная рассылка <b>#{bid_str}</b> не найдена.", parse_mode=ParseMode.HTML  )
        return True
    if text_lower == "е.рассылки":
        rows = await asyncio.to_thread(_list_active_broadcasts_db)
        if not rows:
            await message.reply_text("Активных рассылок сейчас нет.")
            return True
        lines = []
        for r in rows:
            sched = _format_broadcast_schedule(r["interval_minutes"], r["max_sends"])
            topic_part = f", тема {r['thread_id']}" if r["thread_id"] else ""
            err_part = f" | ⚠️ есть ошибка" if r["last_error"] else ""
            lines.append(
                f"• <b>#{r['id']}</b> — {html.escape(r['title'])}{topic_part} | "
                f"{sched} | отпр.: {r['sent_count']}{err_part}"
            )
        lines.append("\nОстановить: <code>е.стопрассылка ID</code>")
        await message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)
        return True

    # Отмена мастера: "е.отмена"
    if text_lower == "е.отмена" and user.id in BROADCAST_WIZARD_STATE:
        BROADCAST_WIZARD_STATE.pop(user.id, None)
        await message.reply_text("Создание рассылки отменено.")
        return True

    # Шаг 1: запуск мастера "е.рассылка"
    if text_lower == "е.рассылка":
        BROADCAST_WIZARD_STATE[user.id] = {
            "step": "await_text",
            "wizard_chat_id": chat.id,
            "wizard_thread_id": thread_id,
        }
        await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat.id,
            message_thread_id=thread_id,
            reply_to_message_id=message.message_id,
            html_content=(
                "<b>📣 Новая рассылка</b>"
                "<blockquote>Отправь текст сообщения следующим сообщением.<br>"
                "Можно использовать премиум-эмодзи и цитаты Telegram, а также "
                "сырую Rich-разметку с кнопками <code>&lt;tg-button-row&gt;...&lt;/tg-button-row&gt;</code>.<br>"
                "Чтобы прервать — напиши <code>е.отмена</code>.</blockquote>"
            ),
        )
        return True

    state = BROADCAST_WIZARD_STATE.get(user.id)
    if not state:
        return False
    # Перехватываем сообщения только из того же чата/темы, где запущен мастер.
    if state.get("wizard_chat_id") != chat.id or state.get("wizard_thread_id") != thread_id:
        return False

    step = state.get("step")

    # Шаг 2: получение текста и отправка превью + Шаг 3: вопрос "Всё ли это?"
    if step == "await_text":
        rich_html = _extract_broadcast_rich_html(message)
        preview = await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat.id,
            message_thread_id=thread_id,
            html_content=rich_html,
        )
        if not preview:
            await message.reply_text(
                "⚠️ Telegram не принял разметку сообщения (проверь логи <code>sendRichMessage</code>). "
                "Исправь текст и отправь его снова, либо напиши <code>е.отмена</code>.",
                parse_mode=ParseMode.HTML,
            )
            return True

        state["html_content"] = rich_html
        state["step"] = "await_confirm_text"
        await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat.id,
            message_thread_id=thread_id,
            html_content=(
                "<b>📣 Предпросмотр выше — всё ли это?</b>"
                "<tg-button-row>"
                '<tg-button type="callback_data" data="ebc:confirm_yes" style="success">✅ Да</tg-button>'
                '<tg-button type="callback_data" data="ebc:confirm_no" style="danger">❌ Нет</tg-button>'
                "</tg-button-row>"
            ),
        )
        return True

    # Шаг 4 (ручной ввод): "1/15" — количество/интервал в минутах
    if step == "await_custom_interval":
        m = re.match(r"^(\d+)\s*/\s*(\d+)$", text)
        if not m:
            await message.reply_text(
                "Неверный формат. Напиши в виде <code>количество/минуты</code>, "
                "например <code>1/15</code> или <code>0/30</code> (0 = бесконечно).",
                parse_mode=ParseMode.HTML,
            )
            return True
        count = int(m.group(1))
        interval_min = int(m.group(2))
        if interval_min < 1 or interval_min > 10080:
            await message.reply_text("Интервал должен быть от 1 до 10080 минут (7 дней).")
            return True
        if count < 0 or count > 1000:
            await message.reply_text("Количество должно быть от 0 (бесконечно) до 1000.")
            return True

        state["interval_minutes"] = interval_min
        state["max_sends"] = None if count == 0 else count
        state["step"] = "await_chat"
        sched = _format_broadcast_schedule(state["interval_minutes"], state["max_sends"])
        await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat.id,
            message_thread_id=thread_id,
            html_content=(
                "<b>📍 Где рассылать?</b>"
                f"<blockquote>Расписание: <b>{html.escape(sched)}</b><br>"
                "Пришли ссылку на чат (<code>https://t.me/username</code>, <code>@username</code>, "
                "ссылку на тему <code>https://t.me/c/ID/тема</code>) или числовой ID чата (<code>-100...</code>).</blockquote>"
                "<tg-button-row>"
                '<tg-button type="callback_data" data="ebc:cancel" style="danger">❌ Отмена</tg-button>'
                "</tg-button-row>"
            ),
        )
        return True

    # Шаг 5: получение ссылки на чат и переход к Шагу 6 (итоговое подтверждение)
    if step == "await_chat":
        parsed_chat, parsed_thread, err = _parse_target_chat_link(text)
        if err:
            await message.reply_text(err, parse_mode=ParseMode.HTML)
            return True

        try:
            chat_obj = await context.bot.get_chat(parsed_chat)
            target_id = chat_obj.id
            target_title = chat_obj.title or chat_obj.username or str(chat_obj.id)
        except TelegramError as exc:
            await message.reply_text(
                f"⚠️ Не удалось получить доступ к чату: <code>{html.escape(str(exc))}</code>\n"
                "Убедись, что бот добавлен в этот чат, и пришли ссылку снова.",
                parse_mode=ParseMode.HTML,
            )
            return True

        state["target_chat_id"] = target_id
        state["target_chat_title"] = target_title
        state["target_thread_id"] = parsed_thread
        state["step"] = "await_launch"

        sched = _format_broadcast_schedule(state["interval_minutes"], state["max_sends"])
        topic_line = f"<br>Тема (thread_id): <b>{parsed_thread}</b>" if parsed_thread else ""
        await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat.id,
            message_thread_id=thread_id,
            html_content=(
                "<b>🚀 Проверь данные рассылки</b>"
                f"<blockquote>Чат: <b>{html.escape(target_title)}</b> (<code>{target_id}</code>)"
                f"{topic_line}<br>"
                f"Расписание: <b>{html.escape(sched)}</b><br>"
                "Первое сообщение отправится сразу после нажатия <b>Запустить</b>.</blockquote>"
                "<tg-button-row>"
                '<tg-button type="callback_data" data="ebc:launch" style="success">🚀 Запустить</tg-button>'
                '<tg-button type="callback_data" data="ebc:cancel" style="danger">❌ Отмена</tg-button>'
                "</tg-button-row>"
            ),
        )
        return True

    return False


async def admin_broadcast_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.message or not query.data:
        return
    if query.from_user.id != ADMIN_ID:
        await query.answer()
        return

    state = BROADCAST_WIZARD_STATE.get(query.from_user.id)
    action = query.data
    bot_token = context.bot.token
    chat_id = query.message.chat_id
    msg_id = query.message.message_id

    if action == "ebc:cancel":
        BROADCAST_WIZARD_STATE.pop(query.from_user.id, None)
        await query.answer("Отменено")
        await edit_rich_message(
            bot_token,
            chat_id,
            msg_id,
            "<b>📣 Рассылка отменена.</b>",
        )
        return

    if not state:
        await query.answer("Сессия создания рассылки устарела. Напиши е.рассылка.", show_alert=True)
        return

    if action == "ebc:confirm_no" and state.get("step") == "await_confirm_text":
        state["step"] = "await_text"
        state.pop("html_content", None)
        await query.answer("Ок, отправь заново")
        await edit_rich_message(
            bot_token,
            chat_id,
            msg_id,
            "<b>📣 Хорошо, отправь новый текст сообщения.</b>"
            "<blockquote>Чтобы прервать — напиши <code>е.отмена</code>.</blockquote>",
        )
        return

    if action == "ebc:confirm_yes" and state.get("step") == "await_confirm_text":
        state["step"] = "await_interval"
        await query.answer()
        await edit_rich_message(bot_token, chat_id, msg_id, _interval_menu_rich_html())
        return

    if action.startswith("ebc:iv:") and state.get("step") == "await_interval":
        val = action.split(":", 2)[2]
        if val == "custom":
            state["step"] = "await_custom_interval"
            await query.answer()
            await edit_rich_message(
                bot_token,
                chat_id,
                msg_id,
                "<b>✍️ Свой интервал</b>"
                "<blockquote>Напиши в формате <code>количество/интервал_в_минутах</code>.<br>"
                "Например: <code>1/15</code> — 1 раз с интервалом 15 минут; "
                "<code>5/60</code> — 5 раз по разу в час; "
                "<code>0/15</code> — каждые 15 минут до остановки.</blockquote>"
                "<tg-button-row>"
                '<tg-button type="callback_data" data="ebc:cancel" style="danger">❌ Отмена</tg-button>'
                "</tg-button-row>",
            )
            return

        interval_min = int(val)
        state["interval_minutes"] = interval_min
        state["max_sends"] = None
        state["step"] = "await_chat"
        sched = _format_broadcast_schedule(interval_min, None)
        await query.answer()
        await edit_rich_message(
            bot_token,
            chat_id,
            msg_id,
            "<b>📍 Где рассылать?</b>"
            f"<blockquote>Расписание: <b>{html.escape(sched)}</b><br>"
            "Пришли ссылку на чат (<code>https://t.me/username</code>, <code>@username</code>, "
            "ссылку на тему <code>https://t.me/c/ID/тема</code>) или числовой ID чата (<code>-100...</code>).</blockquote>"
            "<tg-button-row>"
            '<tg-button type="callback_data" data="ebc:cancel" style="danger">❌ Отмена</tg-button>'
            "</tg-button-row>",
        )
        return

    if action == "ebc:launch" and state.get("step") == "await_launch":
        BROADCAST_WIZARD_STATE.pop(query.from_user.id, None)
        bid = await asyncio.to_thread(
            _create_scheduled_broadcast_db,
            query.from_user.id,
            state["target_chat_id"],
            state["target_chat_title"],
            state.get("target_thread_id"),
            state["html_content"],
            state["interval_minutes"],
            state.get("max_sends"),
        )
        await query.answer(f"Рассылка #{bid} запущена!")

        first_sent = await send_rich_message(
            bot_token=bot_token,
            chat_id=state["target_chat_id"],
            html_content=state["html_content"],
            message_thread_id=state.get("target_thread_id"),
        )
        if first_sent:
            sent_count, max_sends, is_active = await asyncio.to_thread(
                _finish_broadcast_send_db, bid, True, None
            )
            status_line = (
                f"Первое сообщение отправлено ({sent_count}/{max_sends})."
                if max_sends is not None
                else f"Первое сообщение отправлено (всего: {sent_count})."
            )
            if not is_active:
                status_line += " Рассылка завершена."
        else:
            await asyncio.to_thread(
                _finish_broadcast_send_db,
                bid,
                False,
                "sendRichMessage вернул None при первом запуске",
            )
            status_line = (
                "⚠️ Первое сообщение не удалось отправить (проверь права бота в чате и логи). "
                "Задача остаётся активной до остановки."
            )

        sched = _format_broadcast_schedule(state["interval_minutes"], state.get("max_sends"))
        await edit_rich_message(
            bot_token,
            chat_id,
            msg_id,
            f"<b>✅ Рассылка #{bid} запущена!</b>"
            f"<blockquote>Чат: <b>{html.escape(state['target_chat_title'])}</b><br>"
            f"Расписание: <b>{html.escape(sched)}</b><br>"
            f"{html.escape(status_line)}<br>"
            f"Остановить: <code>е.стопрассылка {bid}</code></blockquote>",
        )
        return

    await query.answer("Эта кнопка уже неактуальна.", show_alert=True)

def _normalize_hero_query(value: str) -> str:
    cleaned = str(value).strip().lower().replace("ё", "е")
    cleaned = re.sub(r"[^a-zа-я0-9]+", " ", cleaned)
    return " ".join(cleaned.split())


MLBB_HERO_LOOKUP = {}
for _hero_key, _info in MLBB_HEROES.items():
    for _candidate in (_hero_key, _info["name"], _info["prep"], *_info.get("aliases", ())):
        _norm = _normalize_hero_query(_candidate)
        if _norm:
            MLBB_HERO_LOOKUP[_norm] = _hero_key


def find_mlbb_hero(query_text: str) -> tuple[str, dict] | None:
    norm = _normalize_hero_query(query_text)
    hero_key = MLBB_HERO_LOOKUP.get(norm)
    if not hero_key:
        return None
    return hero_key, MLBB_HEROES[hero_key]


def get_hero_status(games: int) -> str | None:
    for threshold, label in HERO_RANK_THRESHOLDS:
        if games >= threshold:
            return label
    return None


def init_hero_rating_tables():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute( """
                CREATE TABLE IF NOT EXISTS moba_user_active_hero (
                    user_id BIGINT PRIMARY KEY,
                    hero_key TEXT NOT NULL,
                    hero_name TEXT NOT NULL,
                    hero_prep TEXT NOT NULL   ) """  )
            cur.execute( """
                CREATE TABLE IF NOT EXISTS moba_user_hero_games (
                    user_id BIGINT NOT NULL,
                    hero_key TEXT NOT NULL,
                    games INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (user_id, hero_key) ) """)
        conn.commit()
    finally:
        conn.close()


def set_active_moba_hero(user_id: int, hero_key: str) -> dict:
    info = MLBB_HEROES[hero_key]
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO moba_user_active_hero (user_id, hero_key, hero_name, hero_prep)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (user_id)
                DO UPDATE SET
                    hero_key = EXCLUDED.hero_key,
                    hero_name = EXCLUDED.hero_name,
                    hero_prep = EXCLUDED.hero_prep
                """,
                (user_id, hero_key, info["name"], info["prep"]), )
            cur.execute(
                """
                SELECT games FROM moba_user_hero_games
                WHERE user_id = %s AND hero_key = %s
                """,
                (user_id, hero_key), )
            row = cur.fetchone()
            games = int(row[0]) if row else 0
        conn.commit()
    finally:
        conn.close()
    return {
        "hero_key": hero_key,
        "hero_name": info["name"],
        "hero_prep": info["prep"],
        "games": games, }


def record_active_hero_game(user_id: int) -> dict | None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(  """
                SELECT hero_key, hero_name, hero_prep
                FROM moba_user_active_hero
                WHERE user_id = %s
                """, (user_id,),)
            row = cur.fetchone()
            if not row:
                return None
            hero_key, hero_name, hero_prep = row
            cur.execute( """
                INSERT INTO moba_user_hero_games (user_id, hero_key, games)
                VALUES (%s, %s, 1)
                ON CONFLICT (user_id, hero_key)
                DO UPDATE SET games = moba_user_hero_games.games + 1
                RETURNING games
                """, (user_id, hero_key),)
            games = int(cur.fetchone()[0])
            cur.execute( """
                WITH ranked AS (
                    SELECT
                        user_id,
                        RANK() OVER (ORDER BY games DESC) AS rnk,
                        COUNT(*) OVER () AS total_players
                    FROM moba_user_hero_games
                    WHERE hero_key = %s AND games > 0)
                SELECT rnk, total_players
                FROM ranked
                WHERE user_id = %s
                """,
                (hero_key, user_id), )
            rank_row = cur.fetchone()
        conn.commit()
    finally:
        conn.close()
    rank = int(rank_row[0]) if rank_row else None
    total_players = int(rank_row[1]) if rank_row else 0
    old_status = get_hero_status(games - 1)
    new_status = get_hero_status(games)
    return {"hero_key": hero_key,
        "hero_name": hero_name,
        "hero_prep": hero_prep,
        "games": games,
        "rank": rank,
        "total_players": total_players,
        "badge": get_hero_mastery_badge(rank, total_players),
        "status": new_status,
        "status_upgraded": new_status is not None and new_status != old_status,}


def build_masterstvo_rich_html(  user_id: int,  display_name: str,  active_info: dict | None, items: list[dict],   page: int = 0, ) -> str:
    title = f"<b>🏅 Мастерство героев — {html.escape(display_name)}</b>"
    header_lines = []
    if active_info:
        hero_name = html.escape(active_info["hero_name"])
        if active_info["games"] > 0 and active_info["rank"]:
            badge = f"{active_info['badge']} " if active_info["badge"] else ""
            header_lines.append( f"({active_info['games']}/{active_info['max_games']})" )
        else:
            header_lines.append( f"({active_info['games']}/{active_info['max_games']})" ) 
    if not items:
        body = ( "Вы ещё не сыграли ни одной игры с выбранным героем.\n"
            "Напишите <b>ап &lt;герой&gt;</b>, например: <code>ап Лилия</code>"  )
        if header_lines:
            body = "\n".join(header_lines) + "\n\n" + body
        return f"{title}<blockquote>{body}</blockquote>" 
    total_pages = (len(items) + HERO_MASTERY_PER_PAGE - 1) // HERO_MASTERY_PER_PAGE
    page = max(0, min(page, total_pages - 1))
    start = page * HERO_MASTERY_PER_PAGE
    chunk = items[start : start + HERO_MASTERY_PER_PAGE] 
    lines = []
    if header_lines:
        lines.extend(header_lines)
        lines.append("") 
    for item in chunk:
        badge = f"{item['badge']} " if item["badge"] else "▫️ "
        hero_name = html.escape(item["hero_name"])
        status_part = f" · {html.escape(item['status'])}" if item["status"] else ""
        lines.append( f"{badge}<b>{hero_name}</b> — топ {item['rank']}/{item['total_players']} "
            f"· <b>{item['games']}</b> очк.{status_part}"  ) 
    if total_pages > 1:
        lines.append("")
        lines.append(f"<i>Страница {page + 1} из {total_pages}</i>") 
    rich_html = f"{title}<blockquote>{'<br>'.join(lines)}</blockquote>" 
    if total_pages > 1:
        buttons = []
        if page > 0:
            buttons.append(
                f'<tg-button type="callback_data" data="mast_p:{user_id}:{page - 1}">◀ Назад</tg-button>'  )
        if page < total_pages - 1:
            buttons.append( f'<tg-button type="callback_data" data="mast_p:{user_id}:{page + 1}">Вперёд ▶</tg-button>' )
        if buttons:
            rich_html += f"<tg-button-row>{''.join(buttons)}</tg-button-row>" 
    return rich_html 


async def masterstvo_page_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.message or not query.data:
        return
    parts = query.data.split(":")
    if len(parts) != 3:
        await query.answer()
        return
    try:
        owner_id = int(parts[1])
        page = int(parts[2])
    except ValueError:
        await query.answer()
        return
    if query.from_user.id != owner_id:
        await query.answer("Это меню другого игрока.", show_alert=True)
        return
    active_info = await asyncio.to_thread(get_user_active_hero_info, owner_id)
    items = await asyncio.to_thread(get_user_hero_mastery_list, owner_id)
    display_name = query.from_user.first_name or query.from_user.username or "Игрок"
    rich_html = build_masterstvo_rich_html(  user_id=owner_id,   display_name=display_name, active_info=active_info, items=items,  page=page )
    await query.answer()
    try:
        await edit_rich_message(   bot_token=context.bot.token,   chat_id=query.message.chat_id,  message_id=query.message.message_id, html_content=rich_html  )
    except BadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            logger.exception("Ошибка обновления страницы мастерства: %s", exc)


async def masterstvo_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    chat = update.effective_chat
    if not message or not user or not chat:
        return
    active_info = await asyncio.to_thread(get_user_active_hero_info, user.id)
    items = await asyncio.to_thread(get_user_hero_mastery_list, user.id)
    display_name = user.first_name or user.username or "Игрок"
    rich_html = build_masterstvo_rich_html(   user_id=user.id,   display_name=display_name,  active_info=active_info,    items=items,   page=0,  )
    await send_rich_message(  bot_token=context.bot.token,  chat_id=chat.id,  html_content=rich_html,   reply_to_message_id=message.message_id,   message_thread_id=getattr(message, "message_thread_id", None)  )


async def apply_active_hero_regnut(user_id: int) -> tuple[str, str]:
    result = await asyncio.to_thread(record_active_hero_game, user_id)
    if not result:
        return "", ""
    badge = f"{result['badge']} " if result.get("badge") else ""
    hero_name = html.escape(result["hero_name"])
    if result.get("rank"):
        hero_header = f"<blockquote>{badge}Топ {result['rank']} {hero_name}</blockquote>\n"
    else:
        hero_header = f"{hero_name}\n"
    mastery_suffix = " <b>+ 1 мастерство</b>"
    return hero_header, mastery_suffix


async def get_profile_hero_line(user_id: int) -> str:
    info = await asyncio.to_thread(get_user_active_hero_info, user_id)
    if not info:
        return ""
    hero_name = html.escape(info["hero_name"])
    games = info["games"]
    max_games = info["max_games"]
    if games > 0 and info["rank"]:
        badge = f"{info['badge']} " if info["badge"] else ""
        return f"{badge}<b>топ {info['rank']} {hero_name}</b> · {games}/{max_games}"
    return f"<tg-emoji emoji-id='5280816247829735575'>🔥</tg-emoji> <b>{hero_name}</b> · 0/{max_games}"


def get_hero_mastery_badge(rank: int | None, total_players: int) -> str:
    if not rank or total_players <= 0:
        return ""
    for pct, badge in HERO_MASTERY_BADGES:
        cutoff = (total_players * pct + 99) // 100
        if rank <= cutoff:
            return badge
    return ""


def get_user_active_hero_info(user_id: int) -> dict | None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(   """
                SELECT hero_key, hero_name, hero_prep
                FROM moba_user_active_hero
                WHERE user_id = %s
                """,  (user_id,), )
            row = cur.fetchone()
            if not row:
                return None
            hero_key, hero_name, hero_prep = row
            cur.execute(  """
                WITH ranked AS (
                    SELECT
                        user_id,
                        games,
                        RANK() OVER (ORDER BY games DESC) AS rnk,
                        COUNT(*) OVER () AS total_players,
                        MAX(games) OVER () AS max_games
                    FROM moba_user_hero_games
                    WHERE hero_key = %s AND games > 0   )
                SELECT games, rnk, total_players, max_games
                FROM ranked
                WHERE user_id = %s
                """,  (hero_key, user_id),  )
            stat = cur.fetchone()
            if stat:
                games = int(stat[0])
                rank = int(stat[1])
                total_players = int(stat[2])
                max_games = int(stat[3])
            else:
                games = 0
                rank = None
                total_players = 0
                cur.execute(  """
                    SELECT COALESCE(MAX(games), 0)
                    FROM moba_user_hero_games
                    WHERE hero_key = %s AND games > 0
                    """,    (hero_key,), )
                max_games = int(cur.fetchone()[0])
    finally:
        conn.close()

    return {  "hero_key": hero_key,
        "hero_name": hero_name,
        "hero_prep": hero_prep,
        "games": games,
        "rank": rank,
        "total_players": total_players,
        "max_games": max_games,
        "badge": get_hero_mastery_badge(rank, total_players),
        "status": get_hero_status(games) }



def get_user_hero_mastery_list(user_id: int) -> list[dict]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(  """  WITH ranked AS (
                    SELECT
                        user_id,
                        hero_key,
                        games,
                        RANK() OVER (PARTITION BY hero_key ORDER BY games DESC) AS rnk,
                        COUNT(*) OVER (PARTITION BY hero_key) AS total_players,
                        MAX(games) OVER (PARTITION BY hero_key) AS max_games
                    FROM moba_user_hero_games
                    WHERE games > 0  )
                SELECT hero_key, games, rnk, total_players, max_games
                FROM ranked
                WHERE user_id = %s
                ORDER BY games DESC, rnk ASC, hero_key ASC
                """,   (user_id,), )
            rows = cur.fetchall()
    finally:
        conn.close()
    result = []
    for hero_key, games, rank, total_players, max_games in rows:
        hero_info = MLBB_HEROES.get(hero_key)
        hero_name = hero_info["name"] if hero_info else hero_key
        games = int(games)
        rank = int(rank)
        total_players = int(total_players)
        result.append({ "hero_key": hero_key,
                "max_games": int(max_games),
                "hero_name": hero_name,
                "games": games,
                "rank": rank,
                "total_players": total_players,
                "badge": get_hero_mastery_badge(rank, total_players),
                "status": get_hero_status(games)}  )
    return result


async def handle_hero_up_request(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    message = update.effective_message
    user = update.effective_user
    chat = update.effective_chat
    if not message or not message.text or not user or not chat:
        return False
    match = re.match(r"^ап\s+(.+)$", message.text.strip(), re.IGNORECASE)
    if not match:
        return False
    found = find_mlbb_hero(match.group(1))
    if not found:
        return False
    hero_key, hero_info = found


    rich_html = ( "<b><tg-emoji emoji-id='5280816247829735575'>🔥</tg-emoji> Рейтинг героя</b>"
        f"<blockquote>Хотите начать апать рейтинг на <b>{html.escape(hero_info['prep'])}</b>?</blockquote>"
        "<tg-button-row>"
        f'<tg-button type="callback_data" data="hup_yes:{user.id}:{hero_key}" style="success">✅ Да</tg-button>'
        f'<tg-button type="callback_data" data="hup_no:{user.id}" style="danger">❌ Нет</tg-button>'
        "</tg-button-row>" )
    await send_rich_message(
        bot_token=context.bot.token, chat_id=chat.id, html_content=rich_html,reply_to_message_id=message.message_id, message_thread_id=getattr(message, "message_thread_id", None))
    return True


async def hero_up_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.message or not query.data:
        return
    parts = query.data.split(":")
    if len(parts) < 2:
        await query.answer()
        return
    action = parts[0]
    try:
        owner_id = int(parts[1])
    except ValueError:
        await query.answer()
        return
    if query.from_user.id != owner_id:
        await query.answer("Эта кнопка предназначена не для вас.", show_alert=True)
        return
    if action == "hup_no":
        await query.answer("Отменено")
        await edit_rich_message(bot_token=context.bot.token, chat_id=query.message.chat_id, message_id=query.message.message_id,html_content=(  "<b>⚔️ Рейтинг героя</b>"  "<blockquote>Отменено. Текущий герой не изменён.</blockquote>" ), )
        return
    if action == "hup_yes" and len(parts) == 3:
        hero_key = parts[2]
        if hero_key not in MLBB_HEROES:
            await query.answer("Герой не найден.", show_alert=True)
            return
        data = await asyncio.to_thread(set_active_moba_hero, owner_id, hero_key)
        status = get_hero_status(data["games"])
        status_line = (  f"<br>🏅 Статус: <b>{html.escape(status)}</b>"   if status  else "" ) 
        await query.answer("Герой выбран!") 
        info = await asyncio.to_thread(  get_user_active_hero_info,  owner_id,  ) 
        if info and info["hero_key"] == hero_key:
            badge = info["badge"] or ""
            mastery_text = f"{info['games']}/{info['max_games']}"
        else:
            badge = ""
            mastery_text = str(data["games"]) 
        await edit_rich_message(
            bot_token=context.bot.token,
            chat_id=query.message.chat_id,
            message_id=query.message.message_id,
            html_content=(  "<b>"
                "<tg-emoji emoji-id='5280816247829735575'>🔥</tg-emoji> "
                "Рейтинг героя"
                "</b>"
                "<blockquote>"
                "Все последующие катки будут сыграны на "
                f"<b>{html.escape(data['hero_prep'])}</b>."
                "</blockquote>"
                "<p>"
                f"{badge}Текущее мастерство героя · "
                f"<b>{mastery_text}</b>"
                f"{status_line}"
                "</p>"   ) )


async def get_custom_emoji_id( update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if not message or not message.reply_to_message:
        await message.reply_text( "Ответь этой командой на сообщение с кастомным эмодзи." )
        return
    source_message = message.reply_to_message
    entities = source_message.entities or []
    for entity in entities:
        if entity.type == "custom_emoji":
            await message.reply_text( f"ID кастомного эмодзи:\n<code>{entity.custom_emoji_id}</code>",  parse_mode=ParseMode.HTML, )
            return
    await message.reply_text( "В сообщении не найдено кастомное эмодзи."  )


def normalize_hero_guess(value: str) -> str:
    return " ".join(value.casefold().split())


def hero_guess_answers(card: dict) -> set[str]:
    name = str(card.get("name", "")).strip()
    if not name:
        return set()
    norm = name.lower().replace("ё", "е")
    answers = {norm}
    for alias in HERO_GUESS_ALIASES.get(norm, set()):
        answers.add(alias.lower().replace("ё", "е"))
    return answers


def make_pixelated_hero_photo(path: str, pixel_width: int) -> BytesIO:
    with Image.open(path) as source:
        image = source.convert("RGB")
        image.thumbnail((1200, 1200))
        width, height = image.size
        small_width = min(pixel_width, width)
        small_height = max(1, round(height * small_width / width))
        small = image.resize(  (small_width, small_height),  Image.Resampling.NEAREST, )
        pixelated = small.resize((width, height),Image.Resampling.NEAREST )
        output = BytesIO()
        output.name = "hero.jpg"
        pixelated.save(output, format="JPEG", quality=90)
        output.seek(0)
        return output


def hero_guess_key(chat_id: int, thread_id: int | None) -> tuple:
    return chat_id, thread_id


def format_hero_guess_results(session: dict, stopped: bool = False) -> str:
    scores = session.get("scores", {})
    title = ("<tg-emoji emoji-id='5267470813778462417'>🔥</tg-emoji> "
        "<b>Конец игры!</b>"  )
    if not scores:
        return (f"{title}\n\n"
            "В этот раз никто не набрал очков.\n"
            "Спасибо, что поучаствовали в нашей мини-игре!" )
    sorted_scores = sorted(
        scores.items(),
        key=lambda item: (
            -item[1].get("points", 0),
            -item[1].get("correct", 0),
            item[1].get("name", "").casefold(),   ),  )
    lines = [title, ""]
    for index, (user_id, player) in enumerate(sorted_scores, start=1):
        name = html.escape(player.get("name") or "Игрок")
        username = player.get("username")
        points = player.get("points", 0)
        if username:
            username_text = f" (@{html.escape(username)})"
        else:
            username_text = ""
        if index == 1:
            lines.append(  f"<b>Победитель</b> — {name}{username_text} — "
                f"<b>{points} очков!</b>"  )
            lines.append(  "<blockquote>2 недели алмазного пропуска!</blockquote>" )
        elif index == 2:
            lines.append("")
            lines.append( f"<b>Топ 2</b> — {name}{username_text} — "
                f"<b>{points} очков!</b>" )
            lines.append("<blockquote>150 алмазов!</blockquote>")
        else:
            lines.append("")
            lines.append( f"<b>Топ {index}</b> — {name}{username_text} — "
                f"<b>{points} очков!</b>"  )
    lines.extend([  "",
        "Победителям просьба отписаться "
        "✈️ <a href='https://t.me/KYSSODIA'>@KYSSODIA</a>",
        "Спасибо, что поучаствовали в нашей мини-игре!",    ])
    return "\n".join(lines)


async def hero_guess_wait_until_resumed(session: dict):
    while session["paused"]:
        session["wake"].clear()

        if session["paused"]:
            await session["wake"].wait()


async def hero_guess_wait_for_answer(session: dict):
    loop = asyncio.get_running_loop()
    while True:
        session["wake"].clear()
        if session["winner"] is not None:
            return session["winner"]
        if session["paused"]:
            await session["wake"].wait()
            continue
        remaining = session["deadline"] - loop.time()
        if remaining <= 0:
            session["accepting_answers"] = False
            return None
        try:
            await asyncio.wait_for(  session["wake"].wait(),   timeout=remaining  )
        except asyncio.TimeoutError:
            pass


async def start_hero_guess(    update: Update,  context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    message = update.effective_message
    user = update.effective_user
    if not chat or not message or not user:
        return
    if user.id != ADMIN_ID:
        return

    thread_id = getattr(message, "message_thread_id", None)
    key = hero_guess_key(chat.id, thread_id)
    if key in HERO_GUESS_ROUNDS:
        return
    cards = []
    for card_id, card in HERO_GUESS_CARDS.items():
        if not isinstance(card, dict):
            continue
        if not card.get("name") or not card.get("path"):
            continue
        cards.append((card_id, card))
    if not cards:
        return
    random.shuffle(cards)
    session = {
        "task": None,
        "wake": asyncio.Event(),
        "paused": False,
        "phase": "preparing",
        "accepting_answers": False,
        "deadline": None,
        "remaining": None,
        "answers": set(),
        "winner": None,
        "scores": {},
        "total_cards": len(cards),
        "guessed_cards": 0,
        "skipped_cards": 0 }
    HERO_GUESS_ROUNDS[key] = session

    
    async def run_hero_game():
        try:
            await context.bot.send_message(
                chat_id=chat.id,
                message_thread_id=thread_id,
                text=("<tg-emoji emoji-id='5267416993543268989'>😮</tg-emoji><b> Угадай героя по пикселям!</b>\n"
                    "<blockquote>"
                    f"<tg-emoji emoji-id='5269530929201718967'>😮</tg-emoji><b> Карт в раунде • {len(cards)}</b>\n"
                    f"<b>⏱ На попытку •</b> "
                    f"<b>{HERO_GUESS_STAGE_SECONDS} секунд</b>"
                    "</blockquote>\n"
                    "<b>Пиши быстрее имя героя в чат!</b>" ),   parse_mode=ParseMode.HTML  )
            for index, (card_id, card) in enumerate(cards, start=1):
                await hero_guess_wait_until_resumed(session)
                name = str(card["name"]).strip()
                path = card["path"]
                answers = hero_guess_answers(card)
                if not answers or not os.path.isfile(path):
                    session["skipped_cards"] += 1
                    logger.warning("Угадай героя: нет фото или имени карты %s, путь: %s", card_id,   path,  )
                    continue
                guessed = False
                photo_failed = False
                for stage, pixel_width in ((1, 5), (2, 10)):
                    await hero_guess_wait_until_resumed(session)
                    session["phase"] = "preparing"
                    session["accepting_answers"] = False
                    session["winner"] = None
                    try:
                        photo = await asyncio.to_thread(  make_pixelated_hero_photo,   path, pixel_width )
                    except Exception:
                        logger.exception( "Угадай героя: не удалось обработать карту %s",  card_id, )
                        photo_failed = True
                        break
                    await hero_guess_wait_until_resumed(session)
                    reward = ( HERO_GUESS_FIRST_REWARD if stage == 1 else HERO_GUESS_SECOND_REWARD)
                    if stage == 1:
                        caption = ( f"<tg-emoji emoji-id='5269530929201718967'>🔥</tg-emoji> <b>Карта {index}/{len(cards)}</b>\n\n"
                            "<tg-emoji emoji-id='5271713214969718685'>🔥</tg-emoji> <b>Кто изображён на картинке?</b>\n"
                            "<blockquote>"
                             f"<b>{reward} Очков</b>"        
                            "</blockquote>\n")
                    else:
                        caption = ("<tg-emoji emoji-id='5269530929201718967'>🔥</tg-emoji> <b> Вторая попытка!</b>\n"
                            "<blockquote>"
                             f"<b>{reward} Очков</b>"        
                            "</blockquote>\n")
                    try:
                        await context.bot.send_photo( chat_id=chat.id, message_thread_id=thread_id,   photo=photo,  caption=caption,   parse_mode=ParseMode.HTML, )
                    except Exception:
                        logger.exception(  "Угадай героя: не удалось отправить карту %s",    card_id, )
                        photo_failed = True
                        break
                    finally:
                        photo.close()
                    await hero_guess_wait_until_resumed(session)
                    session["answers"] = answers
                    session["reward"] = reward
                    session["remaining"] = float(HERO_GUESS_STAGE_SECONDS)
                    session["deadline"] = ( asyncio.get_running_loop().time() + HERO_GUESS_STAGE_SECONDS )
                    session["phase"] = "answering"
                    session["accepting_answers"] = True
                    winner = await hero_guess_wait_for_answer(session)
                    session["accepting_answers"] = False
                    session["phase"] = "preparing"
                    if winner:
                        guessed = True
                        session["guessed_cards"] += 1
                        await context.bot.send_message( chat_id=chat.id, message_thread_id=thread_id, text=(  
                            f"<tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> <tg-emoji emoji-id='5269344695124798711'>🔥</tg-emoji> <b> {html.escape(name)}! Верно! {html.escape(winner['name'])}</b> "
                            "<blockquote>"           
                            f"<b>Начислено {winner['points']} очков</b>" 
                           "</blockquote>\n"),  
                           parse_mode=ParseMode.HTML)
                        break
                session["answers"] = set()
                if photo_failed:
                    session["skipped_cards"] += 1
                    continue
                if not guessed:
                    await hero_guess_wait_until_resumed(session)
                    await context.bot.send_message(  chat_id=chat.id,  message_thread_id=thread_id,
                        text=(  "<tg-emoji emoji-id='5267271759224157061'>🔥</tg-emoji> <b>Никто не угадал!</b>\n" ),   parse_mode=ParseMode.HTML,  )
                await asyncio.sleep(2)
            session["phase"] = "finished"
            session["accepting_answers"] = False
            if HERO_GUESS_ROUNDS.get(key) is session:
                HERO_GUESS_ROUNDS.pop(key, None)
            await context.bot.send_message( chat_id=chat.id, message_thread_id=thread_id,  text=format_hero_guess_results(session),  parse_mode=ParseMode.HTML,)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Ошибка игры «Угадай героя»")
        finally:
            session["accepting_answers"] = False
            if HERO_GUESS_ROUNDS.get(key) is session:
                HERO_GUESS_ROUNDS.pop(key, None)
    session["task"] = asyncio.create_task(run_hero_game())


async def hero_guess_answer_handler( update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    chat = update.effective_chat
    user = update.effective_user
    if not message or not message.text or not chat or not user:
        return
    if user.is_bot:
        return
    thread_id = getattr(message, "message_thread_id", None)
    key = hero_guess_key(chat.id, thread_id)
    session = HERO_GUESS_ROUNDS.get(key)

    if not session:
        return

    if session["paused"] or not session["accepting_answers"]:
        return

    if asyncio.get_running_loop().time() >= session["deadline"]:
        return

    answer = normalize_hero_guess(message.text)

    if answer not in session["answers"]:
        return

    session["accepting_answers"] = False

    reward = session["reward"]
    display_name = user.first_name or user.username or "Игрок"

    player = session["scores"].setdefault(
        user.id,
        {
            "name": display_name,
            "points": 0,
            "correct": 0,
        },
    )

    player["name"] = display_name
    player["points"] += reward
    player["correct"] += 1

    session["winner"] = {
        "name": display_name,
        "points": reward,
    }

    session["wake"].set()


async def pause_hero_guess(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    chat = update.effective_chat
    message = update.effective_message
    user = update.effective_user

    if not chat or not message or not user:
        return

    if user.id != ADMIN_ID:
        await message.reply_text(
            "⛔️ Поставить игру на паузу может только создатель бота."
        )
        return

    thread_id = getattr(message, "message_thread_id", None)
    key = hero_guess_key(chat.id, thread_id)
    session = HERO_GUESS_ROUNDS.get(key)

    if not session:
        await message.reply_text("Сейчас игра не запущена.")
        return

    if session["paused"]:
        await message.reply_text("⏸ Игра уже находится на паузе.")
        return

    session["paused"] = True

    if session["phase"] == "answering" and session["accepting_answers"]:
        session["remaining"] = max(
            0.0,
            session["deadline"] - asyncio.get_running_loop().time(),
        )

    session["wake"].set()

    await message.reply_text(
        "⏸ <b>Игра на паузе.</b>\n"
        "Ответы пока не принимаются.\n"
        "Продолжить: /resumehero",
        parse_mode=ParseMode.HTML,
    )


async def resume_hero_guess(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    chat = update.effective_chat
    message = update.effective_message
    user = update.effective_user

    if not chat or not message or not user:
        return

    if user.id != ADMIN_ID:
        return

    thread_id = getattr(message, "message_thread_id", None)
    key = hero_guess_key(chat.id, thread_id)
    session = HERO_GUESS_ROUNDS.get(key)

    if not session:
        await message.reply_text("Сейчас игра не запущена.")
        return

    if not session["paused"]:
        await message.reply_text("Игра не находится на паузе.")
        return

    if session["phase"] == "answering" and session["accepting_answers"]:
        session["deadline"] = (
            asyncio.get_running_loop().time()
            + session["remaining"] )
    session["paused"] = False
    session["wake"].set()
    await message.reply_text(  "▶️ <b>Игра продолжается!</b>", parse_mode=ParseMode.HTML,)


async def stop_hero_guess(  update: Update, context: ContextTypes.DEFAULT_TYPE,):
    chat = update.effective_chat
    message = update.effective_message
    user = update.effective_user
    if not chat or not message or not user:
        return
    if user.id != ADMIN_ID:
        return
    thread_id = getattr(message, "message_thread_id", None)
    key = hero_guess_key(chat.id, thread_id)
    session = HERO_GUESS_ROUNDS.get(key)
    if not session:
        await message.reply_text("Сейчас игра не запущена.")
        return
    session["accepting_answers"] = False
    task = session.get("task")
    if task and not task.done():
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
    if HERO_GUESS_ROUNDS.get(key) is session:
        HERO_GUESS_ROUNDS.pop(key, None)
    await message.reply_text(   format_hero_guess_results(session, stopped=True), parse_mode=ParseMode.HTML,  )
#приветствие бота и отчет мне
async def on_bot_added_to_chat(update: Update, context: ContextTypes.DEFAULT_TYPE):
    result = update.my_chat_member
    if not result:
        return
    chat = result.chat
    old_status = result.old_chat_member.status
    new_status = result.new_chat_member.status
    if chat.type not in ("group", "supergroup"):
        return
    if old_status not in ("left", "kicked") or new_status not in ("member", "administrator"):
        return
    chat_title = html.escape(chat.title or "чат")
    chat_id = chat.id
    added_by = result.from_user
    chat_link = None
    if chat.username:
        chat_link = f"https://t.me/{chat.username}"
    else:
        try:
            chat_link = await context.bot.export_chat_invite_link(chat_id)
        except Exception:
            chat_link = "<i>Не удалось получить (у бота нет прав администратора)</i>"
    if added_by:
        user_name = html.escape(added_by.full_name or added_by.first_name or "Пользователь")
        user_tag = f"@{added_by.username}" if added_by.username else f"ID: <code>{added_by.id}</code>"
        added_by_str = f"{user_name} ({user_tag})"
    else:
        added_by_str = "Неизвестно"
    admin_notify_text = (
        "📥 <b>Бот добавлен в новую группу!</b>\n\n"
        f"🏷 <b>Название:</b> <b>{chat_title}</b>\n"
        f"🆔 <b>ID чата:</b> <code>{chat_id}</code>\n"
        f"🔗 <b>Ссылка:</b> {chat_link}\n"
        f"👤 <b>Кто добавил:</b> {added_by_str}")
    try:
        await context.bot.send_message(
            chat_id=NOTIFY_LOG_CHAT_ID,
            message_thread_id=NOTIFY_LOG_THREAD_ID,
            text=admin_notify_text,
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,)
    except Exception as e:
        logger.error("Не удалось отправить лог о добавлении бота в чат %s: %s", NOTIFY_LOG_CHAT_ID, e)
    target_url = CHANNEL_INVITE_LINK or "https://t.me/issuemlbb"
    safe_url = html.escape(target_url, quote=True)
    welcome_html = (
        f"Привет, {chat_title} 👋\n"
        "спасибо что добавили меня в чатик! \n"
        "<blockquote>Начни играть уже сейчас с команд:\n"
        "«моба»\n"
        "«регнуть»</blockquote>"
        "<tg-button-row>"
        f'<tg-button type="url" url="{safe_url}">📢 Канал новостей</tg-button>'
        "</tg-button-row>")
    try:
        await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat_id,
            html_content=welcome_html,)
        logger.info("Приветственное сообщение отправлено в чат '%s' (%s)", chat.title, chat_id)
    except Exception as e:
        logger.error("Не удалось отправить приветственное сообщение в чат %s: %s", chat_id, e)



async def send_rich_message(
        bot_token: str,
        chat_id: int | str,
        html_content: str,
        reply_to_message_id: int | None = None,
        message_thread_id: int | None = None,
) -> dict | None:
    url = f"https://api.telegram.org/bot{bot_token}/sendRichMessage"
    payload = {
        "chat_id": chat_id,
        "rich_message": {"html": html_content},}
    if reply_to_message_id is not None:
        payload["reply_parameters"] = {
            "message_id": reply_to_message_id,}
    if message_thread_id is not None:
        payload["message_thread_id"] = message_thread_id
    try:
        async with httpx.AsyncClient(timeout=20.0) as client:
            response = await client.post(url, json=payload)
        data = response.json()
    except httpx.RequestError as exc:
        logger.warning(
            "sendRichMessage: сетевая ошибка %s, chat_id=%s",
            type(exc).__name__,
            chat_id,)
        return None
    except ValueError:
        logger.error(
            "sendRichMessage: Telegram вернул некорректный JSON, chat_id=%s",
            chat_id,)
        return None
    if not data.get("ok"):
        logger.error(
            "Ошибка sendRichMessage: код=%s, описание=%s, chat_id=%s",
            data.get("error_code"),
            data.get("description"),
            chat_id,)
        return None
    return data.get("result")


def describe_rich_buttons(rich_message):
    blocks = rich_message.get("blocks", [])
    for index, block in enumerate(blocks, start=1):
        if not isinstance(block, dict):
            continue
        if block.get("type") != "buttons":
            continue
        buttons = block.get("buttons", [])
        button_types = []
        for button in buttons:
            if not isinstance(button, dict):
                button_types.append(type(button).__name__)
                continue
            if "callback_data" in button:
                button_types.append("callback_data")
            elif "url" in button:
                button_types.append("url")
            elif "disabled" in button:
                button_types.append("disabled")
            else:
                button_types.append("unknown")

        logging.info(
            "Rich buttons: блок=%s align=%r количество=%s типы=%s",
            index,
            block.get("align"),
            len(buttons),
            button_types,)


def save_star_payment(user_id, charge_id, payload, total_amount, currency):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO star_payments
                    (charge_id, user_id, payload, total_amount, currency)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (charge_id) DO NOTHING
                """,
                (charge_id, user_id, payload, total_amount, currency),)
        conn.commit()
    finally:
        conn.close()

def get_star_payment(charge_id):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT user_id, payload, refunded
                FROM star_payments
                WHERE charge_id = %s
                """,
                (charge_id,),)
            row = cur.fetchone()
            return row
    finally:
        conn.close()


def _load_cyrillic_font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont:
    candidates = [
        "assets/font_bold.ttf" if bold else "assets/font.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",]
    for path in candidates:
        if os.path.exists(path):
            return ImageFont.truetype(path, size=size)
    return ImageFont.load_default()

        
def _get_font(size: int, bold: bool = True) -> ImageFont.FreeTypeFont:
    candidates = [
        "assets/font_bold.ttf" if bold else "assets/font.ttf",
        "assets/font.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",]
    for path in candidates:
        if os.path.exists(path):
            try:
                return ImageFont.truetype(path, size=size)
            except Exception:
                pass
    return ImageFont.load_default()


def build_profile_card_image(
        avatar_bytes: bytes | None,
        nickname: str,
        uid_str: str,
        all_time_games: int,
        all_time_winrate: float,
        cards_count: int,
) -> BytesIO:
    width, height = 1280, 720
    bg_path = "assets/profile_bg.jpg"
    if os.path.exists(bg_path):
        try:
            base = Image.open(bg_path).convert("RGBA")
            base = ImageOps.fit(base, (width, height), centering=(0.5, 0.5))
            darken = Image.new("RGBA", (width, height), (0, 0, 0, 85))
            base = Image.alpha_composite(base, darken)
        except Exception:
            base = Image.new("RGBA", (width, height), (22, 16, 28, 255))
    else:
        base = Image.new("RGBA", (width, height), (24, 18, 30, 255))
        draw_tmp = ImageDraw.Draw(base)
        for y in range(height):
            ratio = y / height
            r = int(38 - 18 * ratio)
            g = int(24 - 10 * ratio)
            b = int(45 + 10 * ratio)
            draw_tmp.line([(0, y), (width, y)], fill=(r, g, b, 255))
    overlay = Image.new("RGBA", (width, height), (0, 0, 0, 0))
    draw = ImageDraw.Draw(overlay)
    av_d = 260
    av_x, av_y = 90, 80
    if avatar_bytes:
        try:
            av_raw = Image.open(BytesIO(avatar_bytes)).convert("RGBA")
        except Exception:
            av_raw = Image.new("RGBA", (av_d, av_d), (70, 60, 85, 255))
    else:
        av_raw = Image.new("RGBA", (av_d, av_d), (70, 60, 85, 255))

    av_cropped = ImageOps.fit(av_raw, (av_d, av_d), centering=(0.5, 0.5))
    mask = Image.new("L", (av_d, av_d), 0)
    ImageDraw.Draw(mask).ellipse((0, 0, av_d, av_d), fill=255)

    for offset, alpha in [(16, 25), (10, 45), (5, 75)]:
        draw.ellipse(
            [av_x - offset, av_y - offset, av_x + av_d + offset, av_y + av_d + offset],
            outline=(210, 190, 255, alpha),
            width=3,)
    base.paste(av_cropped, (av_x, av_y), mask)
    draw.ellipse(
        [av_x, av_y, av_x + av_d, av_y + av_d],
        outline=(255, 255, 255, 240),
        width=4,)

    font_nick = _get_font(72, bold=True)
    nick_clean = (nickname or "Моблер").strip()
    nick_x = 410
    if len(nick_clean) > 13 and " " in nick_clean:
        p1, p2 = nick_clean.split(" ", 1)
        draw.text((nick_x, 95), p1[:15], font=font_nick, fill=(255, 255, 255, 255))
        draw.text((nick_x, 170), p2[:15], font=font_nick, fill=(255, 255, 255, 255))
        badge_y = 265
    else:
        if len(nick_clean) > 16:
            nick_clean = nick_clean[:15] + "…"
        draw.text((nick_x, 120), nick_clean, font=font_nick, fill=(255, 255, 255, 255))
        badge_y = 215
    font_uid = _get_font(32, bold=True)
    uid_clean = str(uid_str).strip()
    uid_text = f"UID {uid_clean}"
    u_bbox = font_uid.getbbox(uid_text)
    u_w = u_bbox[2] - u_bbox[0]
    badge_w = u_w + 48
    badge_h = 56
    draw.rounded_rectangle(
        [(nick_x, badge_y), (nick_x + badge_w, badge_y + badge_h)],
        radius=28,
        fill=(255, 255, 255, 40),
        outline=(255, 255, 255, 110),
        width=2,)
    draw.text((nick_x + 24, badge_y + 10), uid_text, font=font_uid, fill=(255, 255, 255, 245))
    c_x1, c_y1 = 60, 420
    c_x2, c_y2 = width - 60, 650
    draw.rounded_rectangle(
        [(c_x1, c_y1), (c_x2, c_y2)],
        radius=36,
        fill=(255, 255, 255, 38),
        outline=(255, 255, 255, 75),
        width=2,)
    col_w = (c_x2 - c_x1) / 3
    div1_x = c_x1 + col_w
    div2_x = c_x1 + col_w * 2
    draw.line([(div1_x, c_y1 + 35), (div1_x, c_y2 - 35)], fill=(255, 255, 255, 80), width=2)
    draw.line([(div2_x, c_y1 + 35), (div2_x, c_y2 - 35)], fill=(255, 255, 255, 80), width=2)
    font_lbl = _get_font(36, bold=True)
    winrate_display = f"{int(round(all_time_winrate))}%" if all_time_winrate > 0 else "0%"
    columns = [
        (str(all_time_games), "игры", c_x1, div1_x),
        (winrate_display, "winrate", div1_x, div2_x),
        (str(cards_count), "карты", div2_x, c_x2),]
    for val_str, lbl_str, left_x, right_x in columns:
        center_x = (left_x + right_x) / 2
        font_size = 76 if len(val_str) <= 4 else (62 if len(val_str) <= 6 else 48)
        val_font = _get_font(font_size, bold=True)
        v_bbox = val_font.getbbox(val_str)
        v_w = v_bbox[2] - v_bbox[0]
        y_offset = c_y1 + 40 + (76 - font_size) // 2
        draw.text((center_x - v_w / 2, y_offset), val_str, font=val_font, fill=(255, 255, 255, 255))
        l_bbox = font_lbl.getbbox(lbl_str)
        l_w = l_bbox[2] - l_bbox[0]
        draw.text((center_x - l_w / 2, c_y1 + 130), lbl_str, font=font_lbl, fill=(255, 255, 255, 220))
    final_img = Image.alpha_composite(base, overlay).convert("RGB")
    out = BytesIO()
    final_img.save(out, format="JPEG", quality=95)
    out.seek(0)
    return out


def build_loveis_card_image(
        avatar_bytes: bytes | None,
        nickname: str,
        uid_str: str,
        title: str,
        cards_count: int,
        total_cards: int,
        spins: int,
        crystals: int,
) -> BytesIO:
    width, height = 1280, 720
    bg_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "assets",
        "loveis_bg.jpg",)
    try:
        with Image.open(bg_path) as background:
            base = ImageOps.fit(
                background.convert("RGBA"),
                (width, height),
                centering=(0.5, 0.5),)
        darken = Image.new("RGBA", (width, height), (0, 0, 0, 70))
        base = Image.alpha_composite(base, darken)
    except FileNotFoundError:
        base = Image.new("RGBA", (width, height), (48, 22, 45, 255))
    except Exception:
        logger.exception("Не удалось загрузить фон Love is: %s", bg_path)
        base = Image.new("RGBA", (width, height), (48, 22, 45, 255))
    overlay = Image.new("RGBA", (width, height), (0, 0, 0, 0))
    draw = ImageDraw.Draw(overlay)

    
    def fit_text(text, max_width, start_size, min_size=18):
        text = str(text)
        for size in range(start_size, min_size - 1, -2):
            font = _get_font(size, bold=True)
            if draw.textlength(text, font=font) <= max_width:
                return text, font
        font = _get_font(min_size, bold=True)
        while text and draw.textlength(text + "…", font=font) > max_width:
            text = text[:-1]
        return (text + "…" if text else "…"), font

    
    def centered_text(text, center_x, y, font, fill):
        text_width = draw.textlength(text, font=font)
        draw.text(
            (center_x - text_width / 2, y),
            text,
            font=font,
            fill=fill,)
    av_d = 260
    av_x, av_y = 90, 80
    if avatar_bytes:
        try:
            with Image.open(BytesIO(avatar_bytes)) as avatar_image:
                avatar = avatar_image.convert("RGBA")
        except Exception:
            avatar = Image.new("RGBA", (av_d, av_d), (90, 55, 80, 255))
    else:
        avatar = Image.new("RGBA", (av_d, av_d), (90, 55, 80, 255))
    avatar = ImageOps.fit(avatar, (av_d, av_d))
    mask = Image.new("L", (av_d, av_d), 0)
    ImageDraw.Draw(mask).ellipse((0, 0, av_d - 1, av_d - 1), fill=255)
    base.paste(avatar, (av_x, av_y), mask)
    for offset, alpha in [(16, 30), (10, 50), (5, 80)]:
        draw.ellipse(
            [
                av_x - offset,
                av_y - offset,
                av_x + av_d + offset,
                av_y + av_d + offset,],
            outline=(255, 160, 225, alpha),
            width=3,)
    draw.ellipse(
        [av_x, av_y, av_x + av_d, av_y + av_d],
        outline=(255, 230, 250, 245),
        width=4, )

    nick_x = 410
    nick_text, nick_font = fit_text(
        (nickname or "Игрок").strip(),
        max_width=790,
        start_size=72,
        min_size=30,)
    draw.text(
        (nick_x, 115),
        nick_text,
        font=nick_font,
        fill=(255, 255, 255, 255),)

    uid_text, uid_font = fit_text(
        f"UID {uid_str}",
        max_width=700,
        start_size=32,
        min_size=20,)
    uid_width = draw.textlength(uid_text, font=uid_font)
    badge_y = 215
    draw.rounded_rectangle(
        [nick_x, badge_y, nick_x + uid_width + 48, badge_y + 56],
        radius=28,
        fill=(255, 210, 245, 45),
        outline=(255, 200, 240, 150),
        width=2,)
    draw.text(
        (nick_x + 24, badge_y + 10),
        uid_text,
        font=uid_font,
        fill=(255, 255, 255, 245),)
    title_text, title_font = fit_text(
        title or "Без звания",
        max_width=360,
        start_size=30,
        min_size=18,)
    centered_text(
        title_text,
        av_x + av_d / 2,
        355,
        title_font,
        (255, 205, 235, 255),)
    c_x1, c_y1 = 60, 420
    c_x2, c_y2 = width - 60, 650
    draw.rounded_rectangle(
        [c_x1, c_y1, c_x2, c_y2],
        radius=36,
        fill=(255, 220, 245, 42),
        outline=(255, 205, 240, 100),
        width=2,)
    col_width = (c_x2 - c_x1) / 3
    div1_x = c_x1 + col_width
    div2_x = c_x1 + col_width * 2
    for x in (div1_x, div2_x):
        draw.line(
            [(x, c_y1 + 35), (x, c_y2 - 35)],
            fill=(255, 230, 250, 120),
            width=2,)
    columns = [
        (f"🔖 {cards_count}/{total_cards}", "карты", c_x1, div1_x),
        (f"🧧 {spins}", "жетоны", div1_x, div2_x),
        (f"🧩 {crystals}", "фрагменты", div2_x, c_x2),]
    label_font = _get_font(36, bold=True)
    for value, label, left_x, right_x in columns:
        center_x = (left_x + right_x) / 2
        value_text, value_font = fit_text(
            value,
            max_width=col_width - 35,
            start_size=72,
            min_size=24,)
        centered_text(
            value_text,
            center_x,
            c_y1 + 40,
            value_font,
            (255, 255, 255, 255),)
        centered_text(
            label,
            center_x,
            c_y1 + 130,
            label_font,
            (255, 245, 252, 235),)
    final_image = Image.alpha_composite(base, overlay).convert("RGB")
    output = BytesIO()
    final_image.save(output, format="JPEG", quality=95)
    output.seek(0)
    return output


def mark_star_payment_refunded(charge_id):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE star_payments
                SET refunded = TRUE, refunded_at = NOW()
                WHERE charge_id = %s AND refunded = FALSE""",
                (charge_id,),)
            updated = cur.rowcount == 1
        conn.commit()
        return updated
    finally:
        conn.close()


async def ask_set_server_confirm(update: Update,
        context: ContextTypes.DEFAULT_TYPE,):
    message = update.effective_message
    user = update.effective_user
    if not message or not message.text or not user:
        return
    user_id = user.id
    raw_text = message.text.strip()
    match = re.match(
        r"^мой\s+серв(?:ер)?(?:\s+(.+))?$",
        raw_text,
        flags=re.IGNORECASE,)
    new_server = match.group(1).strip() if match and match.group(1) else ""
    if not (MIN_SERVER_LEN <= len(new_server) <= MAX_SERVER_LEN):
        await message.reply_text(
            f"<b>📍 Укажи свой сервер</b>\n"
            f"<blockquote>Длина от {MIN_SERVER_LEN} до {MAX_SERVER_LEN} символов\n"
            "Пример: мой серв европа</blockquote>",
            parse_mode=ParseMode.HTML,)
        return
    user_data = await asyncio.to_thread(get_moba_user, user_id)
    if user_data is None:
        await message.reply_text(
            "Произошла ошибка: не удалось найти ваш профиль.")
        logger.error("ask_set_server_confirm: профиль пользователя %s не найден",user_id,)
        return
    context.user_data["pending_server"] = new_server
    keyboard_rows = [
        [InlineKeyboardButton(
                "Добавить",
                callback_data=f"server_confirm_yes:{user_id}",
                api_kwargs={"style": "success"},),
            InlineKeyboardButton(
                "Отмена",
                callback_data=f"server_confirm_no:{user_id}",),]]
    safe_server = html.escape(new_server, quote=True)
    rich_html = (
        f"<b>📍 Добавить сервер «{safe_server}» в аккаунт?</b>"
        f"{inline_rows_to_rich_html(keyboard_rows)}")

    try:
        sent = await send_rich_message(
            bot_token=context.bot.token,
            chat_id=message.chat_id,
            html_content=rich_html,
            reply_to_message_id=message.message_id,
            message_thread_id=getattr(message, "message_thread_id", None),)

        if sent and sent.get("message_id"):
            NOTEBOOK_MENU_OWNERSHIP[
                (message.chat_id, sent["message_id"])] = user_id

            logger.info("Rich-подтверждение сервера отправлено: user_id=%s, "
                "chat_id=%s, message_id=%s",  user_id, message.chat_id,sent["message_id"],)
        else:
            logger.warning("Rich-подтверждение сервера не отправлено: user_id=%s",user_id,)
    except Exception:
        logger.exception("Ошибка отправки подтверждения сервера: user_id=%s",user_id,)

        
async def set_server_confirm_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user:
        return
    if ":" not in query.data:
        await query.answer("❌ Устаревшая кнопка.", show_alert=True)
        return
    action, owner_id_str = query.data.split(":", 1)
    owner_id = int(owner_id_str)
    if query.from_user.id != owner_id:
        await query.answer("❌ Это меню открыл другой игрок.", show_alert=True)
        return
    await query.answer()
    if action == "server_confirm_no":
        context.user_data.pop("pending_server", None)
        await query.edit_message_text("❌ Добавление сервера отменено.")
        return
    new_server = context.user_data.pop("pending_server", None)
    if not new_server:
        await query.edit_message_text(
            "⚠️ Запрос устарел. Напиши <code>мой серв ...</code> ещё раз.",
            parse_mode=ParseMode.HTML,)
        return
    user = await asyncio.to_thread(get_moba_user, owner_id)
    if user is None:
        await query.edit_message_text("❌ Не удалось найти ваш профиль.")
        return
    user["server"] = new_server
    await asyncio.to_thread(save_moba_user, user)
    safe_server = html.escape(new_server)
    await query.edit_message_text(
        f"<b>📍 Сервер изменен на {safe_server}</b>",
        parse_mode=ParseMode.HTML,)
    logger.info(f"set_server_confirm_callback: Сервер пользователя {owner_id} изменен на '{new_server}'.")

    
def ensure_broadcast_tables() -> None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS broadcast_chats (
                    chat_id BIGINT PRIMARY KEY,
                    chat_type TEXT NOT NULL,
                    title TEXT,
                    is_active BOOLEAN NOT NULL DEFAULT TRUE,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS broadcasts (
                    id BIGSERIAL PRIMARY KEY,
                    admin_user_id BIGINT NOT NULL,
                    body TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS broadcast_messages (
                    broadcast_id BIGINT NOT NULL REFERENCES broadcasts(id) ON DELETE CASCADE,
                    chat_id BIGINT NOT NULL,
                    message_id BIGINT NOT NULL,
                    delivery_status TEXT NOT NULL DEFAULT 'sent',
                    PRIMARY KEY (broadcast_id, chat_id))""")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
_REMEMBERED_CHATS_CACHE: dict[int, str | None] = {}


def remember_broadcast_chat(chat_id: int, chat_type: str, title: str | None) -> None:
    if chat_type not in ("private", "group", "supergroup"):
        return
    if chat_id in _REMEMBERED_CHATS_CACHE and _REMEMBERED_CHATS_CACHE[chat_id] == title:
        return
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO broadcast_chats (chat_id, chat_type, title, is_active)
                VALUES (%s, %s, %s, TRUE)
                ON CONFLICT (chat_id) DO UPDATE SET
                    chat_type = EXCLUDED.chat_type,
                    title = EXCLUDED.title,
                    is_active = TRUE,
                    updated_at = NOW()
            """, (chat_id, chat_type, title))
        conn.commit()
        _REMEMBERED_CHATS_CACHE[chat_id] = title
    except Exception as e:
        if conn:
            conn.rollback()
        logger.warning(f"Не удалось сохранить чат {chat_id} для рассылки: {e}")
    finally:
        if conn:
            conn.close()


def create_broadcast(admin_user_id: int, body: str) -> int:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO broadcasts (admin_user_id, body) VALUES (%s, %s) RETURNING id",
                (admin_user_id, body),)
            broadcast_id = cur.fetchone()[0]
        conn.commit()
        return broadcast_id
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def get_broadcast_targets() -> list[dict]:
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=DictCursor) as cur:
            cur.execute("""
                SELECT chat_id, chat_type, title
                FROM broadcast_chats
                WHERE is_active = TRUE
                ORDER BY chat_id""")
            return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()


def save_broadcast_delivery(broadcast_id: int, chat_id: int, message_id: int) -> None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO broadcast_messages (broadcast_id, chat_id, message_id)
                VALUES (%s, %s, %s)
                ON CONFLICT (broadcast_id, chat_id) DO UPDATE SET
                    message_id = EXCLUDED.message_id,
                    delivery_status = 'sent'
            """, (broadcast_id, chat_id, message_id))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def deactivate_broadcast_chat(chat_id: int) -> None:
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE broadcast_chats SET is_active = FALSE, updated_at = NOW() WHERE chat_id = %s",
                (chat_id,),)
        conn.commit()
        _REMEMBERED_CHATS_CACHE.pop(chat_id, None)
    except Exception:
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()


def get_broadcast_messages(broadcast_id: int) -> list[dict]:
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=DictCursor) as cur:
            cur.execute("""
                SELECT chat_id, message_id
                FROM broadcast_messages
                WHERE broadcast_id = %s AND delivery_status = 'sent'
                ORDER BY chat_id
            """, (broadcast_id,))
            return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()

async def debug_forwarded_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if not message:
        return
    rich = message.to_dict().get("rich_message") or {}
    blocks = rich.get("blocks", []) if isinstance(rich, dict) else []
    for index, block in enumerate(blocks, start=1):
        if not isinstance(block, dict) or block.get("type") != "buttons":
            continue
        buttons = block.get("buttons") or []
        button_types = []
        for button in buttons:
            if not isinstance(button, dict):
                button_types.append("unknown")
            elif "callback_data" in button:
                button_types.append("callback_data")
            elif "url" in button:
                button_types.append("url")
            elif "disabled" in button:
                button_types.append("disabled")
            else:
                button_types.append("unknown")
        logger.info(
            "Rich buttons: блок=%s align=%r количество=%s типы=%s",
            index,
            block.get("align"),
            len(buttons),
            button_types,)


def describe_rich_structure(value):
    if isinstance(value, dict):
        return {
            "type": "dict",
            "fields": {
                key: describe_rich_structure(item)
                for key, item in value.items() },}
    if isinstance(value, list):
        return {
            "type": "list",
            "length": len(value),
            "first": describe_rich_structure(value[0]) if value else None,}
    return type(value).__name__


def finish_broadcast_deletion(broadcast_id: int, chat_id: int, status: str) -> None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE broadcast_messages
                SET delivery_status = %s
                WHERE broadcast_id = %s AND chat_id = %s
            """, (status, broadcast_id, chat_id))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


async def _send_one_broadcast(context, semaphore, broadcast_id: int, chat: dict, body: str):
    chat_id = int(chat["chat_id"])
    async with semaphore:
        while True:
            try:
                sent = await context.bot.send_message(
                    chat_id=chat_id,
                    text=body,
                    parse_mode=ParseMode.HTML,
                    disable_web_page_preview=True,)
                await asyncio.to_thread(
                    save_broadcast_delivery,
                    broadcast_id,
                    chat_id,
                    sent.message_id,)
                return "sent"
            except RetryAfter as exc:
                wait_seconds = getattr(exc, "retry_after", 1)
                if hasattr(wait_seconds, "total_seconds"):
                    wait_seconds = wait_seconds.total_seconds()
                await asyncio.sleep(float(wait_seconds) + 0.2)
            except Forbidden:
                await asyncio.to_thread(deactivate_broadcast_chat, chat_id)
                return "unreachable"
            except (BadRequest, TelegramError):
                logger.exception("Ошибка доставки рассылки broadcast=%s chat=%s", broadcast_id, chat_id)
                return "failed"
            except Exception:
                logger.exception("Неожиданная ошибка рассылки broadcast=%s chat=%s", broadcast_id, chat_id)
                return "failed"


async def send_broadcast_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id != ADMIN_ID:
        await update.effective_message.reply_text("❌ Команда доступна только администратору.")
        return
    context.user_data["broadcast_mode"] = True
    context.user_data["broadcast_messages"] = []
    await update.effective_message.reply_text(
        "📣 Режим сбора рассылки включён.\n\n"
        "Отправляй мне сообщения по одному: текст с форматированием, "
        "фото, видео, стикеры и другие поддерживаемые материалы.\n\n"
        "Когда закончишь — отправь /offsendd.\n"
        "Чтобы отменить — /offsendd отмена.")


async def collect_broadcast_message(update: Update,
        context: ContextTypes.DEFAULT_TYPE,):
    message = update.effective_message
    user = update.effective_user
    if (not message
            or not user
            or user.id != ADMIN_ID
            or not context.user_data.get("broadcast_mode")):
        return
    messages = context.user_data.setdefault("broadcast_messages", [])
    messages.append(update.effective_message)
    await message.reply_text(
        f"Добавлено сообщений: {len(messages)}.\n"
        "Продолжай отправлять или заверши сбор командой /offsendd.")
    logger.info(
        "Broadcast collector: user=%s active=%s message_id=%s",
        update.effective_user.id,
        context.user_data.get("broadcast_mode"),
        update.effective_message.message_id,)


async def delete_broadcast_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id != ADMIN_ID:
        await update.effective_message.reply_text("❌ Команда доступна только администратору.")
        return
    if not context.args or not context.args[0].isdigit():
        await update.effective_message.reply_text("Использование: /delbroadcast ID_рассылки")
        return
    broadcast_id = int(context.args[0])
    try:
        messages = await asyncio.to_thread(get_broadcast_messages, broadcast_id)
    except Exception:
        logger.exception("Не удалось получить сообщения рассылки %s", broadcast_id)
        await update.effective_message.reply_text("❌ Не удалось получить список сообщений рассылки.")
        return
    if not messages:
        await update.effective_message.reply_text("Для этой рассылки не найдено отправленных сообщений.")
        return
    deleted = 0
    failed = 0
    for item in messages:
        chat_id = int(item["chat_id"])
        message_id = int(item["message_id"])
        try:
            await context.bot.delete_message(chat_id=chat_id, message_id=message_id)
            deleted += 1
            await asyncio.to_thread(finish_broadcast_deletion, broadcast_id, chat_id, "deleted")
        except BadRequest as exc:
            if "message to delete not found" in str(exc).lower():
                deleted += 1
                await asyncio.to_thread(finish_broadcast_deletion, broadcast_id, chat_id, "deleted")
            else:
                failed += 1
                logger.warning("Не удалось удалить broadcast=%s chat=%s: %s", broadcast_id, chat_id, exc)
        except (Forbidden, TelegramError):
            failed += 1
            logger.exception("Ошибка удаления broadcast=%s chat=%s", broadcast_id, chat_id)
        except Exception:
            failed += 1
            logger.exception("Неожиданная ошибка удаления broadcast=%s chat=%s", broadcast_id, chat_id)
    await update.effective_message.reply_text(
        f"Удаление рассылки №{broadcast_id} завершено.\n"
        f"Удалено/уже отсутствует: {deleted}\nНе удалось удалить: {failed}\n\n"
        "В личных чатах удаление возможно для сообщения бота. В группах оно зависит от прав бота и ограничений Telegram.")


async def stop_broadcast_command(update: Update,
        context: ContextTypes.DEFAULT_TYPE,):
    if not update.effective_user or update.effective_user.id != ADMIN_ID:
        await update.effective_message.reply_text("❌ Команда доступна только администратору.")
        return
    if context.args and context.args[0].lower() in {"отмена", "cancel"}:
        context.user_data.pop("broadcast_mode", None)
        context.user_data.pop("broadcast_messages", None)
        await update.effective_message.reply_text("Рассылка отменена.")
        return
    messages = context.user_data.get("broadcast_messages", [])
    if not messages:
        context.user_data.pop("broadcast_mode", None)
        await update.effective_message.reply_text(
            "Рассылка не запущена: сообщений для отправки нет.")
        return
    context.user_data["broadcast_mode"] = False
    try:
        targets = await asyncio.to_thread(get_broadcast_targets)
    except Exception:
        logger.exception("Не удалось получить адресатов рассылки")
        await update.effective_message.reply_text(
            "❌ Не удалось получить список адресатов. Проверь логи и базу данных.")
        return
    if not targets:
        context.user_data.pop("broadcast_mode", None)
        context.user_data.pop("broadcast_messages", None)
        await update.effective_message.reply_text(
            "Нет сохранённых адресатов. Пользователи должны сначала написать боту.")
        return
    first_body = next((message.text or message.caption or "[рассылка с медиа]" for message in messages),"[рассылка]",)
    try:
        broadcast_id = await asyncio.to_thread(
            create_broadcast,
            ADMIN_ID,
            first_body[:4096],)
    except Exception:
        logger.exception("Не удалось создать запись рассылки")
        await update.effective_message.reply_text(
            "❌ Не удалось подготовить рассылку.")
        return
    await update.effective_message.reply_text(
        f"Начинаю рассылку №{broadcast_id}: "
        f"{len(messages)} сообщений для {len(targets)} чатов.")
    sent_count = 0
    failed_count = 0
    semaphore = asyncio.Semaphore(BROADCAST_CONCURRENCY)

            
    async def copy_one(chat_id: int, source_message):
        async with semaphore:
            while True:
                try:
                    copied = await context.bot.copy_message(
                        chat_id=chat_id,
                        from_chat_id=source_message.chat_id,
                        message_id=source_message.message_id,)
                    await asyncio.to_thread(
                        save_broadcast_delivery,
                        broadcast_id,
                        chat_id,
                        copied.message_id,)
                    return True
                except RetryAfter as exc:
                    delay = getattr(exc, "retry_after", 1)
                    if hasattr(delay, "total_seconds"):
                        delay = delay.total_seconds()
                    await asyncio.sleep(float(delay) + 0.2)
                except (Forbidden, TelegramError):
                    logger.exception(
                        "Ошибка копирования рассылки %s в чат %s",
                        broadcast_id,
                        chat_id,)
                    return False
    for target in targets:
        chat_id = int(target["chat_id"])
        for source_message in messages:
            if await copy_one(chat_id, source_message):
                sent_count += 1
            else:
                failed_count += 1
    context.user_data.pop("broadcast_mode", None)
    context.user_data.pop("broadcast_messages", None)
    await update.effective_message.reply_text(
        f"Рассылка №{broadcast_id} завершена.\n"
        f"Успешных отправок: {sent_count}\n"
        f"Ошибок отправки: {failed_count}\n"
        f"Удалить отправленные сообщения: /delbroadcast {broadcast_id}")


def normalize_collection_name(name: Optional[str]) -> str:
    if not name: return ""
    return name.strip().upper()


def decode_collection_short_token(token: str) -> str:
    return SHORT_TO_COLLECTION_MAP.get(token, token)


async def safe_edit_message_text(query, text, reply_markup=None):
    try:
        return await query.edit_message_text(
            text=text,
            reply_markup=reply_markup,
            parse_mode=ParseMode.HTML, )
    except BadRequest as exc:
        if "message is not modified" in str(exc).lower():
            return None
        raise


def to_roman(num):
    if not isinstance(num, int) or not (0 < num < 4000):
        raise ValueError("Число должно быть целым от 1 до 3999")
    roman_map = OrderedDict()
    roman_map[1000] = "M"
    roman_map[900] = "CM"
    roman_map[500] = "D"
    roman_map[400] = "CD"
    roman_map[100] = "C"
    roman_map[90] = "XC"
    roman_map[50] = "L"
    roman_map[40] = "XL"
    roman_map[10] = "X"
    roman_map[9] = "IX"
    roman_map[5] = "V"
    roman_map[4] = "IV"
    roman_map[1] = "I"
    roman_numeral = ""
    for value, symbol in roman_map.items():
        while num >= value:
            roman_numeral += symbol
            num -= value
    return roman_numeral


async def safe_delete_message(query, context):
    try:
        await query.message.delete()
        return True
    except BadRequest as e:
        error_text = str(e).lower()
        if "message to delete not found" in error_text:
            logger.info("Сообщение уже удалено.")
        else:
            logger.warning("Не удалось удалить сообщение: %s", e)
        return False
    except Exception:
        logger.exception("Непредвиденная ошибка удаления сообщения")
        return False


def format_first_card_date_iso(iso_str: Optional[str]) -> str:
    if not iso_str:
        return "—"
    try:
        try:
            dt = date_parser.parse(iso_str)
        except Exception:
            dt = datetime.fromisoformat(iso_str)
        return dt.strftime("%d.%m.%Y %H:%M")
    except Exception:
        return "—"


for i in range(1, NUM_PHOTOS + 1):
    if i not in PHOTO_DETAILS:
        PHOTO_DETAILS[i] = {"path": os.path.join(PHOTO_BASE_PATH, f"{i}.jpg"),
                            "caption": f"Лависка номер {i}. Пока без уникальной подписи."}


def get_current_calendar_season_id(now: datetime) -> str:
    if now.month in (3, 4, 5):
        return f"{now.year}_SPRING"
    if now.month in (6, 7, 8):
        return f"{now.year}_SUMMER"
    if now.month in (9, 10, 11):
        return f"{now.year}_AUTUMN"
    winter_year = now.year if now.month == 12 else now.year - 1
    return f"{winter_year}_WINTER"


def get_season_table_name(season_number: int) -> str:
    season_number = int(season_number)
    if season_number < 1:
        raise ValueError("Номер сезона должен быть положительным")
    return f"season_{season_number}"


def create_season_table(conn, season_number: int):
    table_name = get_season_table_name(season_number)
    with conn.cursor() as cursor:
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                id BIGSERIAL PRIMARY KEY,
                bot_user_id BIGINT,
                telegram_user_id BIGINT NOT NULL,
                telegram_username TEXT,
                nickname TEXT NOT NULL DEFAULT 'моблер',

                season_stars INTEGER NOT NULL DEFAULT 0,
                max_stars INTEGER NOT NULL DEFAULT 0,
                stars_all_time INTEGER NOT NULL DEFAULT 0,

                season_games INTEGER NOT NULL DEFAULT 0,
                season_wins INTEGER NOT NULL DEFAULT 0,
                season_points INTEGER NOT NULL DEFAULT 0,

                cards_total INTEGER NOT NULL DEFAULT 0,
                cards_unique INTEGER NOT NULL DEFAULT 0,

                final_rank TEXT,
                saved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

                UNIQUE (telegram_user_id) )  """)


def save_season_snapshot(conn, season_number: int):
    table_name = get_season_table_name(season_number)
    create_season_table(conn, season_number)
    with conn.cursor() as cursor:
        cursor.execute(f"""
            INSERT INTO {table_name} (
                bot_user_id,
                telegram_user_id,
                telegram_username,
                nickname,
                season_stars,
                max_stars,
                stars_all_time,
                season_games,
                season_wins,
                season_points,
                cards_total,
                cards_unique,
                final_rank
            )
            SELECT
                u.bot_user_id,
                u.user_id,
                u.telegram_username,
                COALESCE(NULLIF(u.nickname, ''), 'моблер'),
                COALESCE(u.stars, 0),
                COALESCE(u.max_stars, 0),
                COALESCE(u.stars_all_time, 0),
                COALESCE(u.vseregnyt, 0),
                COALESCE(u.season_reg_success, 0),
                COALESCE(u.points, 0),
                COALESCE(c.cards_total, 0),
                COALESCE(c.cards_unique, 0),
                COALESCE(u.stars, 0)::TEXT
            FROM moba_users u
            LEFT JOIN (
                SELECT
                    user_id,
                    COUNT(*) AS cards_total,
                    COUNT(DISTINCT card_id) AS cards_unique
                FROM moba_inventory
                GROUP BY user_id
            ) c ON c.user_id = u.user_id
            WHERE
                COALESCE(u.vseregnyt, 0) > 0
                OR COALESCE(u.stars, 0) > 0
            ON CONFLICT (telegram_user_id) DO UPDATE SET
                bot_user_id = EXCLUDED.bot_user_id,
                telegram_username = EXCLUDED.telegram_username,
                nickname = EXCLUDED.nickname,
                season_stars = EXCLUDED.season_stars,
                max_stars = EXCLUDED.max_stars,
                stars_all_time = EXCLUDED.stars_all_time,
                season_games = EXCLUDED.season_games,
                season_wins = EXCLUDED.season_wins,
                season_points = EXCLUDED.season_points,
                cards_total = EXCLUDED.cards_total,
                cards_unique = EXCLUDED.cards_unique,
                final_rank = EXCLUDED.final_rank,
                saved_at = NOW()
        """)


async def register_star_payment_command(
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,):
    if not update.effective_user or update.effective_user.id != ADMIN_ID:
        await update.effective_message.reply_text("⛔️ Команда доступна только администратору.")
        return
    if len(context.args) != 4:
        await update.effective_message.reply_text(
            "Формат:\n"
            "/registerstar <user_id> <charge_id> <payload> <amount>\n"
            "Пример: /registerstar 123456789 CHARGE_ID diamonds_50 10" )
        return

    try:
        user_id = int(context.args[0])
        charge_id = context.args[1]
        payload = context.args[2]
        amount = int(context.args[3])
    except ValueError:
        await update.effective_message.reply_text(
            "user_id и amount должны быть числами." )
        return
    try:
        await asyncio.to_thread(
            save_star_payment,
            user_id,
            charge_id,
            payload,
            amount,
            "XTR",  )
    except Exception:
        logger.exception("Не удалось вручную зарегистрировать Stars-платёж")
        await update.effective_message.reply_text(
            "Не удалось сохранить платёж. Проверь, что таблица star_payments создана.")
        return
    await update.effective_message.reply_text(
        "✅ Платёж записан. Теперь можно выполнить:\n"
        f"/refundstars {charge_id}" )


async def refund_stars_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id != ADMIN_ID:
        await update.effective_message.reply_text("⛔️ Команда доступна только администратору.")
        return
    if not context.args:
        await update.effective_message.reply_text(
            "Использование: /refundstars <telegram_payment_charge_id>")
        return
    charge_id = context.args[0]
    payment_info = await asyncio.to_thread(get_star_payment, charge_id)
    if not payment_info:
        await update.effective_message.reply_text(
            "Платёж не найден. Проверь charge ID: он должен быть сохранён ботом после успешной оплаты." )
        return
    user_id, payload, refunded = payment_info
    if refunded:
        await update.effective_message.reply_text("Этот платёж уже возвращён.")
        return
    url = f"https://api.telegram.org/bot{context.bot.token}/refundStarPayment"
    try:
        async with httpx.AsyncClient(timeout=20.0) as client:
            response = await client.post(
                url,
                json={
                    "user_id": user_id,
                    "telegram_payment_charge_id": charge_id, }, )
            result = response.json()
    except Exception as exc:
        logger.error("Ошибка запроса возврата Stars: %s", type(exc).__name__)
        await update.effective_message.reply_text(
            "Не удалось связаться с Telegram. Платёж не помечен как возвращённый.")
        return
    if not result.get("ok"):
        logger.error("Telegram отклонил возврат Stars: %s", result.get("description"))
        await update.effective_message.reply_text(
            f"Telegram не выполнил возврат: {result.get('description', 'неизвестная ошибка')}" )
        return
    marked = await asyncio.to_thread(mark_star_payment_refunded, charge_id)
    if not marked:
        logger.error("Stars returned, but payment status was not updated: charge_id=%s", charge_id)
        await update.effective_message.reply_text(
            "Telegram подтвердил возврат, но не удалось обновить статус в базе. Не запускай возврат повторно; проверь запись вручную." )
        return
    logger.info(
        "Admin %s refunded Stars payment for user %s, payload=%s",
        update.effective_user.id,
        user_id,
        payload,)
    await update.effective_message.reply_text(
        f"✅ Возврат Stars выполнен.\nПользователь: {user_id}\nПлатёж: {charge_id}" )

async def notify_season_changed(  context, old_season: int,new_season: int,trigger_id: str):
    if not context or not getattr(context, "bot", None):
        return
    text = ("🔄 <b>Сезон MOBA изменён</b>\n\n"
        f"Предыдущий сезон: <b>{old_season}</b>\n"
        f"Новый сезон: <b>{new_season}</b>\n"
        f"Период: <code>{html.escape(trigger_id)}</code>\n\n"
        "Сезонные звёзды, игры и победы игроков сброшены.\n"
        "Карты, общие очки и общие рекорды сохранены." )
    try:
        await context.bot.send_message(chat_id=NOTIFY_LOG_CHAT_ID, message_thread_id=NOTIFY_LOG_THREAD_ID, text=text,  parse_mode=ParseMode.HTML,  disable_web_page_preview=True, )
        logger.info( "Уведомление о смене сезона отправлено: %s -> %s",  old_season, new_season,)
    except Exception:
        logger.exception("Не удалось отправить уведомление о смене сезона")

async def check_season_reset(context=None):
    now = datetime.now(timezone.utc)
    conn = None
    try:
        conn = get_db_connection()

        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT pg_advisory_xact_lock(%s)",
                (92734125,)
            )
            cursor.execute("""
                SELECT value
                FROM system_settings
                WHERE key = 'season_number'
            """)
            row = cursor.fetchone()
            current_season = int(row[0]) if row and row[0] else 1
            cursor.execute("""
                SELECT value
                FROM system_settings
                WHERE key = 'last_monthly_trigger_season'
            """)
            row = cursor.fetchone()
            last_trigger = row[0] if row else None
            trigger_id = get_current_calendar_season_id(now)
            if not last_trigger:
                cursor.execute("""
                    INSERT INTO system_settings (key, value)
                    VALUES ('season_number', %s)
                    ON CONFLICT (key)
                    DO UPDATE SET value = EXCLUDED.value
                """, (str(current_season),))
                cursor.execute("""
                    INSERT INTO system_settings (key, value)
                    VALUES ('last_monthly_trigger_season', %s)
                    ON CONFLICT (key)
                    DO UPDATE SET value = EXCLUDED.value
                """, (trigger_id,))
                cursor.execute("""
                    INSERT INTO system_settings (key, value)
                    VALUES ('current_active_display_season_id', %s)
                    ON CONFLICT (key)
                    DO UPDATE SET value = EXCLUDED.value
                """, (f"{current_season} сезон",))
                conn.commit()
                logger.info(
                    "Сезонная система инициализирована: сезон %s",
                    current_season )
                return

            if last_trigger == trigger_id:
                conn.commit()
                return
            save_season_snapshot(conn, current_season)
            cursor.execute("""UPDATE moba_users
                SET stars = CASE
                        WHEN stars >= 212 THEN 88
                        WHEN stars >= 113 THEN 63
                        WHEN stars >= 88 THEN 38
                        WHEN stars >= 63 THEN 22
                        ELSE 0
                    END, vseregnyt = 0,season_reg_success = 0 """)
            next_season = current_season + 1
            season_changed_from = current_season
            season_changed_to = next_season

            cursor.execute("""
                INSERT INTO system_settings (key, value)
                VALUES ('season_number', %s)
                ON CONFLICT (key)
                DO UPDATE SET value = EXCLUDED.value
            """, (str(next_season),))

            cursor.execute("""
                INSERT INTO system_settings (key, value)
                VALUES ('last_monthly_trigger_season', %s)
                ON CONFLICT (key)
                DO UPDATE SET value = EXCLUDED.value """, (trigger_id,))

            cursor.execute("""  INSERT INTO system_settings (key, value)
                VALUES ('current_active_display_season_id', %s)
                ON CONFLICT (key)
                DO UPDATE SET value = EXCLUDED.value  """, (f"{int_to_roman(next_season)} SEASON",))

        conn.commit()
        await notify_season_changed(   context=context, old_season=season_changed_from, new_season=season_changed_to, trigger_id=trigger_id,)
        logger.info( "Сезон %s сохранён в %s. Начался сезон %s",  current_season, get_season_table_name(current_season), next_season )
    except Exception:
        if conn:
            conn.rollback()
        logger.exception("Ошибка сохранения и сброса сезона")
    finally:
        if conn:
            conn.close()


def get_next_season_reset(now: datetime | None = None) -> datetime:
    if now is None:
        now = datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    m = now.month
    if m == 12:
        return datetime(now.year + 1, 3, 1, 0, 0, 0, tzinfo=timezone.utc)
    elif m in (1, 2):
        return datetime(now.year, 3, 1, 0, 0, 0, tzinfo=timezone.utc)
    elif m in (3, 4, 5):
        return datetime(now.year, 6, 1, 0, 0, 0, tzinfo=timezone.utc)
    elif m in (6, 7, 8):
        return datetime(now.year, 9, 1, 0, 0, 0, tzinfo=timezone.utc)
    else:
        return datetime(now.year, 12, 1, 0, 0, 0, tzinfo=timezone.utc)


def format_time_until_season_end() -> str:
    now = datetime.now(timezone.utc)
    next_reset = get_next_season_reset(now)
    diff = next_reset - now
    total_seconds = max(0, int(diff.total_seconds()))
    days, remainder = divmod(total_seconds, 86400)
    hours, remainder = divmod(remainder, 3600)
    minutes = remainder // 60
    if days > 0:
        return f"{days} дн. {hours} ч. {minutes} мин."
    if hours > 0:
        return f"{hours} ч. {minutes} мин."
    return f"{minutes} мин."


async def delete_message_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    try:
        await query.message.delete()
    except Exception as e:
        logger.warning(f"Не удалось удалить сообщение: {e}")


async def manual_reset_season_command(
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,):
    user_id = update.effective_user.id
    if user_id != ADMIN_ID:
        await update.effective_message.reply_text(
            "❌ У вас нет прав для выполнения этой команды."  )
        return
    if not context.args or context.args[0].lower() != "подтверждаю":
        await update.effective_message.reply_text(
            "⚠️ <b>Ручной сброс сезона</b>\n\n"
            "Бот сохранит данные участников в отдельную таблицу "
            "и сбросит сезонные звёзды, игры и победы у всех игроков.\n\n"
            "Общие звёзды, рекорды и карты останутся.\n\n"
            "Для подтверждения отправь:\n"
            "<code>/reset_season подтверждаю</code>",
            parse_mode=ParseMode.HTML, )
        return
    conn = None
    committed = False
    try:
        conn = get_db_connection()
        with conn.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock(%s)",
                (92734125,), )

            cursor.execute( "SELECT value FROM system_settings WHERE key = 'season_number'" )
            row = cursor.fetchone()
            if not row or not row[0]:
                raise ValueError( "В system_settings не указан season_number. "
                    "Сброс отменён.")
            current_season = int(row[0])
            if current_season < 1:
                raise ValueError("Некорректный номер сезона")
            table_name = f"season_{current_season}"
            cursor.execute(
                "SELECT to_regclass(%s)",
                (f"public.{table_name}",),)
            save_season_snapshot(conn, current_season)
            cursor.execute(
                "SELECT to_regclass(%s)",
                (f"public.{table_name}",),)
            if cursor.fetchone()[0] is None:
                raise RuntimeError(
                    f"Таблица {table_name} не была создана")
            cursor.execute(""" UPDATE moba_users
                SET stars = CASE
                        WHEN stars >= 212 THEN 88
                        WHEN stars >= 113 THEN 63
                        WHEN stars >= 88 THEN 38
                        WHEN stars >= 63 THEN 22
                        ELSE 0
                    END, vseregnyt = 0, season_reg_success = 0  """)
            next_season = current_season + 1
            trigger_id = get_current_calendar_season_id(
                datetime.now(timezone.utc)    )
            settings = ( ("season_number", str(next_season)),
                ("current_active_display_season_id", f"{next_season} сезон"),
                ("last_monthly_trigger_season", trigger_id), )
            for key, value in settings:
                cursor.execute("""
                    INSERT INTO system_settings (key, value)
                    VALUES (%s, %s)
                    ON CONFLICT (key)
                    DO UPDATE SET value = EXCLUDED.value
                """, (key, value))
        conn.commit()
        committed = True
        logger.info(
            "Администратор %s сохранил сезон %s в %s и начал сезон %s",
            user_id, current_season, table_name, next_season, )
    except Exception:
        if conn and not committed:
            conn.rollback()
        logger.exception("Ошибка ручного сброса сезона")
        await update.effective_message.reply_text(
            "❌ Не удалось сохранить и сбросить сезон. "
            "Проверь логи бота; повторно команду пока не запускай." )
        return
    finally:
        if conn:
            conn.close()
    await update.effective_message.reply_text(
        f"✅ Сезон <b>{current_season}</b> сохранён "
        f"в таблицу <code>{table_name}</code>.\n"
        f"🏆 Начался сезон <b>{next_season}</b>.\n\n"
        "Сезонные звёзды, игры и победы сброшены; "
        "карты и общие рекорды сохранены.",
        parse_mode=ParseMode.HTML, )


async def reset_all_cards_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id != ADMIN_ID:
        await update.message.reply_text("❌ У вас нет прав для выполнения этой команды.")
        return
    if not context.args or context.args[0].lower() != "подтверждаю":
        await update.message.reply_text(
            "⚠️ <b>ВНИМАНИЕ! Вы собираетесь УДАЛИТЬ ВСЕ КАРТЫ у абсолютно ВСЕХ пользователей.</b>\n\n"
            "Это действие полностью очистит инвентарь каждого игрока в базе данных. "
            "Его нельзя будет отменить!\n\n"
            "Если вы абсолютно уверены, отправьте команду строго в таком виде:\n"
            "<code>/reset_all_cards подтверждаю</code>",
            parse_mode=ParseMode.HTML )
        return
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("TRUNCATE TABLE moba_inventory CASCADE;")
        cursor.execute("UPDATE moba_users SET points = 0;")
        conn.commit()
        await update.message.reply_text(
            "✅ <b>База данных успешно очищена!</b>\n\n"
            "• Все карты всех пользователей стерты.\n"
            "• Рейтинговые очки (points) сброшены в 0.\n"
            "• Игроки могут начать собирать новые, чистые карты!",
            parse_mode=ParseMode.HTML )
        logger.info(f"Администратор {user_id} полностью очистил таблицу инвентаря moba_inventory.")
    except Exception as e:
        logger.error(f"Ошибка при полной очистке карт: {e}", exc_info=True)
        if conn:
            conn.rollback()
        await update.message.reply_text("❌ Произошла критическая ошибка при очистке таблиц базы данных.")
    finally:
        if conn:
            conn.close()


def generate_card_stats(rarity: str, card_info: dict, is_repeat: bool = False) -> dict:
    stats_range = RARITY_STATS.get(rarity, RARITY_STATS["regular card"])
    gained_bo = random.randint(stats_range["min_bo"], stats_range["max_bo"])
    gained_points = card_info.get("points")
    if gained_points is None:
        gained_points = stats_range["points"]
    dia_reward = DIAMONDS_REWARD_BASE.get(rarity.lower(), 10)
    raw_collection_name = card_info.get("collection", "").strip()
    collection_name_lower = raw_collection_name.lower()
    excluded_collection_names = ["", "common", "обычная", "none"]
    is_real_collection = raw_collection_name and collection_name_lower not in excluded_collection_names
    if is_real_collection:
        dia_reward += COLLECTION_BONUS
    if is_repeat:
        dia_reward *= REPEAT_DIAMOND_MULTIPLIER
    return {
        "bo": gained_bo,
        "points": gained_points,
        "diamonds": dia_reward}


def is_recent_callback(user_id: int, key: str, window: float = DEBOUNCE_SECONDS) -> bool:
    now = time.time()
    current = _CALLBACK_LAST_TS.get((user_id, key), 0.0)
    if now - current < window:
        _CALLBACK_LAST_TS[(user_id, key)] = now
        return True
    _CALLBACK_LAST_TS[(user_id, key)] = now
    return False


def check_menu_owner(func):
    @wraps(func)
    async def wrapper(update: Update, context: CallbackContext, *args, **kwargs):
        query = update.callback_query
        if not query:
            return await func(update, context, *args, **kwargs)
        current_user_id = query.from_user.id
        message_id = query.message.message_id
        chat_id = query.message.chat_id
        owner_id = NOTEBOOK_MENU_OWNERSHIP.get((chat_id, message_id))
        if owner_id is None:
            pass
        elif owner_id != current_user_id:
            await query.answer("Это не ваше меню!!!", show_alert=True)
            return
        return await func(update, context, *args, **kwargs)
    return wrapper


def get_rank_info(stars):
    if stars <= 0:
        return "Игрок AFK в этом сезоне", ""  # Возвращаем 2 значения
    rank_configs = [
        ("Воин", 3, 3),  # 1-9 звезды
        ("<tg-emoji emoji-id='5267151710593265040'>🔥</tg-emoji> Элита", 3, 4),  # 10-21 звезды
        ("<tg-emoji emoji-id='5267429028041636568'>🔥</tg-emoji> Мастер", 4, 4),  # 22-37 звезды
        ("<tg-emoji emoji-id='5267059523415225779'>🔥</tg-emoji> Грандмастер", 5, 5),  # 38-62 звезды
        ("<tg-emoji emoji-id='5269377925286766154'>🔥</tg-emoji> Эпик", 5, 5),  # 63-87 звезды
        ("<tg-emoji emoji-id='5269274562603820885'>🔥</tg-emoji> Легенда", 5, 5)   ]
    current_threshold = 0
    for name, divs, stars_per_div in rank_configs:
        rank_total_stars = divs * stars_per_div
        if stars <= current_threshold + rank_total_stars:
            stars_in_rank = stars - current_threshold
            div_index = (stars_in_rank - 1) // stars_per_div
            div_number = divs - div_index
            stars_left = ((stars_in_rank - 1) % stars_per_div) + 1
            return f"{name} {div_number}", f"{stars_left}⭐️"
        current_threshold += rank_total_stars
    mythic_stars = stars - 112
    if mythic_stars < 25:
        return "<tg-emoji emoji-id='5269329061443841838'>🔥</tg-emoji> Мифический", f"{mythic_stars}⭐️"
    elif mythic_stars < 50:
        return "<tg-emoji emoji-id='5267258784127956358'>🔥</tg-emoji> Мифическая Честь", f"{mythic_stars}⭐️"
    elif mythic_stars < 100:
        return "<tg-emoji emoji-id='5269238222885531451'>🔥</tg-emoji> Мифическая Слава", f"{mythic_stars}⭐️"
    else:
        return "<tg-emoji emoji-id='5267206230908124361'>🔥</tg-emoji> Мифический Бессмертный", f"{mythic_stars}⭐️"


async def grant_premium_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id != ADMIN_ID:
        await update.message.reply_text("❌ У вас нет прав для выполнения этой команды.")
        return
    if not context.args or len(context.args) < 1:
        await update.message.reply_text(
            "ℹ️ <b>Выдача Premium статуса:</b>\n"
            "<code>/grant_prem &lt;ID_пользователя&gt; &lt;кол-во_дней/lifetime&gt;</code>\n\n"
            "<i>Примеры:</i>\n"
            "• <code>/grant_prem 123456789 30</code> — выдать на 30 дней\n"
            "• <code>/grant_prem 123456789 lifetime</code> — сделать премиум вечным",
            parse_mode=ParseMode.HTML)
        return
    try:
        target_id = int(context.args[0])
    except ValueError:
        await update.message.reply_text("❌ ID пользователя должен состоять только из цифр.")
        return
    days_arg = context.args[1].lower() if len(context.args) > 1 else "30"
    target_user = await asyncio.to_thread(get_moba_user, target_id)
    if not target_user:
        await update.message.reply_text("❌ Не удалось найти или создать профиль для этого ID.")
        return
    now = datetime.now(timezone.utc)
    if days_arg in ("lifetime", "вечный", "вечно"):
        premium_until = datetime(2099, 1, 1, tzinfo=timezone.utc)
        display_duration = "навсегда (вечный) ♾️"
    else:
        try:
            days = int(days_arg)
            if days <= 0:
                raise ValueError
        except ValueError:
            await update.message.reply_text("❌ Количество дней должно быть целым положительным числом или 'lifetime'.")
            return
        current_prem = target_user.get("premium_until")
        if current_prem and current_prem > now:
            premium_until = current_prem + timedelta(days=days)
        else:
            premium_until = now + timedelta(days=days)
        display_duration = f"{days} дней (до {premium_until.strftime('%d.%m.%Y %H:%M')} UTC)"
    target_user["premium_until"] = premium_until
    await asyncio.to_thread(save_moba_user, target_user)
    target_nickname = html.escape(target_user.get('nickname', 'моблер'))
    await update.message.reply_text(
        f"✅ <b>Премиум успешно выдан!</b>\n\n"
        f"• Пользователь: <code>{target_id}</code> (Ник: <i>{target_nickname}</i>)\n"
        f"• Срок действия: <b>{display_duration}</b>",
        parse_mode=ParseMode.HTML)
    try:
        await context.bot.send_message(
            chat_id=target_id,
            text=f"🚀 <b>Вам выдан Premium статус!</b>\n\n"
                 f"Срок действия: <b>{display_duration}</b>.\n"
                 f"Проверьте свой профиль в /account! Спасибо, что играете с нами! ❤️",
            parse_mode=ParseMode.HTML)
    except Exception as e:
        logger.warning(f"Не удалось отправить уведомление пользователю {target_id} в личку: {e}")


def get_mastery_info(reg_total):
    levels = [
        (0, ""),
        (100, ""),
        (200, ""),
        (400, ""),
        (700, ""),
        (1000, ""),
        (2000, ""),
        (3500, ""),
        (5000, ""),
        (10000, ""), ]
    current_title = ""
    next_threshold = 100
    for i in range(len(levels)):
        threshold, title = levels[i]
        if reg_total >= threshold:
            current_title = title
            if i + 1 < len(levels):
                next_threshold = levels[i + 1][0]
            else:
                next_threshold = None  
        else:
            break
    return current_title, next_threshold


async def regnut_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.message.text: return
    if update.message.text.lower().strip() != "регнуть": return
    user = get_moba_user(update.effective_user.id)
    now = time.time()
    if now - user.get("last_reg_time", 0) < 1200:
        wait = int(1200 - (now - user["last_reg_time"]))
        await update.message.reply_text(
            f"⏳ <b>Поиск матча</b>\n<blockquote>Катку можно регнуть через {wait // 60} мин {wait % 60} сек</blockquote>",
            parse_mode=ParseMode.HTML)
        return
    user["last_reg_time"] = now
    win_chance = 100 if user["stars"] < 2 else (65 if user["stars"] < 38 else 55)
    win = random.randint(1, 100) <= win_chance
    coins = random.randint(42, 97)
    user["coins"] += coins
    telegram_user = update.effective_user
    if telegram_user is None:
        return

    user_id = telegram_user.id
    user["reg_total"] = user.get("reg_total", 0) + 1
    user["vseregnyt"] = user.get("vseregnyt", 0) + 1
    if win:
        user["stars"] += 1
        user["reg_success"] = user.get("reg_success", 0) + 1
        user["season_reg_success"] = user.get("season_reg_success", 0) + 1
        user["stars_all_time"] += 1
        if user["stars"] > user["max_stars"]:
            user["max_stars"] = user["stars"]
        msg = random.choice(WIN_PHRASES)
        change = "⚡️ VICTORY!"
        rank_change_text = "<b>Текущий ранг повышен!</b>"
    else:
        if user.get("protection_active", 0) > 0:
            user["protection_active"] -= 1
            msg = "🛡 Защита сохранила вашу звезду!"
            change = "💢 DEFEAT!"
            rank_change_text = "Ранг сохранен!"
        else:
            if user["stars"] > 0:
                user["stars"] -= 1
            msg = random.choice(LOSE_PHRASES)
            change = "💢 DEFEAT!"
            rank_change_text = "<b>Текущий ранг понижен!</b>"
            
    rank_name, star_info = get_rank_info(user["stars"])
    save_moba_user(user) 
    hero_header, mastery_suffix = await apply_active_hero_regnut(user_id) 
    res = (   f"{hero_header}"
        f"<b>{change} {msg}</b>\n\n"
        f"<blockquote>{rank_change_text}{mastery_suffix}</blockquote>\n"
        f"<b><i>{rank_name} ({star_info})  "
        f"<tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  "
        f"БО + {coins}!</i></b>"  ) 
    await update.message.reply_text(  res, parse_mode=ParseMode.HTML )


async def id_detection_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.message.text or not update.effective_user:
        return
    user_id = update.effective_user.id
    text = update.message.text.strip()
    pattern = r"^[0-9]{1,10}\s*\([0-9]{1,6}\)$"
    if re.match(pattern, text):
        logger.info(f"ID обнаружен: {text} от пользователя {user_id}")
        normalized_id = re.sub(r"\s*\(", " (", text)
        context.user_data["temp_mlbb_id"] = normalized_id
    rich_html = (  f"<b>👾 Добавить айди {html.escape(normalized_id)} "
        "в профиль?</b>"
        "<tg-button-row>"
        f'<tg-button type="callback_data" '
        f'data="confirm_add_id:{user_id}" '
        'style="success">✅ Добавить</tg-button>'
        f'<tg-button type="callback_data" '
        f'data="cancel_add_id:{user_id}">'
        "❌ Отмена</tg-button>"
        "</tg-button-row>" )
    await send_rich_message( bot_token=context.bot.token,  chat_id=update.effective_chat.id,  html_content=rich_html, reply_to_message_id=update.message.message_id, message_thread_id=getattr(   update.message, "message_thread_id",  None,)  )



async def confirm_id_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user:
        return
    user_id = query.from_user.id
    if ":" in query.data:
        owner_id = int(query.data.split(":", 1)[1])
        if user_id != owner_id:
            await query.answer("❌ Это меню открыл другой игрок.", show_alert=True)
            return
    await query.answer()
    user = await asyncio.to_thread(get_moba_user, user_id)
    if user is None:
        await query.edit_message_text("Произошла ошибка: не удалось найти ваш профиль.")
        return
    new_game_id = context.user_data.get("temp_mlbb_id")
    if new_game_id:
        user["game_id"] = new_game_id
        await asyncio.to_thread(save_moba_user, user)
        await query.edit_message_text("👾 <b>Твой GAME ID обновлен! Проверь профиль</b>",
            parse_mode=ParseMode.HTML, )
        context.user_data.pop("temp_mlbb_id", None)
    else:
        await query.edit_message_text("❌ Произошла ошибка. Не удалось найти GAME ID для сохранения. Попробуйте отправить ID еще раз.")


async def cancel_id_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user:
        return
    if ":" not in query.data:
        await query.answer("❌ Устаревшая кнопка.", show_alert=True)
        return
    owner_id = int(query.data.split(":", 1)[1])
    if query.from_user.id != owner_id:
        await query.answer("❌ Это меню открыл другой игрок.", show_alert=True)
        return
    await query.answer()
    context.user_data.pop("temp_mlbb_id", None)
    await query.edit_message_text("❌ Добавление GAME ID отменено.")


def get_gameworld_chat_settings(chat_id: int) -> dict:
    if chat_id in GAMEWORLD_SETTINGS:
        return GAMEWORLD_SETTINGS[chat_id]
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""  CREATE TABLE IF NOT EXISTS gameworld_settings (
                    chat_id BIGINT PRIMARY KEY,
                    difficulty TEXT DEFAULT 'сложно',
                    mode TEXT DEFAULT 'words',
                    timer INTEGER DEFAULT 10,
                    lock_difficulty BOOLEAN DEFAULT FALSE,
                    lock_mode BOOLEAN DEFAULT FALSE,
                    lock_timer BOOLEAN DEFAULT FALSE  ); """)
            conn.commit()
            cur.execute("SELECT difficulty, mode, timer, lock_difficulty, lock_mode, lock_timer FROM gameworld_settings WHERE chat_id = %s;", (chat_id,))
            row = cur.fetchone()
            if row:
                settings = { "difficulty": row[0],
                    "mode": row[1],
                    "timer": row[2],
                    "lock_difficulty": row[3],
                    "lock_mode": row[4],
                    "lock_timer": row[5] }
            else:
                settings = {"difficulty": "легко",
                    "mode": "words",
                    "timer": 10,
                    "lock_difficulty": False,
                    "lock_mode": False,
                    "lock_timer": False }
                cur.execute("""INSERT INTO gameworld_settings (chat_id, difficulty, mode, timer)
                    VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING; """, (chat_id, settings["difficulty"], settings["mode"], settings["timer"]))
                conn.commit()
        GAMEWORLD_SETTINGS[chat_id] = settings
        return settings
    finally:
        conn.close()


def save_gameworld_chat_settings(chat_id: int, settings: dict):
    GAMEWORLD_SETTINGS[chat_id] = settings
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(""" UPDATE gameworld_settings
                SET difficulty = %s, mode = %s, timer = %s,
                    lock_difficulty = %s, lock_mode = %s, lock_timer = %s
                WHERE chat_id = %s;""", (settings["difficulty"], settings["mode"], settings["timer"],
                  settings["lock_difficulty"], settings["lock_mode"], settings["lock_timer"], chat_id))
            conn.commit()
    finally:
        conn.close()

def normalize_gameworld_text(txt: str) -> str:
    return txt.strip()

def is_gameworld_answer_correct(answer: str, original_word: str) -> bool:
    answer = answer.strip()
    allowed_answers = {  original_word.upper(),  original_word.lower(),  }
    return answer in allowed_answers


def build_gameworld_settings_keyboard(settings: dict) -> InlineKeyboardMarkup:
    diff_labels = {"легко": "Легко", "нормально": "Нормально", "сложно": "Сложно", "хард": "Хард"}
    mode_labels = {"words": "Слова", "phrases": " Словосочетания"}
    lock_diff_icon = "🔒" if settings["lock_difficulty"] else "🔓"
    lock_mode_icon = "🔒" if settings["lock_mode"] else "🔓"
    lock_timer_icon = "🔒" if settings["lock_timer"] else "🔓"
    kb = [[ InlineKeyboardButton(f"{diff_labels.get(settings['difficulty'], 'Сложно')}", callback_data="gw_toggle_diff"),
         InlineKeyboardButton(lock_diff_icon, callback_data="gw_lock_diff") ],
        [InlineKeyboardButton(f"{mode_labels.get(settings['mode'], 'Слова')}", callback_data="gw_toggle_mode"),
        InlineKeyboardButton(lock_mode_icon, callback_data="gw_lock_mode") ],
        [ InlineKeyboardButton(f"{settings['timer']} сек", callback_data="gw_toggle_timer"),
          InlineKeyboardButton(lock_timer_icon, callback_data="gw_lock_timer") ] ]
    return InlineKeyboardMarkup(kb)


def build_gameworld_settings_rich_html(settings: dict, is_private: bool = False ) -> str:
    difficulty_labels = {  "легко": "Легко", "нормально": "Нормально",   "сложно": "Сложно", "хард": "Хард",}
    mode_labels = { "words": "Слова", "phrases": " Словосочетания", }
    mode_labels = {  "words": " Слова",  "phrases": " Словосочетания", }

    difficulty = difficulty_labels.get(  settings.get("difficulty", "легко"),   "Легко",  )
    mode = mode_labels.get(  settings.get("mode", "words"),   " Слова", )
    timer = settings.get("timer", 10)
    def lock_button(field: str, locked: bool) -> str:
        if is_private:
            return ""

        icon = "🔒" if locked else "🔓"
        style = ' style="danger"' if locked else ""

        return ( f'<tg-button type="callback_data" '
            f'data="gw_lock_{field}"{style}>{icon}</tg-button>' )

    if is_private:
        hint = "Нажимай на кнопку, чтобы изменить настройку."
    else:
        hint = ( "Нажимай на настройку слева, чтобы изменить её.<br>"
            "Замочек справа запрещает изменение настройки в этом чате." )

    return ("<b>⚙️ Настройки игры «Тайп спринт»</b>"
        f"<blockquote>{hint}</blockquote>"
        "<tg-button-row>"
        '<tg-button type="callback_data" data="gw_toggle_diff">'
        f"{difficulty}</tg-button>"
        f'{lock_button("diff", bool(settings.get("lock_difficulty")))}'
        "</tg-button-row>"
        "<tg-button-row>"
        '<tg-button type="callback_data" data="gw_toggle_mode">'
        f" {mode}</tg-button>"
        f'{lock_button("mode", bool(settings.get("lock_mode")))}'
        "</tg-button-row>"
        "<tg-button-row>"
        '<tg-button type="callback_data" data="gw_toggle_timer">'
        f" {timer} сек</tg-button>"
        f'{lock_button("timer", bool(settings.get("lock_timer")))}'
        "</tg-button-row>")


async def gameworld_settings_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.message:
        return
    user_id = query.from_user.id
    chat_id = query.message.chat_id
    data = query.data or ""
    settings = await asyncio.to_thread(  get_gameworld_chat_settings,  chat_id,  )
    lock_field_map = {  "diff": "lock_difficulty", "difficulty": "lock_difficulty", "mode": "lock_mode", "timer": "lock_timer", }
    if data.startswith("gw_lock_"):
        if user_id != ADMIN_ID:
            await query.answer("Заблокировать настройку может только админ", show_alert=True)
            return
        field = data.replace("gw_lock_", "", 1)
        lock_key = lock_field_map.get(field)
        if not lock_key or lock_key not in settings:
            await query.answer("Неизвестная настройка.", show_alert=True)
            return
        settings[lock_key] = not settings[lock_key]
    elif data == "gw_toggle_diff":
        if settings.get("lock_difficulty") and user_id != ADMIN_ID:
            await query.answer("🔒 Сложность заблокирована админом", show_alert=True)
            return
        diff_cycle = ["легко", "нормально", "сложно", "хард"]
        current = settings.get("difficulty", "легко")
        if current not in diff_cycle:
            current = "легко"
        settings["difficulty"] = diff_cycle[(diff_cycle.index(current) + 1) % len(diff_cycle)]
    elif data == "gw_toggle_mode":
        if settings.get("lock_mode") and user_id != ADMIN_ID:
            await query.answer("🔒 Тип задания заблокирован админом", show_alert=True)
            return
        mode_cycle = ["words", "phrases"]
        current = settings.get("mode", "words")
        if current not in mode_cycle:
            current = "words"
        settings["mode"] = mode_cycle[(mode_cycle.index(current) + 1) % len(mode_cycle)]
    elif data == "gw_toggle_timer":
        if settings.get("lock_timer") and user_id != ADMIN_ID:
            await query.answer("🔒 Время заблокировано админом", show_alert=True)
            return
        timer_cycle = [5, 10, 15]
        current = settings.get("timer", 10)
        if current not in timer_cycle:
            current = 10
        settings["timer"] = timer_cycle[(timer_cycle.index(current) + 1) % len(timer_cycle)]
    else:
        await query.answer("Неизвестная кнопка.", show_alert=True)
        return
    await asyncio.to_thread(save_gameworld_chat_settings, chat_id, settings)
    await query.answer()
    rich_html = build_gameworld_settings_rich_html(  settings, is_private=query.message.chat.type == "private",)
    try:
        await edit_rich_message( bot_token=context.bot.token,   chat_id=chat_id, message_id=query.message.message_id, html_content=rich_html, )
    except BadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            logger.exception("Ошибка обновления настроек GameWorld: %s", exc)


async def _delete_gameworld_countdown_msgs(bot, chat_id: int, session: dict):
    msgs = session.get("countdown_msgs") or []
    if not msgs:
        return
    session["countdown_msgs"] = []
    for m in msgs:
        try:
            msg_id = m.message_id if hasattr(m, "message_id") else (m.get("message_id") if isinstance(m, dict) else None)
            if msg_id:
                await bot.delete_message(chat_id=chat_id, message_id=msg_id)
        except Exception as e:
            logger.debug(f"Не удалось удалить сообщение таймера {m}: {e}")

        
async def gameworld_settings_command(update: Update,context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    message = update.effective_message
    if not chat or not message:
        return
    settings = await asyncio.to_thread(get_gameworld_chat_settings,chat.id, )
    rich_html = build_gameworld_settings_rich_html(    settings,   is_private=chat.type == "private", )
    sent = await send_rich_message( bot_token=context.bot.token, chat_id=chat.id, html_content=rich_html,reply_to_message_id=message.message_id,message_thread_id=getattr(message, "message_thread_id", None),)
    if sent and sent.get("message_id"): NOTEBOOK_MENU_OWNERSHIP[(chat.id, sent["message_id"])] = update.effective_user.id


def _credit_gameworld_scores(scores: dict):
    if not scores:
        return
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            for uid, uinfo in scores.items():
                cur.execute( "UPDATE moba_users SET coins = coins + %s WHERE user_id = %s;", (uinfo["points"], uid), )
        conn.commit()
    finally:
        conn.close()

def is_gameworld_answer_correct(answer: str, original_word: str) -> bool:
    answer = answer.strip()
    allowed = { original_word.lower(), original_word.capitalize(),   original_word.upper(),  }
    return answer in allowed



async def stop_gameworld_round(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    msg = update.effective_message
    user = update.effective_user
    if not chat or not msg or not user:
        return
    thread_id = getattr(msg, "message_thread_id", None)
    session_key = (chat.id, thread_id)
    session = ACTIVE_GAMEWORLD_ROUNDS.get(session_key)
    if not session:
        await msg.reply_text("Сейчас нет активной игры GameWorld.")
        return
    can_stop = (   (chat.type == "private" and chat.id == user.id)  or user.id == ADMIN_ID or user.id == session.get("starter_id") )
    if not can_stop and chat.type in ("group", "supergroup"):
        try:
            member = await context.bot.get_chat_member(chat.id, user.id)
            can_stop = member.status in ("administrator", "creator")
        except Exception:
            pass
    if not can_stop:
        await msg.reply_text("Остановить игру может только тот, кто её запустил, или администратор.")
        return
    ACTIVE_GAMEWORLD_ROUNDS.pop(session_key, None)
    task = session.get("task")
    if task and not task.done():
        task.cancel()
    await _delete_gameworld_countdown_msgs(context.bot, chat.id, session)
    if session.get("scores"):
        await asyncio.to_thread(_credit_gameworld_scores, session["scores"])
        await msg.reply_text( " <b>Игра остановлена!</b>\n"
            "<blockquote>Все БО, заработанные за уже угаданные слова, начислены игрокам.</blockquote>",parse_mode=ParseMode.HTML, )
    else:
        await msg.reply_text(" <b>Игра остановлена!</b>", parse_mode=ParseMode.HTML)

async def start_gameworld_round(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    chat = update.effective_chat
    msg = update.effective_message
    user = update.effective_user

    if not chat or not msg or not user:
        return

    thread_id = getattr(msg, "message_thread_id", None)
    session_key = (chat.id, thread_id)

    if session_key in ACTIVE_GAMEWORLD_ROUNDS:
        await msg.reply_text(
            "⏳ Игра в этом чате уже идёт!\n"
            "Остановить игру можно командой /stopgameworld."
        )
        return

    settings = await asyncio.to_thread(
        get_gameworld_chat_settings,
        chat.id,
    )

    diff = settings.get("difficulty", "легко")
    mode = settings.get("mode", "words")
    timer_val = int(settings.get("timer", 10))
    reward_per_word = GAMEWORLD_REWARDS.get(diff, 150)

    word_pool = (
        GAMEWORLD_DICTIONARY.get((mode, diff))
        or GAMEWORLD_DICTIONARY.get(("words", "легко"))
        or []
    )

    if not word_pool:
        await msg.reply_text(
            "❌ Для выбранных настроек пока нет слов."
        )
        return

    total_words_in_round = 10
    selected_words = random.sample(
        word_pool,
        min(total_words_in_round, len(word_pool)),
    )

    session = {
        "starter_id": user.id,
        "current_word_raw": "",
        "current_word_norm": "",
        "word_solved": False,
        "solved_event": asyncio.Event(),
        "countdown_msgs": [],
        "scores": {},
        "task": None,
        "total_words": len(selected_words),
        "solved_words": 0,
        "total_response_time": 0.0,
        "word_started_at": None,
        "difficulty": diff,
        "mode": mode,
        "timer": timer_val,
        "reward_per_word": reward_per_word,
    }

    ACTIVE_GAMEWORLD_ROUNDS[session_key] = session

    await msg.reply_text(
        f"🎮 <b>Игра «Спринт Слов» начинается!</b>\n"
        f"<blockquote>"
        f"Сложность: <b>{html.escape(diff.upper())}</b>\n"
        f"Режим: <b>{'Слова' if mode == 'words' else 'Словосочетания'}</b>\n"
        f"Время на слово: <b>{timer_val} сек.</b>\n"
        f"Награда за слово: <b>+{reward_per_word} <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji> <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  БО</b>\n"
        f"Всего слов: <b>{len(selected_words)}</b>"
        f"</blockquote>\n"
        "Приготовьтесь писать быстрее всех!",
        parse_mode=ParseMode.HTML,
    )

    async def run_game():
        try:
            await asyncio.sleep(2.5)

            for idx, raw_word in enumerate(selected_words, start=1):
                current_session = ACTIVE_GAMEWORLD_ROUNDS.get(session_key)

                if not current_session:
                    return

                current_session["current_word_raw"] = raw_word
                current_session["current_word_norm"] = raw_word
                current_session["word_solved"] = False
                current_session["word_started_at"] = monotonic()
                current_session["countdown_msgs"] = []

                current_session["solved_event"].clear()

                spaced_word = " ".join(raw_word.upper())

                await context.bot.send_message(
                    chat_id=chat.id,
                    message_thread_id=thread_id,
                    text=(
                        "Напиши следующее слово быстрее остальных!\n"
                        f"Осталось слов: "
                        f"<b>{len(selected_words) - idx + 1}</b>\n\n"
                        f"⌨️ <b>Слово {idx}</b>\n"
                        f"<code>{html.escape(spaced_word)}</code>"
                    ),
                    parse_mode=ParseMode.HTML,
                )

                step = 5
                elapsed = 0

                while elapsed < timer_val:
                    wait_sec = min(step, timer_val - elapsed)

                    try:
                        await asyncio.wait_for(
                            current_session["solved_event"].wait(),
                            timeout=wait_sec,
                        )
                        break
                    except asyncio.TimeoutError:
                        pass

                    elapsed += wait_sec

                    if current_session.get("word_solved"):
                        break

                    await _delete_gameworld_countdown_msgs(
                        context.bot,
                        chat.id,
                        current_session,
                    )

                    remaining = timer_val - elapsed

                    if remaining in (5, 10):
                        countdown_message = await context.bot.send_message(
                            chat_id=chat.id,
                            message_thread_id=thread_id,
                            text=f"— Осталось {remaining} секунд….",
                        )

                        current_session.setdefault(
                            "countdown_msgs",
                            [],
                        ).append(countdown_message)

                await _delete_gameworld_countdown_msgs(
                    context.bot,
                    chat.id,
                    current_session,
                )

                if not current_session.get("word_solved"):
                    await context.bot.send_message(
                        chat_id=chat.id,
                        message_thread_id=thread_id,
                        text=(
                            "⏰ <b>Время вышло!</b>\n"
                            "Никто не успел написать.\n"
                            f"Правильный ответ: "
                            f"<code>{html.escape(raw_word)}</code>"
                        ),
                        parse_mode=ParseMode.HTML,
                    )

                current_session["current_word_raw"] = ""
                current_session["current_word_norm"] = ""
                current_session["word_started_at"] = None

                await asyncio.sleep(2.5)

            ACTIVE_GAMEWORLD_ROUNDS.pop(session_key, None)

            await context.bot.send_message(
                chat_id=chat.id,
                message_thread_id=thread_id,
                text="🏁 <b>Раунд завершён!</b>",
                parse_mode=ParseMode.HTML,
            )

        except asyncio.CancelledError:
            await _delete_gameworld_countdown_msgs(
                context.bot,
                chat.id,
                session,
            )
            raise

        except Exception as error:
            logger.exception(
                "Ошибка игрового цикла GameWorld: %s",
                error,
            )

            await _delete_gameworld_countdown_msgs(
                context.bot,
                chat.id,
                session,
            )

            ACTIVE_GAMEWORLD_ROUNDS.pop(
                session_key,
                None,
            )

    session["task"] = asyncio.create_task(run_game())


async def get_user_chat_membership_status(user_id: int, chat_username: str, context: ContextTypes.DEFAULT_TYPE) -> bool:
    if not chat_username:
        return False
    try:
        chat_member = await context.bot.get_chat_member(f"@{chat_username}", user_id)
        return chat_member.status in ('member', 'creator', 'administrator')
    except Exception as e:
        logger.debug(f"Error checking chat membership for user {user_id} in @{chat_username}: {e}")
        return False


def get_moba_user(user_id):
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=DictCursor)
        cursor.execute("SELECT * FROM moba_users WHERE user_id = %s", (user_id,))
        user_data = cursor.fetchone()
        if not user_data:
            cursor.execute("INSERT INTO moba_users (user_id) VALUES (%s) RETURNING *", (user_id,))
            user_data = cursor.fetchone()
            conn.commit()
        user_dict = dict(user_data)
        user_dict.setdefault('nickname', 'моблер')
        user_dict.setdefault('game_id', None)
        user_dict.setdefault('server', None)
        user_dict.setdefault('points', 0)
        user_dict.setdefault('diamonds', 0)
        user_dict.setdefault('coins', 0)
        user_dict.setdefault('stars', 0)
        user_dict.setdefault('max_stars', 0)
        user_dict.setdefault('stars_all_time', 0)
        user_dict.setdefault('reg_total', 0)
        user_dict.setdefault('reg_success', 0)
        user_dict.setdefault('vseregnyt', 0)
        user_dict.setdefault('season_reg_success', 0)
        user_dict.setdefault('premium_until', None)
        user_dict['last_mobba_time'] = float(user_dict.get('last_mobba_time') or 0)
        user_dict['last_reg_time'] = float(user_dict.get('last_reg_time') or 0)
        user_dict.setdefault('protection_active', 0)
        user_dict.setdefault('luck_active', 0)
        user_dict.setdefault('pending_boosters', 0)
        user_dict['cards'] = get_user_inventory(user_id)
        return user_dict
    except Exception as e:
        logger.error(f"Ошибка БД в get_moba_user: {e}", exc_info=True)
        return None
    finally:
        if conn: conn.close()


def get_moba_leaderboard_paged(
        category: str,
        limit: int = 20,
        offset: int = 0,
        chat_id: Optional[int] = None,
) -> List[dict]:
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=DictCursor)
        join_clause = ""
        where_clause = ""
        params = []
        if chat_id is not None:
            join_clause = "JOIN moba_chat_activity mca ON u.user_id = mca.user_id"
            where_clause = "WHERE mca.chat_id = %s"
            params.append(chat_id)
        nickname_expr = "NULLIF(NULLIF(BTRIM(u.nickname), ''), 'моблер')"
        if category == "points":
            points_where = "WHERE u.points > 0" if chat_id is None else f"{where_clause} AND u.points > 0"
            sql = f"""
                SELECT {nickname_expr} AS nickname, u.telegram_username, u.points AS val, u.premium_until, u.user_id
                FROM moba_users u
                {join_clause}
                {points_where}
                ORDER BY u.points DESC NULLS LAST, u.user_id ASC
                LIMIT %s OFFSET %s
            """
        elif category == "cards":
            sql = f"""
                SELECT {nickname_expr} AS nickname, u.telegram_username, COUNT(i.id) AS val, u.premium_until, u.user_id
                FROM moba_users u
                INNER JOIN moba_inventory i ON u.user_id = i.user_id
                {join_clause}
                {where_clause}
                GROUP BY u.user_id, u.premium_until, u.nickname, u.telegram_username
                ORDER BY val DESC NULLS LAST, u.user_id ASC
                LIMIT %s OFFSET %s
            """
        elif category == "stars_season":
            stars_where = "WHERE u.stars > 0" if chat_id is None else f"{where_clause} AND u.stars > 0"
            sql = f"""
                SELECT {nickname_expr} AS nickname, u.telegram_username, u.stars AS val, u.premium_until, u.user_id
                FROM moba_users u
                {join_clause}
                {stars_where}
                ORDER BY u.stars DESC NULLS LAST, u.user_id ASC
                LIMIT %s OFFSET %s
            """
        elif category == "stars_all":
            all_stars_where = "WHERE u.stars_all_time > 0" if chat_id is None else f"{where_clause} AND u.stars_all_time > 0"
            sql = f"""
                SELECT {nickname_expr} AS nickname, u.telegram_username, u.stars_all_time AS val, u.premium_until, u.user_id
                FROM moba_users u
                {join_clause}
                {all_stars_where}
                ORDER BY u.stars_all_time DESC NULLS LAST, u.user_id ASC
                LIMIT %s OFFSET %s
            """
        else:
            return []
        params.extend([limit, offset])
        cursor.execute(sql, tuple(params))
        return [dict(r) for r in cursor.fetchall()]
    except Exception as e:
        logger.error("Ошибка при получении топа MOBA (%s): %s", category, e, exc_info=True)
        return []
    finally:
        if conn:
            conn.close()


async def _format_moba_global_page(context, rows: List[dict], page: int, per_page: int, category_label: str):
    target_chat_username = f"@{CHAT_USERNAME}"  # @CHAT_SUNRISE
    lines = []
    for idx, row in enumerate(rows, start=1 + (page - 1) * per_page):
        uid = row.get('user_id')
        nickname = html.escape(row.get('nickname') or str(uid))
        val = row.get('val', 0)
        moon_emoji = ""
        if uid:
            try:
                member = await context.bot.get_chat_member(target_chat_username, uid)
                if member.status in ('member', 'creator', 'administrator'):
                    moon_emoji = "🌙"
            except Exception:
                moon_emoji = ""
        lines.append(f"{idx}. {nickname}{moon_emoji} — {val}")
    body = "\n".join(lines) if lines else "Пока нет данных."
    message = f"🏆 {category_label}\n\n{body}"
    return message


async def send_moba_chat_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    keyboard = [ [InlineKeyboardButton("🌟 Топ сезона", callback_data="moba_top_chat_season_page_1"),
         InlineKeyboardButton("🌍 Топ за все время", callback_data="moba_top_chat_all_page_1")],
        [InlineKeyboardButton("❌ Закрыть", callback_data="delete_message")]]
    text = "🏆 MOBA — рейтинг по этому чату\n\nВыберите тип рейтинга:"
    if update.callback_query:
        await update.callback_query.edit_message_text(text, reply_markup=InlineKeyboardMarkup(keyboard),
                                                      parse_mode=ParseMode.HTML)
    else:
        await update.message.reply_text(text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode=ParseMode.HTML)


async def send_moba_chat_leaderboard(update: Update, context: ContextTypes.DEFAULT_TYPE, category_token: str = "all"):
    db_cat = "stars_season" if category_token == "season" else "stars_all"
    label = "Рейтинг (сезон)" if category_token == "season" else "Рейтинг (за все время)"
    rows = await asyncio.to_thread(get_moba_leaderboard_paged, db_cat, 20, 0)  
    body_lines = []
    now = datetime.now(timezone.utc)
    for i, row in enumerate(rows, start=1):
        is_prem = row.get("premium_until") and row["premium_until"] > now
        prem_icon = "🚀 " if is_prem else ""
        nickname = html.escape(row.get('nickname') or str(row.get('user_id')))
        val = row.get('val', 0)
        body_lines.append(f"{i}. {prem_icon}<b>{nickname}</b> — {val}")
    text = f"🏆 <b>{label}</b>\n\n" + ("\n".join(body_lines) if body_lines else "<i>Пока нет данных</i>")
    keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("< Назад", callback_data="top_main")]])
    if update.callback_query:
        try:
            await update.callback_query.edit_message_text(text, reply_markup=keyboard, parse_mode=ParseMode.HTML)
        except BadRequest:
            await context.bot.send_message(chat_id=update.callback_query.from_user.id, text=text, reply_markup=keyboard,
                                           parse_mode=ParseMode.HTML)
    else:
        await update.message.reply_text(text, reply_markup=keyboard, parse_mode=ParseMode.HTML)


async def handle_moba_top_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if not message or not message.text:
        return
    text_lower = message.text.strip().lower()
    if "вся" in text_lower or text_lower in ("/top", "/top@elytramlbot"):
        await moba_top_global_command(update, context)
        return
    await moba_top_chat_command(update, context)


async def moba_top_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    data = query.data
    if data.startswith("moba_top_"):
        parts = data.split('_')
        if len(parts) >= 5:
            scope = parts[2]
            try:
                page = int(parts[4])
            except ValueError:
                page = 1
            await handle_moba_top_display(update, context, scope=scope, page=page)
            return


async def _moba_send_filtered_card(query, context, cards: List[dict], index: int, back_cb: str = "moba_my_cards"):
    try:
        await query.answer()
    except Exception:
        pass
    user_id = query.from_user.id
    try:
        base = (query.data or "moba_filtered").rsplit("_", 1)[0]
    except Exception:
        base = query.data or "moba_filtered"
    if is_recent_callback(user_id, base):
        return
    if not cards:
        try:
            if query.message and getattr(query.message, "photo", None):
                try:
                    await query.message.delete()
                except Exception:
                    pass
                await context.bot.send_message(
                    chat_id=query.message.chat_id,
                    text="У вас нет карт в этой категории." )
            else:
                await query.edit_message_text("У вас нет карт в этой категории.")
        except Exception:
            await context.bot.send_message(chat_id=user_id, text="У вас нет карт в этой категории.")
        return
    if index < 0:
        index = 0
    if index >= len(cards):
        index = len(cards) - 1
    card = cards[index]
    raw_card_id = card.get("card_id")
    card_id = int(raw_card_id) if raw_card_id is not None else None
    photo_path = (card.get("image_path")
            or CARDS.get(card_id, {}).get("path")
            or PHOTO_DETAILS.get(card_id, {}).get("path") )
    caption = _moba_card_caption(card, index, len(cards))
    if card_id is not None:
        is_fav = await asyncio.to_thread(is_card_favorite, user_id, "moba", card_id)
        heart_icon = "❤️" if is_fav else "🤍"
        heart_cb = f"fav_t:moba:{card_id}"
    else:
        heart_icon = "🤍"
        heart_cb = "moba_ignore"
    nav = []
    if index > 0:
        nav.append(InlineKeyboardButton("<", callback_data=f"{base}_{index - 1}"))
    nav.append(InlineKeyboardButton(heart_icon, callback_data=heart_cb))
    if index < len(cards) - 1:
        nav.append(InlineKeyboardButton(">", callback_data=f"{base}_{index + 1}"))
    keyboard = [nav,[InlineKeyboardButton(f"{index + 1}/{len(cards)}", callback_data="moba_ignore"),
            InlineKeyboardButton("< В коллекцию", callback_data=back_cb),],]
    msg = None
    try:
        if query.message and getattr(query.message, "photo", None):
            with open(photo_path, "rb") as ph:
                await query.edit_message_media(
                    InputMediaPhoto(media=ph, caption=caption, parse_mode=ParseMode.HTML),
                    reply_markup=InlineKeyboardMarkup(keyboard), )
            msg = query.message
        else:
            try:
                await query.message.delete()
            except Exception:
                pass
            with open(photo_path, "rb") as ph:
                msg = await context.bot.send_photo(
                    chat_id=query.message.chat_id,
                    photo=ph,
                    caption=caption,
                    reply_markup=InlineKeyboardMarkup(keyboard),
                    parse_mode=ParseMode.HTML,)
    except FileNotFoundError:
        logger.error(f"Photo not found for moba card: {photo_path}")
        try:
            if query.message and getattr(query.message, "photo", None):
                try:
                    await query.message.delete()
                except Exception:
                    pass
                msg = await context.bot.send_message(
                    chat_id=query.message.chat_id,
                    text=caption + "\n\n⚠️ (Фото не найдено на сервере)",
                    reply_markup=InlineKeyboardMarkup(keyboard),
                    parse_mode=ParseMode.HTML, )
            else:
                await query.edit_message_text(
                    text=caption + "\n\n⚠️ (Фото не найдено на сервере)",
                    reply_markup=InlineKeyboardMarkup(keyboard),
                    parse_mode=ParseMode.HTML,)
                msg = query.message
        except Exception:
            await context.bot.send_message(
                chat_id=user_id,
                text=caption + "\n\n⚠️ (Фото не найдено на сервере)",
                reply_markup=InlineKeyboardMarkup(keyboard),
                parse_mode=ParseMode.HTML,)
    except Exception as e:
        logger.exception("Ошибка при отправке отфильтрованной карты MOBA: %s", e)
    if msg:
        NOTEBOOK_MENU_OWNERSHIP[(msg.chat_id, msg.message_id)] = user_id


def log_moba_chat_activity(user_id: int, chat_id: int):
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute(''' INSERT INTO gospel_chat_activity (user_id, chat_id, prayer_count, total_piety_score)
            VALUES (%s, %s, 0, 0) ON CONFLICT (user_id, chat_id) DO UPDATE SET
                prayer_count = gospel_chat_activity.prayer_count''', (user_id, chat_id))
        conn.commit()
    except psycopg2.Error as e:
        logger.error(f"Ошибка при логировании чат-активности MOBA для {user_id} в чате {chat_id}: {e}", exc_info=True)
        if conn:
            conn.rollback()
    finally:
        if conn:
            conn.close()


def save_moba_user(user):
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        sql = '''
            UPDATE moba_users SET
                nickname = %s,
                game_id = %s,
                server = %s,
                points = %s,
                diamonds = %s,
                coins = %s,
                stars = %s,
                max_stars = %s,
                stars_all_time = %s,
                reg_total = %s,
                reg_success = %s,
                vseregnyt = %s,
                season_reg_success = %s,
                premium_until = %s,
                last_mobba_time = %s,
                last_reg_time = %s,
                protection_active = %s,
                luck_active = %s,
                pending_boosters = %s,
                bought_booster_today = %s,
                bought_luck_week = %s,
                bought_protection_week = %s,
                last_daily_reset = %s,
                last_weekly_reset = %s
            WHERE user_id = %s
        '''
        params = (
            user.get('nickname', 'моблер'),
            user.get('game_id'),
            user.get('server'),
            user.get('points', 0),
            user.get('diamonds', 0),
            user.get('coins', 0),
            user.get('stars', 0),
            user.get('max_stars', 0),
            user.get('stars_all_time', 0),
            user.get('reg_total', 0),
            user.get('reg_success', 0),
            user.get('vseregnyt', 0),
            user.get('season_reg_success', 0),
            user.get('premium_until'),
            float(user.get('last_mobba_time') or 0),
            float(user.get('last_reg_time') or 0),
            user.get('protection_active', 0),
            user.get('luck_active', 0),
            user.get('pending_boosters', 0),
            user.get('bought_booster_today', 0),
            user.get('bought_luck_week', 0),
            user.get('bought_protection_week', 0),
            user.get('last_daily_reset'),
            user.get('last_weekly_reset'),
            user['user_id'] )
        cursor.execute(sql, params)
        if cursor.rowcount != 1:
            raise RuntimeError(f"Профиль {user['user_id']} не найден при сохранении")
        conn.commit()
    except Exception:
        if conn:
            conn.rollback()
        logger.exception("Ошибка сохранения пользователя %s", user.get("user_id"), )
        raise
    finally:
        if conn:
            conn.close()


def add_card_to_inventory(user_id, card):
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO moba_inventory 
        (user_id, card_id, card_name, collection, rarity, bo, points, diamonds)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""", ( user_id, card['card_id'], card['name'], card['collection'],
        card['rarity'], card['bo'], card['points'], card['diamonds']  ))
    conn.commit()
    conn.close()


def get_user_inventory(user_id):
    conn = get_db_connection()
    cursor = conn.cursor(cursor_factory=DictCursor)
    cursor.execute("SELECT * FROM moba_inventory WHERE user_id = %s", (user_id,))
    rows = cursor.fetchall()
    conn.close()
    return [dict(r) for r in rows]
MIN_NICK_LEN = 3
MAX_NICK_LEN = 25


async def set_name(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user_id = update.effective_user.id
    user = await asyncio.to_thread(get_moba_user, user_id)
    if user is None:
        await message.reply_text("Произошла ошибка: не удалось найти ваш профиль.")
        logger.error(f"set_name: Профиль пользователя {user_id} не найден.")
        return
    new_name = " ".join(context.args).strip()
    if MIN_NICK_LEN <= len(new_name) <= MAX_NICK_LEN:
        user["nickname"] = new_name
        await asyncio.to_thread(save_moba_user, user)
        safe_name = html.escape(new_name)
        await message.reply_text(f"<b>👾 Ник изменен на {safe_name}</b>", parse_mode=ParseMode.HTML)
        logger.info(f"set_name: Ник пользователя {user_id} изменен на '{new_name}'.")
    else:
        await message.reply_text(
            f"<b>👾 Придумай свой ник</b>\n"
            f"<blockquote>Длина от {MIN_NICK_LEN} до {MAX_NICK_LEN} символов\n"
            f"Пример: /name помидорка или мой ник 'ник' </blockquote>",
            parse_mode=ParseMode.HTML, )


async def ask_set_name_confirm(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if not message or not message.text or not update.effective_user:
        return
    user_id = update.effective_user.id
    raw_text = message.text.strip()
    match = re.match(r"^мой\s+ник(?:\s+(.+))?$", raw_text, flags=re.IGNORECASE | re.DOTALL)
    new_name = match.group(1).strip() if match and match.group(1) else ""
    if not new_name:
        await message.reply_text(
            f"<b>👾 Придумай свой ник</b>\n"
            f"<blockquote>Длина от {MIN_NICK_LEN} до {MAX_NICK_LEN} символов\n"
            f"Пример: мой ник ПРО100пушка</blockquote>",
            parse_mode=ParseMode.HTML,)
        return
    if len(new_name) < MIN_NICK_LEN:
        await message.reply_text(
            f"<b>👾 Ник слишком короткий</b> \n</blockquote>Минимум — {MIN_NICK_LEN} символа</blockquote>",
            parse_mode="HTML"  )
        return
    if len(new_name) > MAX_NICK_LEN:
        await message.reply_text(
            f"<b>👾 Ник слишком длинный</b> \n<blockquote>Максимум — {MAX_NICK_LEN} символов</blockquote>",
            parse_mode="HTML" )
        return
    user = await asyncio.to_thread(get_moba_user, user_id)
    if user is None:
        await message.reply_text("Произошла ошибка: не удалось найти ваш профиль.")
        logger.error(f"ask_set_name_confirm: Профиль пользователя {user_id} не найден.")
        return
    context.user_data["pending_nickname"] = new_name
    keyboard = InlineKeyboardMarkup([ [ InlineKeyboardButton("✅ Добавить", callback_data=f"nick_confirm_yes:{user_id}"),
            InlineKeyboardButton("❌ Отмена", callback_data=f"nick_confirm_no:{user_id}"), ]])
    safe_name = html.escape(new_name)
    await message.reply_text(
        f"<b>🔖 Добавить ник «{safe_name}» в аккаунт?</b>",
        reply_markup=keyboard,
        parse_mode=ParseMode.HTML,)
def _load_card_font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    candidates = [
        # Положи сюда свой шрифт с кириллицей, если хочешь 100% совпадение стиля
        "assets/fonts/Montserrat-Bold.ttf" if bold else "assets/fonts/Montserrat-Regular.ttf",
        "Montserrat-Bold.ttf" if bold else "Montserrat-Regular.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    ]
    for path in candidates:
        if os.path.exists(path):
            try:
                return ImageFont.truetype(path, size)
            except Exception:
                pass
    return ImageFont.load_default()
def _pick_random_pixel_card_path() -> str | None:
    """Ищет ВСЕ картинки в папке 'пиксели' и каждый раз возвращает СЛУЧАЙНУЮ."""
    found_files = []
    for folder in ("пиксели", "assets/пиксели", "/app/пиксели"):
        if os.path.isdir(folder):
            for fname in os.listdir(folder):
                if fname.lower().endswith((".png", ".jpg", ".jpeg", ".webp")):
                    found_files.append(os.path.join(folder, fname))
    if found_files:
        return random.choice(found_files)
    return None


def _draw_four_point_star(draw: ImageDraw.ImageDraw, cx: float, cy: float, r: float, fill=(255, 255, 255, 255)):
    """Рисует 4-лучевую звёздочку как на референсе."""
    inner = r * 0.28
    pts = [
        (cx, cy - r),
        (cx + inner, cy - inner),
        (cx + r, cy),
        (cx + inner, cy + inner),
        (cx, cy + r),
        (cx - inner, cy + inner),
        (cx - r, cy),
        (cx - inner, cy - inner),
    ]
    draw.polygon(pts, fill=fill)

RARITY_STYLE_MAP = {
    "regular card": {
        "stars": 1,
        "c1": (72, 187, 120),     # зелёная
        "c2": (72, 187, 120),
        "shiny": False,
    },
    "rare card": {
        "stars": 2,
        "c1": (56, 178, 245),     # голубая
        "c2": (56, 178, 245),
        "shiny": False,
    },
    "exclusive card": {
        "stars": 3,
        "c1": (236, 98, 168),     # розовая
        "c2": (236, 98, 168),
        "shiny": False,
    },
    "epic card": {
        "stars": 4,
        "c1": (160, 82, 232),     # фиолетовая
        "c2": (160, 82, 232),
        "shiny": False,
    },
    "collectible card": {
        "stars": 5,
        "c1": (245, 138, 72),     # оранжево-розовая
        "c2": (232, 94, 158),
        "shiny": False,
    },
    "limited": {
        "stars": 5,
        "c1": (40, 140, 255),     # сине-голубая блестящая
        "c2": (125, 235, 255),
        "shiny": True,
    },
}


def _get_rarity_style(rarity_raw: str) -> dict:
    r = (rarity_raw or "").lower().strip()
    if r in RARITY_STYLE_MAP:
        return RARITY_STYLE_MAP[r]
    # Запасной поиск по частичному совпадению
    if "limit" in r:
        return RARITY_STYLE_MAP["limited"]
    if "collect" in r:
        return RARITY_STYLE_MAP["collectible card"]
    if "epic" in r:
        return RARITY_STYLE_MAP["epic card"]
    if "exclus" in r:
        return RARITY_STYLE_MAP["exclusive card"]
    if "rare" in r:
        return RARITY_STYLE_MAP["rare card"]
    return RARITY_STYLE_MAP["regular card"]


def _lerp_color(c1: tuple[int, int, int], c2: tuple[int, int, int], t: float) -> tuple[int, int, int]:
    t = max(0.0, min(1.0, t))
    return (
        int(c1[0] + (c2[0] - c1[0]) * t),
        int(c1[1] + (c2[1] - c1[1]) * t),
        int(c1[2] + (c2[2] - c1[2]) * t),
    )


def _draw_center_pixel_cat(
    draw: ImageDraw.ImageDraw,
    cx: int,
    cy: int,
    scale: int = 2,
    body_color=(255, 255, 255, 255),
    eye_color=(16, 12, 24, 255),
):
    """Рисует белого пиксельного котика с тёмными глазками по центру (cx, cy)."""
    cat_matrix = [
        "                 ##     ",
        "         ##     ####    ",
        "        ####   ######   ",
        "       ###### ########  ",
        "      ################# ",
        "     ################## ",
        "    ################### ",
        "    ####EEE###EEE###### ",
        "   #################### ",
        "####################### ",
        "###  ################## ",
        " ##  ################## ",
    ]
    rows = len(cat_matrix)
    cols = len(cat_matrix[0])
    x0 = cx - (cols * scale) // 2
    y0 = cy - (rows * scale) // 2

    for r_idx, line in enumerate(cat_matrix):
        for c_idx, ch in enumerate(line):
            if ch == " ":
                continue
            color = eye_color if ch == "E" else body_color
            px = x0 + c_idx * scale
            py = y0 + r_idx * scale
            draw.rectangle([px, py, px + scale - 1, py + scale - 1], fill=color)


def _draw_pixel_cat_icon(draw: ImageDraw.ImageDraw, x0: int, y0: int, scale: int = 2, color=(255, 255, 255, 240)):
    """Рисует контурного пиксельного котика 1-в-1 по твоему образцу."""
    art_matrix = [
        "                  ##      ",
        "        ##       #  #     ",
        "       #  #     # #  #    ",
        "      # #  #   #  # # #   ",
        "      # ##  ###   ### #   ",
        "     #                #   ",
        "    #                  #  ",
        "   #                    # ",
        "   #     ###     ###    # ",
        "  #                      #",
        "#####                    #",
        "#    #                  # ",
        " ##   ##################  ",
    ]
    for row_idx, line in enumerate(art_matrix):
        for col_idx, ch in enumerate(line):
            if ch == "#":
                px = x0 + col_idx * scale
                py = y0 + row_idx * scale
                draw.rectangle([px, py, px + scale - 1, py + scale - 1], fill=color)


def _render_test_card_image(
    image_path: str,
    title: str,
    card_number_str: str,
    role_tag: str,
    pos_tag: str,
    rarity_raw: str,
    description: str = "",
    quote: str = "",
    footer_left: str = "",
    footer_right: str = "ELYTRA • MEONIMAW",
) -> BytesIO:
    W, H = 900, 1200

    style = _get_rarity_style(rarity_raw)
    stars_cnt = style["stars"]
    c1 = style["c1"]
    c2 = style["c2"]
    is_shiny = style["shiny"]

    # 1. Загрузка и кадрирование арта под 900x1200 (без прозрачных углов)
    art = Image.open(image_path).convert("RGBA")
    art = ImageOps.fit(art, (W, H), method=Image.Resampling.LANCZOS, centering=(0.5, 0.25))

    # 2. Нижнее затемнение для читаемости текста и футера
    overlay = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    od = ImageDraw.Draw(overlay)
    grad_start = int(H * 0.48)
    for y in range(grad_start, H):
        t = (y - grad_start) / (H - grad_start)
        alpha = int(225 * (t ** 1.3))
        od.line([(0, y), (W, y)], fill=(12, 10, 20, alpha))
    art = Image.alpha_composite(art, overlay)

    # 3. Внутренняя скруглённая рамка (нижний край ПОДНЯТ выше текста футера)
    m = 32
    frame_bottom = H - 82
    frame_layer = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    fd = ImageDraw.Draw(frame_layer)
    fd.rounded_rectangle([m, m, W - m, frame_bottom], radius=36, outline=(255, 255, 255, 225), width=3)
    # Разрыв по центру нижней линии под котика
    fd.rectangle([W // 2 - 32, frame_bottom - 12, W // 2 + 32, frame_bottom + 12], fill=(0, 0, 0, 0))
    art = Image.alpha_composite(art, frame_layer)

    draw = ImageDraw.Draw(art, "RGBA")

    # Котик по центру нижней линии рамки (вместо алмаза)
    _draw_center_pixel_cat(draw, W // 2, frame_bottom, scale=2)

    # 4. Двойной прозрачный круг в левом верхнем углу (без #)
    bx, by = 108, 108
    br_out, br_in = 58, 49
    draw.ellipse([bx - br_out, by - br_out, bx + br_out, by + br_out], fill=None, outline=(255, 255, 255, 235), width=3)
    draw.ellipse([bx - br_in, by - br_in, bx + br_in, by + br_in], fill=None, outline=(255, 255, 255, 215), width=2)

    num_txt = card_number_str.lstrip("#").strip()
    if len(num_txt) <= 2:
        font_size = 54
    elif len(num_txt) == 3:
        font_size = 40
    else:
        font_size = 30
    f_badge = _load_card_font(font_size, bold=True)
    bbox = draw.textbbox((0, 0), num_txt, font=f_badge, stroke_width=1)
    tw, th = bbox[2] - bbox[0], bbox[3] - bbox[1]
    draw.text(
        (bx - tw / 2, by - th / 2 - bbox[1]),
        num_txt,
        font=f_badge,
        fill=(255, 255, 255, 255),
        stroke_width=1,
        stroke_fill=(255, 255, 255, 255),
    )

    # Позиция плашки с запасом над нижней линией рамки
    clean_desc = (description or "").strip()
    clean_quote = (quote or "").strip()
    if clean_desc and clean_quote:
        plate_y0, plate_y1 = 815, 891
    elif clean_desc or clean_quote:
        plate_y0, plate_y1 = 890, 966
    else:
        plate_y0, plate_y1 = 975, 1051

    # 5. Звёзды редкости справа на уровне плашки (+ полосы по обе стороны, если звёзд < 5)
    star_y = (plate_y0 + plate_y1) // 2
    star_step = 42
    zone_left = 598
    zone_right = W - m - 10
    center_x = (zone_left + zone_right) // 2
    half_span = (stars_cnt - 1) * star_step / 2.0
    star_start_x = center_x - half_span
    star_end_x = center_x + half_span

    if stars_cnt < 5:
        line_gap = 26
        left_line_end = int(star_start_x - line_gap)
        right_line_start = int(star_end_x + line_gap)
        if left_line_end > zone_left:
            draw.line([(zone_left, star_y), (left_line_end, star_y)], fill=(255, 255, 255, 215), width=2)
        if zone_right > right_line_start:
            draw.line([(right_line_start, star_y), (zone_right, star_y)], fill=(255, 255, 255, 215), width=2)

    if is_shiny:
        star_layer = Image.new("RGBA", (W, H), (0, 0, 0, 0))
        sd = ImageDraw.Draw(star_layer)
        for i in range(stars_cnt):
            sx = star_start_x + i * star_step
            for gr, ga in ((28, 32), (22, 58), (15, 95)):
                sd.ellipse([sx - gr, star_y - gr, sx + gr, star_y + gr], fill=(*c2, ga))
            _draw_four_point_star(sd, sx, star_y, 22, fill=(*c2, 140))
            _draw_four_point_star(sd, sx, star_y, 18, fill=(215, 248, 255, 240))
            _draw_four_point_star(sd, sx, star_y, 13, fill=(255, 255, 255, 255))
        for sp_x, sp_y, sp_r in (
            (star_start_x - 16, star_y - 16, 6),
            (star_start_x + 64, star_y + 18, 5),
            (star_start_x + 148, star_y - 18, 6),
            (star_end_x + 15, star_y + 14, 5),
        ):
            _draw_four_point_star(sd, sp_x, sp_y, sp_r, fill=(225, 252, 255, 235))
        art = Image.alpha_composite(art, star_layer)
        draw = ImageDraw.Draw(art, "RGBA")
    else:
        for i in range(stars_cnt):
            sx = star_start_x + i * star_step
            _draw_four_point_star(draw, sx, star_y, 16, fill=(255, 255, 255, 255))

    # 6. Плашка названия с градиентом по редкости
    plate = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    pd = ImageDraw.Draw(plate)
    plate_end_x = 595
    plate_w = plate_end_x - m
    for x in range(m, plate_end_x):
        t = (x - m) / plate_w
        rgb = _lerp_color(c1, c2, t)
        a = int(230 * (1.0 - t ** 2.15))
        pd.line([(x, plate_y0), (x, plate_y1)], fill=(*rgb, a))

    if is_shiny:
        shine_polys = [
            [(m + 90, plate_y0), (m + 145, plate_y0), (m + 95, plate_y1), (m + 40, plate_y1)],
            [(m + 245, plate_y0), (m + 280, plate_y0), (m + 230, plate_y1), (m + 195, plate_y1)],
            [(m + 370, plate_y0), (m + 392, plate_y0), (m + 342, plate_y1), (m + 320, plate_y1)],
        ]
        for poly in shine_polys:
            pd.polygon(poly, fill=(255, 255, 255, 62))
        for sx, sy, sr in ((m + 315, plate_y0 + 18, 9), (m + 435, plate_y1 - 20, 7), (m + 175, plate_y0 + 22, 6)):
            _draw_four_point_star(pd, sx, sy, sr, fill=(255, 255, 255, 220))

    art = Image.alpha_composite(art, plate)
    draw = ImageDraw.Draw(art, "RGBA")

    # 7. Теги РОЛИ и ПОЗИЦИИ
    f_tag = _load_card_font(20, bold=True)
    tx = m + 32
    ty = plate_y0 - 38
    for i, tag_txt in enumerate((role_tag.upper(), pos_tag.upper())):
        if not tag_txt:
            continue
        tb = draw.textbbox((0, 0), tag_txt, font=f_tag)
        pw = (tb[2] - tb[0]) + 28
        ph = 29
        if i == 0:
            tag_bg = Image.new("RGBA", (pw, ph), (0, 0, 0, 0))
            tgd = ImageDraw.Draw(tag_bg)
            for gx in range(pw):
                col = _lerp_color(c1, c2, gx / max(1, pw - 1))
                tgd.line([(gx, 0), (gx, ph)], fill=(*col, 245))
            tmask = Image.new("L", (pw, ph), 0)
            ImageDraw.Draw(tmask).rounded_rectangle([0, 0, pw, ph], radius=14, fill=255)
            art.paste(tag_bg, (tx, ty), mask=tmask)
            draw = ImageDraw.Draw(art, "RGBA")
            txt_fill = (255, 255, 255, 255)
        else:
            draw.rounded_rectangle([tx, ty, tx + pw, ty + ph], radius=14, fill=(255, 255, 255, 242))
            txt_fill = (20, 20, 30, 255)
        draw.text((tx + 14, ty + 3), tag_txt, font=f_tag, fill=txt_fill)
        tx += pw + 10

    # 8. Название карты
    f_title = _load_card_font(44, bold=True)
    draw.text((m + 44, plate_y0 + 11), title, font=f_title, fill=(255, 255, 255, 255))

    # 9. Описание (только если передано)
    dy = plate_y1 + 20
    if clean_desc:
        f_desc = _load_card_font(22, bold=False)
        words = clean_desc.split()
        lines, cur = [], ""
        for w in words:
            test_line = f"{cur} {w}".strip()
            if draw.textlength(test_line, font=f_desc) <= 740:
                cur = test_line
            else:
                lines.append(cur)
                cur = w
        if cur:
            lines.append(cur)
        for line in lines[:3]:
            draw.text((m + 44, dy), line, font=f_desc, fill=(240, 236, 248, 245))
            dy += 29
        # Пустая строка перед цитатой
        dy += 28

    # 10. Цитата (только если передана)
    if clean_quote:
        f_quote = _load_card_font(20, bold=False)
        draw.text((m + 44, dy), clean_quote, font=f_quote, fill=(220, 210, 235, 225))

    # 11. Футер СТРОГО НИЖЕ нижней границы рамки
    f_foot = _load_card_font(20, bold=True)
    footer_y = frame_bottom + 28
    if footer_left:
        draw.text((m + 18, footer_y), footer_left, font=f_foot, fill=(255, 255, 255, 235))
    if footer_right:
        rw = draw.textlength(footer_right, font=f_foot)
        draw.text((W - m - 18 - rw, footer_y), footer_right, font=f_foot, fill=(255, 255, 255, 235))

    # Сохраняем в RGB без прозрачности — белых уголков нет
    buf = BytesIO()
    art.convert("RGB").save(buf, format="PNG")
    buf.seek(0)
    return buf
async def set_name_confirm_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    action, owner_id_str = query.data.split(":", 1)
    owner_id = int(owner_id_str)
    if query.from_user.id != owner_id:
        await query.answer("❌ Подтвердить может только тот, кто вводил ник.", show_alert=True)
        return
    await query.answer()
    if action == "nick_confirm_no":
        context.user_data.pop("pending_nickname", None)
        await query.edit_message_text("❌ Изменение ника отменено.")
        return
    new_name = context.user_data.pop("pending_nickname", None)
    if not new_name:
        await query.edit_message_text(
            "⚠️ Запрос устарел. Напиши <code>мой ник ...</code> ещё раз.",
            parse_mode=ParseMode.HTML,  )
        return
    user = await asyncio.to_thread(get_moba_user, owner_id)
    if user is None:
        await query.edit_message_text("❌ Не удалось найти ваш профиль.")
        return
    user["nickname"] = new_name
    await asyncio.to_thread(save_moba_user, user)
    safe_name = html.escape(new_name)
    await query.edit_message_text(
        f"<b>👾 Ник изменен на {safe_name}</b>",
        parse_mode=ParseMode.HTML, )
    logger.info(f"set_name_confirm_callback: Ник пользователя {owner_id} изменен на '{new_name}'.")


async def test_card_preview(update: Update, context: ContextTypes.DEFAULT_TYPE, card_arg: str = ""):
    msg = update.effective_message
    user = update.effective_user
    if not msg or not user or user.id != ADMIN_ID:
        return

    # 1. Берём случайное фото из папки "пиксели"
    card_path = _pick_random_pixel_card_path()
    if not card_path:
        await msg.reply_text("❌ В папке <code>пиксели</code> не найдено картинок.", parse_mode=ParseMode.HTML)
        return

    # 2. Выбираем данные карты (по ID или случайную)
    card_id = None
    arg = card_arg.strip()
    if arg and CARDS:
        if arg in CARDS:
            card_id = arg
        else:
            for k in CARDS:
                if str(k).lower() == arg.lower():
                    card_id = k
                    break
    if card_id is None and CARDS:
        card_id = random.choice(list(CARDS.keys()))

    card_info = CARDS.get(card_id, {}) if card_id else {}
    name = card_info.get("name", "Fredrinn")
    rarity = FIXED_CARD_RARITIES.get(card_id, "collectible card") if card_id else "collectible card"
    role = card_info.get("role", "Маг")
    position = card_info.get("position", "Мид")

    # Описание и цитата (если в карте есть — берём их, иначе тестовые)
    card_desc = card_info.get("description") or "Сюда пишется основное описание персонажа и его истории в игре."
    card_quote = card_info.get("quote") or "«Короткая тестовая цитата через строку под описанием»"

    today_str = datetime.now().strftime("%d/%m")
    col_title = card_info.get("collection") or "Mobile Legends"
    footer_left = f"{today_str} • {col_title}"
    footer_right = "ELYTRA • MEONIMAW"

    caption = (
        f"🛠 <b>ТЕСТ ДИЗАЙНА</b>\n"
        f"Карта: <b>{name}</b> (ID: <code>{card_id}</code>)\n"
        f"Редкость: <code>{rarity}</code>\n"
        f"Арт из папки: <code>{os.path.basename(card_path)}</code>"
    )

    try:
        rendered = await asyncio.to_thread(
            _render_test_card_image,
            card_path,
            name,
            str(card_id or "8"),
            role,
            position,
            rarity,
            card_desc,
            card_quote,
            footer_left,
            footer_right,
        )
        await msg.reply_photo(rendered, caption=caption, parse_mode=ParseMode.HTML)
    except Exception as e:
        logger.error(f"Ошибка рендера тест-карты ({card_path}): {e}", exc_info=True)
        await msg.reply_text(f"❌ Ошибка рендера: <code>{html.escape(str(e))}</code>", parse_mode=ParseMode.HTML)



async def mobba_handler(update: Update, context: ContextTypes.DEFAULT_TYPE, force: bool = False):
    if not update.message or not update.message.text:
        return
    if not force and update.message.text.lower().strip() != "моба":
        return

    user_id = update.effective_user.id
    chat_id = update.effective_chat.id
    register_moba_chat_activity(user_id, chat_id)
    user_id = update.effective_user.id
    user = await asyncio.to_thread(get_moba_user, user_id)
    if not user: return
    now = time.time()
    is_premium = user["premium_until"] and user["premium_until"] > datetime.now(timezone.utc)
    base_cooldown = 14400  # 4 часа (нормальное значение)
    if is_premium: base_cooldown *= 0.75
    time_passed = now - user["last_mobba_time"]
    used_item_text = ""
    if time_passed < base_cooldown:
        if user.get("pending_boosters", 0) > 0:
            user["pending_boosters"] -= 1
            user["last_mobba_time"] -= 7200  # Срезаем 2 часа
            await asyncio.to_thread(save_moba_user, user)
            if (now - user["last_mobba_time"]) < base_cooldown:
                wait = int(base_cooldown - (now - user["last_mobba_time"]))
                await update.message.reply_text(f"<b>🃏 Вы уже получали карту</b>\n"
                                                f"<blockquote>Попробуйте через {wait // 3600} ч. {(wait % 3600) // 60} мин</blockquote>\n<b>⚡️Бустер сократил время на 2ч !</b>",
                                                parse_mode=ParseMode.HTML)
                return
            used_item_text = "⚡️ <b>Потрачен 1 бустер из сумки!</b>\n"
        else:
            wait = int(base_cooldown - time_passed)
            await update.message.reply_text(f"<b>🃏 Вы уже получали карту</b>\n"
                                            f"<blockquote>Попробуйте через {wait // 3600} ч. {(wait % 3600) // 60} мин</blockquote>",
                                            parse_mode=ParseMode.HTML)
            return

    if user.get("luck_active", 0) > 0:
        user["luck_active"] -= 1
        used_item_text += "🍀 <b>Использована 1 удача! Шанс повышен.</b>\n"
        card_id = random.choice(list(CARDS.keys()))
        for _ in range(5):  
            if FIXED_CARD_RARITIES.get(card_id) != "regular card": break
            card_id = random.choice(list(CARDS.keys()))
    else:
        card_id = random.choice(list(CARDS.keys()))

    if now - user["last_mobba_time"] < base_cooldown:
        wait = int(base_cooldown - (now - user["last_mobba_time"]))
        wait_text = (f"<b>🃏 Вы уже получали карту</b>\n"
                     f"<blockquote>Попробуйте через {wait // 3600} ч. {(wait % 3600) // 60} мин {wait % 60}</blockquote>")
        if is_premium:
            wait_text += f"\n<b>🚀 Premium сократил время на 25% !</b>"
        await update.message.reply_text(wait_text, parse_mode=ParseMode.HTML)
        return
    card_info = CARDS[card_id]
    rarity = FIXED_CARD_RARITIES.get(card_id, "regular card")
    raw_collection_name = card_info.get("collection", "").strip()
    collection_name_lower = raw_collection_name.lower()
    excluded_collection_names = ["", "common", "обычная", "none"]
    is_real_collection = raw_collection_name and collection_name_lower not in excluded_collection_names
    inventory = await asyncio.to_thread(get_user_inventory, user_id)
    is_repeat = any(c['card_id'] == card_id for c in inventory)
    dia_reward = DIAMONDS_REWARD_BASE.get(rarity.lower(), 10)
    if is_real_collection:
        dia_reward += COLLECTION_BONUS
    if is_repeat:
        dia_reward *= REPEAT_DIAMOND_MULTIPLIER
        msg_type = "<blockquote><b>Повторка! Алмазы Х5 !</b></blockquote>"
    else:
        if is_real_collection:
            total_in_col = sum(1 for c_id in CARDS if CARDS[c_id].get("collection", "").strip() == raw_collection_name)
            unique_owned_in_col = set(
                c['card_id'] for c in inventory if c.get('collection', "").strip() == raw_collection_name)
            current_progress = len(unique_owned_in_col) + 1
            if total_in_col > 0:
                msg_type = f"<blockquote><b>Карта {current_progress}/{total_in_col} из коллекции {raw_collection_name}!</b></blockquote>"
            else:
                msg_type = "<blockquote><b>Новая карта добавлена в коллекцию!</b></blockquote>"
        else:
            msg_type = "<blockquote><b>Новая карта добавлена в коллекцию!</b></blockquote>"
    stats_range = RARITY_STATS.get(rarity, RARITY_STATS["regular card"])
    gained_bo = random.randint(stats_range["min_bo"], stats_range["max_bo"])
    gained_points = card_info.get("points", stats_range["points"])
    user["last_mobba_time"] = now
    user["points"] += gained_points
    user["diamonds"] += dia_reward
    user["coins"] += gained_bo
    await asyncio.to_thread(save_moba_user, user)
    await asyncio.to_thread(add_card_to_inventory, user_id, {
        "card_id": card_id,
        "name": card_info["name"],
        "collection": raw_collection_name if raw_collection_name else " ",
        "rarity": rarity,
        "bo": gained_bo,
        "points": gained_points,
        "diamonds": dia_reward })
    display_collection_name = raw_collection_name if is_real_collection else "COMMON"
    caption = (
            f"🃏<b> {card_info.get('collection', 'COMMON')} • {card_info['name']}</b>\n"
            f"<blockquote><b>+ {gained_points} ОЧКОВ !</b></blockquote>\n\n"
            f"✨ <b>Редкость • </b>{rarity}\n"
            f"<tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji> <b>БО •</b> {gained_bo}\n"
            f"<tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji>  <b>Алмазы •</b> {dia_reward}" + (" [x5 🔥]" if is_repeat else "") + "\n"
                                                                                   f"\n{msg_type}" )
    # Определяем реальный путь к арту конкретной карты
    raw_card_path = card_info.get("path", "")
    card_path = None
    if raw_card_path:
        for candidate in (raw_card_path, os.path.join("/app", raw_card_path.lstrip("/"))):
            if os.path.isfile(candidate):
                card_path = candidate
                break

    if card_path:
        role = (card_info.get("role") or "").strip()
        position = (card_info.get("position") or "").strip()
        card_desc = (card_info.get("description") or "").strip()
        card_quote = (card_info.get("quote") or "").strip()

        today_str = datetime.now().strftime("%d/%m")
        col_title = raw_collection_name if is_real_collection else "Mobile Legends"
        footer_left = f"{today_str} • {col_title}"
        footer_right = "ELYTRA • MEONIMAW"

        try:
            rendered = await asyncio.to_thread(
                _render_test_card_image,
                card_path,
                card_info["name"],
                str(card_id),
                role,
                position,
                rarity,
                card_desc,
                card_quote,
                footer_left,
                footer_right,
            )
            await update.message.reply_photo(rendered, caption=caption, parse_mode=ParseMode.HTML)
            return
        except Exception as e:
            logger.error(f"Ошибка рендера рамки карты {card_id} ({card_path}): {e}", exc_info=True)
            # Запасной вариант: отправляем исходное фото, чтобы игрок не потерял карту
            try:
                with open(card_path, "rb") as photo:
                    await update.message.reply_photo(photo, caption=caption, parse_mode=ParseMode.HTML)
                return
            except Exception as e2:
                logger.error(f"Ошибка при отправке исходного фото карты {card_id}: {e2}")

    await update.message.reply_text(
        f"Вы получили карту: {card_info['name']}\n\n{caption}",
        parse_mode=ParseMode.HTML,
    )

async def get_unique_card_count_for_user(user_id):
    conn = None  
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(DISTINCT card_id) FROM moba_inventory WHERE user_id = %s", (user_id,))
        count = cursor.fetchone()[0]
        return count or 0
    except Exception as e:
        if 'logger' in globals() or 'logger' in locals():
            logger.error(f"Ошибка подсчета уникальных карт для {user_id}: {e}", exc_info=True)
        else:
            print( f"Ошибка подсчета уникальных карт для {user_id}: {e}")  # Запасной вариант, если logger не инициализирован
        return 0
    finally:
        if conn:
            conn.close()


def int_to_roman(num: int) -> str:
    if not isinstance(num, int) or num <= 0:
        return str(num)
    roman_map = [
        (1000, "M"), (900, "CM"), (500, "D"), (400, "CD"),
        (100, "C"), (90, "XC"), (50, "L"), (40, "XL"),
        (10, "X"), (9, "IX"), (5, "V"), (4, "IV"), (1, "I"), ]
    result = []
    for arabic, roman in roman_map:
        while num >= arabic:
            result.append(roman)
            num -= arabic
    return "".join(result)


async def profile(update: Update, context: ContextTypes.DEFAULT_TYPE):
    viewer = update.effective_user
    reply = update.effective_message.reply_to_message if update.effective_message else None
    if reply and reply.from_user and not reply.from_user.is_bot:
        target_user = reply.from_user
    else:
        target_user = viewer

    if target_user.id != viewer.id:
        allowed = await asyncio.to_thread(can_view_account, target_user.id, viewer.id)
        if not allowed:
            await update.effective_message.reply_text("🔒 Этот пользователь скрыл свой аккаунт.")
            return

    user_id = context.user_data.pop("target_profile_user_id", update.effective_user.id)
    user = await asyncio.to_thread(get_moba_user, user_id)
    if user is None:
        if update.message:
            await update.message.reply_text("Произошла ошибка загрузки профиля.")
        elif update.callback_query:
            await update.callback_query.answer("Произошла ошибка загрузки профиля.")
        return
    conn = get_db_connection()
    try:
        cursor = conn.cursor(cursor_factory=DictCursor)
        cursor.execute(
            "SELECT key, value FROM system_settings WHERE key IN ('season_number', 'current_active_display_season_id');" )
        settings = {row['key']: row['value'] for row in cursor.fetchall()}
    finally:
        conn.close()
    season_num_raw = settings.get('season_number')
    if season_num_raw and str(season_num_raw).strip().isdigit():
        current_season_display_id = f"{int_to_roman(int(season_num_raw))} SEASON"
    else:
        raw_display = settings.get('current_active_display_season_id') or ""
        match = re.search(r"(\d+)", raw_display)
        if match:
            current_season_display_id = f"{int_to_roman(int(match.group(1)))} SEASON"
        else:
            current_season_display_id = raw_display or "Не определен"
    now = datetime.now(timezone.utc)
    premium_until = user.get("premium_until")
    if premium_until and premium_until.tzinfo is None:
        premium_until = premium_until.replace(tzinfo=timezone.utc)
    if premium_until and premium_until > now:
        date_str = premium_until.strftime("%d.%m")
        prem_status = f"🚀 Обладатель Premium до {date_str}"
    else:
        prem_status = "Не обладает Premium"
    curr_rank, curr_stars = get_rank_info(user.get("stars", 0))
    max_rank, _ = get_rank_info(user.get("stars_all_time", 0))
    season_games = user.get("vseregnyt", 0)
    season_wins = user.get("season_reg_success", 0)
    season_winrate = (season_wins / season_games * 100) if season_games > 0 else 0.0
    all_time_games = user.get("reg_total") or user.get("total_games") or season_games
    all_time_wins = user.get("reg_success") or user.get("total_wins") or season_wins
    all_time_winrate = (all_time_wins / all_time_games * 100) if all_time_games > 0 else 0.0
    moba_cards = user.get("cards") or []
    moba_unique_ids = {
        int(card["card_id"])
        for card in moba_cards
        if isinstance(card, dict)
           and card.get("card_id") is not None}
    username = (update.effective_user.username
            or update.effective_user.first_name
            or str(user_id))

    love_user_data = await asyncio.to_thread(
        get_user_data,
        user_id,
        username, )
    love_cards = (love_user_data or {}).get("cards") or {}
    love_unique_ids = {
        int(card_id)
        for card_id, quantity in love_cards.items()
        if str(card_id).isdigit() and int(quantity or 0) > 0 }
    total_card_count = len(moba_unique_ids) + len(love_unique_ids)
    display_id = user.get('game_id') if user.get('game_id') else "Не добавлен"
    hero_line = await get_profile_hero_line(user_id)
    display_server = html.escape(str(user.get('server'))) if user.get('server') else "Не указан"
    text = (
        f"<blockquote><b>👾 GAME ID •</b> <i>{display_id}</i></blockquote>\n"
        f" <b>📍 SERVER •</b> <i>{display_server}</i>\n\n"
        f"<b> <i>{current_season_display_id}</i></b>\n"
        f"\n<blockquote>{hero_line}</blockquote>\n"
        f"<b>🏆 Ранг •</b> <i>{curr_rank} ({curr_stars})</i>\n"
        f"<b>🎮 Игр в сезоне •</b> <i>{season_games}</i>\n"
        f"<b>🎗 Win rate •</b> <i>{season_winrate:.1f}%</i>\n"
        f"<b>⚜️ Макс ранг •</b> <i>{max_rank}</i>\n\n"
        f"<b>✨ Очки •</b> <i>{user['points']}</i>\n"
        f"<b><tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  БО • </b><i>{user['coins']}</i>\n"
        f"<b><tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji>  Алмазы • </b><i>{user['diamonds']}</i>\n\n"
        f"<blockquote>{prem_status}</blockquote>" )

    keyboard = [[InlineKeyboardButton("🃏 Мои карты", callback_data="moba_my_cards"),
         InlineKeyboardButton("👝 Сумка", callback_data="bag")],
        [InlineKeyboardButton("Подробнее о игроке", callback_data="all_season_info")] ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    avatar_bytes = None
    try:
        photos = await update.effective_user.get_profile_photos(limit=1)
        if photos.photos:
            tg_file = await context.bot.get_file(photos.photos[0][-1].file_id)
            buf = BytesIO()
            await tg_file.download_to_memory(out=buf)
            avatar_bytes = buf.getvalue()
        elif DEFAULT_PROFILE_IMAGE and os.path.exists(DEFAULT_PROFILE_IMAGE):
            with open(DEFAULT_PROFILE_IMAGE, "rb") as f:
                avatar_bytes = f.read()
    except Exception as av_err:
        logger.warning(f"Не удалось получить аватарку для карточки профиля: {av_err}")
    bot_uid = user.get("bot_user_id")
    display_uid = str(bot_uid) if bot_uid is not None else "Не указан"
    try:
        games_val = int(all_time_games)
    except (TypeError, ValueError):
        games_val = 0
    try:
        winrate_val = float(all_time_winrate)
    except (TypeError, ValueError):
        winrate_val = 0.0
    nickname = str(user.get("nickname") or "").strip()
    if not nickname:
        tg_user = update.effective_user
        nickname = (
            f"@{tg_user.username}"
            if tg_user.username
            else tg_user.first_name or str(tg_user.id) )
    card_buffer = await asyncio.to_thread(
        build_profile_card_image,
        avatar_bytes=avatar_bytes,
        nickname=nickname,
        uid_str=display_uid,
        all_time_games=games_val,
        all_time_winrate=winrate_val,
        cards_count=int(total_card_count),)
    if update.callback_query:
        query = update.callback_query
        try:
            await query.answer()
        except Exception:
            pass
        if query.message.photo:
            try:
                media = InputMediaPhoto(
                    media=card_buffer,
                    caption=text,
                    parse_mode=ParseMode.HTML,)
                await query.edit_message_media(media=media, reply_markup=reply_markup)
            except BadRequest as e:
                if "Message is not modified" not in str(e):
                    if not await safe_delete_message(query, context):
                        return
                    card_buffer.seek(0)
                    msg = await context.bot.send_photo(
                        chat_id=query.message.chat_id,
                        photo=card_buffer,
                        caption=text,
                        reply_markup=reply_markup,
                        parse_mode=ParseMode.HTML, )
                    NOTEBOOK_MENU_OWNERSHIP[(msg.chat_id, msg.message_id)] = user_id
        else:
            if not await safe_delete_message(query, context):
                return
            try:
                msg = await context.bot.send_photo(
                    chat_id=query.message.chat_id,
                    photo=card_buffer,
                    caption=text,
                    reply_markup=reply_markup,
                    parse_mode=ParseMode.HTML,)
                NOTEBOOK_MENU_OWNERSHIP[(msg.chat_id, msg.message_id)] = user_id
            except Exception as e:
                logger.error(f"Ошибка восстановления фото при возврате: {e}")
                await safe_edit_message_text(query, text, reply_markup)
        NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = user_id
    else:
        try:
            msg = await context.bot.send_photo(
                chat_id=update.effective_chat.id,
                photo=card_buffer,
                caption=text,
                reply_markup=reply_markup,
                parse_mode=ParseMode.HTML, )
            NOTEBOOK_MENU_OWNERSHIP[(msg.chat_id, msg.message_id)] = user_id
        except Exception as e:
            logger.error(f"Ошибка при отправке профиля: {e}")
            msg = await context.bot.send_message(
                chat_id=update.effective_chat.id,
                text=text,
                reply_markup=reply_markup,
                parse_mode=ParseMode.HTML, )
            NOTEBOOK_MENU_OWNERSHIP[(msg.chat_id, msg.message_id)] = user_id
            

@check_menu_owner
async def handle_all_season_info(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    try:
        await query.answer()
    except:
        pass
    user_id = query.from_user.id
    user = await asyncio.to_thread(get_moba_user, user_id)
    conn = get_db_connection()
    cursor = conn.cursor(cursor_factory=DictCursor)
    cursor.execute("SELECT value FROM system_settings WHERE key = 'current_active_display_season_id';")
    active_season_row = cursor.fetchone()
    current_active_display_season_id = active_season_row['value'] if active_season_row else "—"
    cursor.execute("SELECT * FROM moba_season_history WHERE user_id = %s ORDER BY id DESC", (user_id,))
    history = cursor.fetchall()
    conn.close()
    total_all_games = user.get("reg_total", 0) if user else 0
    total_all_wins = user.get("reg_success", 0) if user else 0
    all_winrate = (total_all_wins / total_all_games * 100) if total_all_games > 0 else 0.0
    max_rank, _ = get_rank_info(user.get("stars_all_time", 0)) if user else ("—", "")
    TOTAL_MOBA_CARDS = 269
    user_inventory = user.get("cards", [])
    user_unique_moba_ids = set(
        r['card_id'] for r in user_inventory if r.get('card_id') and 1 <= r['card_id'] <= TOTAL_MOBA_CARDS)
    moba_owned_count = len(user_unique_moba_ids)

    TOTAL_LOVE_CARDS = 74
    love_user_data = await asyncio.to_thread(get_user_data, user_id, user.get('nickname', 'моблер'))
    love_cards = love_user_data.get("cards", {}) if love_user_data else {}
    user_unique_love_ids = set(
        int(cid) for cid, qty in love_cards.items() if qty > 0 and cid.isdigit() and 1 <= int(cid) <= TOTAL_LOVE_CARDS)
    love_owned_count = len(user_unique_love_ids)

    completed_list = []
    in_progress_list = []
    if moba_owned_count >= TOTAL_MOBA_CARDS:
        completed_list.append(f" <b>Mobile Legends</b> (Все {TOTAL_MOBA_CARDS} карт собраны!)")
    elif moba_owned_count > 0:
        in_progress_list.append(f" <b>Mobile Legends</b> — {moba_owned_count}/{TOTAL_MOBA_CARDS}")

    if love_owned_count >= TOTAL_LOVE_CARDS:
        completed_list.append(f"<b>Love is…</b> (Все {TOTAL_LOVE_CARDS} вкладышей собраны!)")
    elif love_owned_count > 0:
        in_progress_list.append(f" <b>Love is…</b> — {love_owned_count}/{TOTAL_LOVE_CARDS}")

    display_id = user.get('game_id') if user.get('game_id') else "Не добавлен"
    text = (f"Ценитель <b>MOBILE LEGENDS\n\n«{html.escape(user['nickname'])}»</b>\n"
            f"<blockquote><b>👾 GAME ID •</b> <i>{display_id}</i></blockquote>\n\n")

    text += "🎗️ <b>Собранные коллекции:</b>\n"
    if completed_list:
        text += "\n".join(completed_list) + "\n\n"
    else:
        text += "<i><blockquote>Пока нет полностью собранных коллекций</blockquote></i>\n\n"
    text += "<b>Текущие коллекции:</b>\n"
    if in_progress_list:
        text += f"<blockquote>"
        text += "\n".join(in_progress_list) + "\n"
        text += f"</blockquote>"
    else:
        if not completed_list and moba_owned_count == 0 and love_owned_count == 0:
            text += "<i><blockquote>Вы еще не начали собирать коллекции</blockquote></i>\n"
        else:
            text += "<i><blockquote>Все коллекции собраны!</blockquote></i>\n"

    text += ( f" \n<b>Игровая статистика:</b>\n"
        f"👾 Игры: {total_all_games}\n"
        f"🎗️ Винрейт: {all_winrate:.1f}%\n"
        f"⚜️ Макс ранг: {max_rank}\n")

    text += f"\n<b>История сезонов:</b> \n"
    text += f"<b>{current_active_display_season_id}</b>)\n"
    text += f"<blockquote>"

    if not history:
        text += "<i>История прошлых сезонов пока пуста.</i>\n\n"
    else:
        for row in history:
            s_games = row['total_games'] or 0
            rank_val = row['final_rank']
            if isinstance(rank_val, int) or (isinstance(rank_val, str) and rank_val.isdigit()):
                rank_result = get_rank_info(int(rank_val))
                r_name = rank_result[0] if isinstance(rank_result, tuple) and len(rank_result) > 0 else str(rank_result)
            else:
                r_name = str(rank_val or "—")
            text += f"• <b>{row['season_id']}</b>: {s_games} игр (Ранг: {r_name})\n"
        text += "\n"
    text += f"</blockquote>"

    keyboard = [[InlineKeyboardButton("< Назад", callback_data="back_to_moba_profile")]]
    reply_markup = InlineKeyboardMarkup(keyboard)
    if query.message.photo:
        if not await safe_delete_message(query, context):
            return
        msg = await context.bot.send_message(
            chat_id=query.message.chat_id,
            text=text,
            reply_markup=reply_markup,
            parse_mode=ParseMode.HTML, )
        NOTEBOOK_MENU_OWNERSHIP[(msg.chat_id, msg.message_id)] = user_id
    else:
        await safe_edit_message_text(query, text, reply_markup)


async def premium_info(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    is_admin = (user_id == ADMIN_ID)
    user = await asyncio.to_thread(get_moba_user, user_id)
    now = datetime.now(timezone.utc)
    premium_until = user.get("premium_until")
    if premium_until and premium_until.tzinfo is None:
        premium_until = premium_until.replace(tzinfo=timezone.utc)
    if premium_until and premium_until > now:
        date_str = premium_until.strftime("%d.%m")
        status_text = f"<blockquote>Действует до {date_str} </blockquote>"
    else:
        status_text = "<blockquote>Не активирован</blockquote>"
    text = (
        "🚀 <b>Premium</b>\n\n"
        f"{status_text}\n"
        "<blockquote>• 🔥 Шанс на особые карты увеличен на 10%\n"
        "• ⏳ Время получения следующей карты снижено на 25%\n"
        "• <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  Выпадение БО увеличено на 20 %\n"
        "• 🚀 Значок в топе\n\n"
        "Срок действия при покупке • 30 дней</blockquote>")
    if is_admin:
        keyboard = [
            [InlineKeyboardButton("🚀 Активировать бесплатно (Создатель 🎁)", callback_data="admin_free_premium_30")]]
    else:
        invoice_link = await context.bot.create_invoice_link(
            title="Премиум",
            description="30 дней подписки",
            payload="premium_30",
            provider_token="",
            currency="XTR",
            prices=[LabeledPrice("Цена", 10)])
        keyboard = [[InlineKeyboardButton("🚀 Купить за 10 • ⭐️", url=invoice_link, api_kwargs={"style": "success"})]]
    await update.message.reply_text(text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode=ParseMode.HTML)


def get_server_time():
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


def get_moba_user_rank(user_id, field, chat_id=None):
    conn = None
    cursor = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=DictCursor)
        if field == "stars_all":
            db_field = "stars_all_time"
        else:
            db_field = field  # stars, points и т.д.
        if field == "cards":
            cursor.execute("SELECT COUNT(id) AS cnt FROM moba_inventory WHERE user_id = %s", (user_id,))
            row = cursor.fetchone()
            current_val = row['cnt'] if row and row['cnt'] is not None else 0
            if current_val == 0:
                return "1000+"
            if chat_id is None:
                cursor.execute("""
                    SELECT COUNT(*) AS greater_cnt FROM (
                        SELECT user_id, COUNT(id) AS card_count
                        FROM moba_inventory
                        GROUP BY user_id
                    ) t
                    WHERE t.card_count > %s
                """, (current_val,))
                res = cursor.fetchone()
                greater = res['greater_cnt'] if res and res['greater_cnt'] is not None else 0
                return greater + 1
            else:
                cursor.execute("""
                    WITH my_count AS (
                        SELECT COUNT(id) AS cnt FROM moba_inventory WHERE user_id = %s
                    ), chat_counts AS (
                        SELECT mca.user_id,
                               COALESCE(t.card_count, 0) AS card_count
                                                       FROM moba_chat_activity mca
                        LEFT JOIN (
                            SELECT user_id, COUNT(id) AS card_count
                            FROM moba_inventory
                            GROUP BY user_id
                        ) t ON t.user_id = mca.user_id
                        WHERE mca.chat_id = %s
                    )
                    SELECT (SELECT COUNT(*) FROM chat_counts WHERE card_count > (SELECT cnt FROM my_count)) AS greater_cnt
                    FROM my_count
                """, (user_id, chat_id))
                res = cursor.fetchone()
                greater = res['greater_cnt'] if res and res['greater_cnt'] is not None else 0
                return greater + 1
        cursor.execute(f"SELECT {db_field} FROM moba_users WHERE user_id = %s", (user_id,))
        user_stat = cursor.fetchone()
        current_val = None
        if user_stat:
            current_val = user_stat.get(db_field)
        if current_val is None:
            current_val = 0
        if current_val == 0:
            return "1000+"
        if chat_id is None:
            cursor.execute(f"""
                SELECT COUNT(u.user_id) AS cnt
                FROM moba_users u
                WHERE (u.{db_field} > %s OR (u.{db_field} = %s AND u.user_id < %s))
            """, (current_val, current_val, user_id))
            res = cursor.fetchone()
            cnt = res['cnt'] if res and res['cnt'] is not None else 0
            return cnt + 1
        else:
            cursor.execute(f"""
                SELECT COUNT(u.user_id) AS cnt
                FROM moba_users u
                JOIN moba_chat_activity mca ON u.user_id = mca.user_id
                WHERE mca.chat_id = %s
                  AND ((u.{db_field} > %s) OR (u.{db_field} = %s AND u.user_id < %s))
            """, (chat_id, current_val, current_val, user_id))
            res = cursor.fetchone()
            cnt = res['cnt'] if res and res['cnt'] is not None else 0
            return cnt + 1
    except Exception as e:
        logger.error(f"Error in get_moba_user_rank(user_id={user_id}, field={field}, chat_id={chat_id}): {e}",exc_info=True)
        return "—"
    finally:
        try:
            if cursor:
                cursor.close()
        except Exception:
            pass
        try:
            if conn:
                conn.close()
        except Exception:
            pass

MOBA_TOP_PAGE_SIZE = 20
_TG_NAME_CACHE: dict[int, str] = {}

def _get_moba_total_count(category: str, chat_id: Optional[int] = None) -> int:
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        join_clause = ""
        where_clause = ""
        params = []
        if chat_id is not None:
            join_clause = "JOIN moba_chat_activity mca ON u.user_id = mca.user_id"
            where_clause = "WHERE mca.chat_id = %s"
            params.append(chat_id)
        if category == "points":
            cond = "WHERE u.points > 0" if chat_id is None else f"{where_clause} AND u.points > 0"
            sql = f"SELECT COUNT(*) FROM moba_users u {join_clause} {cond}"
        elif category == "cards":
            cond = where_clause if chat_id is not None else ""
            sql = ( f"SELECT COUNT(DISTINCT u.user_id) FROM moba_users u "
                f"INNER JOIN moba_inventory i ON u.user_id = i.user_id {join_clause} {cond}" )
        elif category == "stars_season":
            cond = "WHERE u.stars > 0" if chat_id is None else f"{where_clause} AND u.stars > 0"
            sql = f"SELECT COUNT(*) FROM moba_users u {join_clause} {cond}"
        elif category == "stars_all":
            cond = "WHERE u.stars_all_time > 0" if chat_id is None else f"{where_clause} AND u.stars_all_time > 0"
            sql = f"SELECT COUNT(*) FROM moba_users u {join_clause} {cond}"
        else:
            return 0
        cursor.execute(sql, tuple(params))
        res = cursor.fetchone()
        return res[0] if res else 0
    except Exception as e:
        logger.error("Ошибка подсчёта игроков топа (%s): %s", category, e)
        return 0
    finally:
        if conn:
            conn.close()


def _get_name_from_db_sync(uid: int) -> str:
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            try:
                cur.execute(
                    "SELECT first_name, username FROM gospel_users WHERE user_id = %s",
                    (uid,),)
                row = cur.fetchone()
                if row:
                    if row[0] and str(row[0]).strip():
                        return str(row[0]).strip()
                    if row[1] and str(row[1]).strip():
                        return str(row[1]).strip().lstrip("@")
            except Exception:
                pass

            try:
                cur.execute(
                    "SELECT telegram_username FROM moba_users WHERE user_id = %s",
                    (uid,),)
                row = cur.fetchone()
                if row and row[0] and str(row[0]).strip():
                    return str(row[0]).strip().lstrip("@")
            except Exception:
                pass

            try:
                cur.execute(
                    "SELECT title FROM broadcast_chats WHERE chat_id = %s",
                    (uid,), )
                row = cur.fetchone()
                if row and row[0] and str(row[0]).strip():
                    return str(row[0]).strip()
            except Exception:
                pass
    except Exception:
        pass
    finally:
        if conn:
            conn.close()
    return ""


async def _get_telegram_name(context: ContextTypes.DEFAULT_TYPE, uid: Optional[int]) -> str:
    if not uid:
        return "моблер"
    if uid in _TG_NAME_CACHE:
        return _TG_NAME_CACHE[uid]
    db_name = await asyncio.to_thread(_get_name_from_db_sync, uid)
    if db_name:
        _TG_NAME_CACHE[uid] = db_name
        return db_name
    try:
        chat = await context.bot.get_chat(uid)
        name = chat.first_name or ""
        if chat.last_name:
            name = f"{name} {chat.last_name}".strip()
        if not name and chat.username:
            name = chat.username.strip()
        if name:
            _TG_NAME_CACHE[uid] = name
            return name
    except Exception:
        pass
    last_4 = str(uid)[-4:]
    fallback = f'<a href="tg://user?id={uid}">моблер • {last_4}</a>'
    _TG_NAME_CACHE[uid] = fallback
    return fallback

MOBA_TOP_COOLDOWN_SECONDS = 60
_MOBA_TOP_COOLDOWN_TS: dict[int, float] = {}


async def _check_moba_top_cooldown(update: Update) -> bool:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg:
        return False
    if user.id == ADMIN_ID:
        return True
    now = time.time()
    last_ts = _MOBA_TOP_COOLDOWN_TS.get(user.id, 0.0)
    elapsed = now - last_ts
    if elapsed < MOBA_TOP_COOLDOWN_SECONDS:
        wait = max(1, int(MOBA_TOP_COOLDOWN_SECONDS - elapsed))
        await msg.reply_text(
            f"⏳ Топ можно вызывать раз в минуту.\n"
            f"Подождите ещё <b>{wait} сек.</b>",
            parse_mode=ParseMode.HTML,  )
        return False
    _MOBA_TOP_COOLDOWN_TS[user.id] = now
    return True


async def _build_moba_leaderboard_message(  context: ContextTypes.DEFAULT_TYPE,   chat_id: int | None,  view: str, scope: str, page: int = 1,
        current_user_id: int | None = None, owner_id: int | None = None,) -> tuple[str, InlineKeyboardMarkup]:
    filter_chat = chat_id if scope == "chat" else None
    menu_owner_id = owner_id if owner_id is not None else current_user_id
    owner_suffix = f"_u:{menu_owner_id}" if menu_owner_id else ""
    metric_map = {
        "season": "stars_season",
        "all": "stars_all",
        "cards": "cards", }
    order_by = metric_map.get(view, "stars_season")
    total_count = await asyncio.to_thread(_get_moba_total_count, order_by, filter_chat)
    total_pages = max(1, (total_count + MOBA_TOP_PAGE_SIZE - 1) // MOBA_TOP_PAGE_SIZE)
    page = max(1, min(page, total_pages))

    offset = (page - 1) * MOBA_TOP_PAGE_SIZE
    leaderboard_data = await asyncio.to_thread(
        get_moba_leaderboard_paged,
        order_by,
        MOBA_TOP_PAGE_SIZE,
        offset,
        chat_id=filter_chat, )

    user_rank = None
    if current_user_id:
        rank_metric = "stars" if view == "season" else ("stars_all_time" if view == "all" else "cards")
        user_rank = await asyncio.to_thread(
            get_moba_user_rank, current_user_id, rank_metric, chat_id=filter_chat)

    view_titles = {
        "season": "👾 MOBA.GAMES Текущий сезон",
        "all": "👾 MOBA.GAMES За все время",
        "cards": "🃏 MOBA.CARDS", }
    scope_title = "Рейтинг чата" if scope == "chat" else "Глобальный рейтинг"
    title = f"🏆 <b>MOBA • {scope_title}</b>\n{view_titles.get(view, '')}"
    message_text = f"{title}\n\n"

    if not leaderboard_data:
        message_text += "<blockquote><i>Пока нет активных пользователей.</i></blockquote>"
        if user_rank:
            message_text += f"\n<i>— Вы на {user_rank} месте</i>"
    else:
        tg_name_tasks = []
        for r in leaderboard_data:
            uid = r.get("user_id")
            raw_nick = (r.get("nickname") or "").strip()
            if not raw_nick or raw_nick.lower() == "моблер":
                tg_name_tasks.append(_get_telegram_name(context, uid))
            else:
                tg_name_tasks.append(asyncio.sleep(0, result=raw_nick))
        resolved_names = await asyncio.gather(*tg_name_tasks)
        now = datetime.now(timezone.utc)
        start_rank = offset + 1
        lines = []
        for idx, r in enumerate(leaderboard_data):
            rank = start_rank + idx
            nick = resolved_names[idx]
            if not nick.startswith("<a href="):
                nick = html.escape(nick)
            is_prem = bool(r.get("premium_until") and r["premium_until"] > now)
            prem_icon = "🚀 " if is_prem else ""
            val = r.get("val", 0)
            if view in ("season", "all"):
                rank_res = get_rank_info(val)
                rank_name = rank_res[0] if isinstance(rank_res, (tuple, list)) else str(rank_res)
                star_info = (
                    f" [{rank_res[1]}]"
                    if isinstance(rank_res, (tuple, list)) and len(rank_res) > 1 and rank_res[1]
                    else "" )
                score_str = f"{rank_name}{star_info}"
            else:
                score_str = f"<b>{val}</b> шт."
            lines.append(f"<code>{rank}.</code> {prem_icon}{nick} — {score_str}")
        message_text += f"<blockquote>{chr(10).join(lines)}</blockquote>"
        if user_rank:
            message_text += f"\n<i>— Вы на {user_rank} месте</i>"
    keyboard_buttons = []
    mode_row = []
    if view != "season":
        mode_row.append(
            InlineKeyboardButton("⚡️ Сезон", callback_data=f"mobatop_v:season_s:{scope}_p:1{owner_suffix}"))
    if view != "all":
        mode_row.append(
            InlineKeyboardButton("🪐 За всё время", callback_data=f"mobatop_v:all_s:{scope}_p:1{owner_suffix}"))
    if view != "cards":
        mode_row.append(
            InlineKeyboardButton("🃏 По картам", callback_data=f"mobatop_v:cards_s:{scope}_p:1{owner_suffix}"))
    if mode_row:
        keyboard_buttons.append(mode_row)
    if total_pages > 1:
        nav_row = []
        if page > 1:
            nav_row.append(
                InlineKeyboardButton("< Назад", callback_data=f"mobatop_v:{view}_s:{scope}_p:{page - 1}{owner_suffix}") )
        nav_row.append(
            InlineKeyboardButton(f"{page}/{total_pages}", callback_data=f"mobatop_ignore{owner_suffix}"))
        if page < total_pages:
            nav_row.append(
                InlineKeyboardButton("Вперед >", callback_data=f"mobatop_v:{view}_s:{scope}_p:{page + 1}{owner_suffix}"))
        keyboard_buttons.append(nav_row)
    return message_text, InlineKeyboardMarkup(keyboard_buttons)


async def moba_top_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user:
        return
    data = query.data or ""
    owner_id = None
    view = "season"
    scope = "global"
    page = 1
    try:
        for token in data.replace("mobatop_", "").split("_"):
            if token.startswith("v:"):
                view = token.split(":", 1)[1]
            elif token.startswith("s:"):
                scope = token.split(":", 1)[1]
            elif token.startswith("p:"):
                page = int(token.split(":", 1)[1])
            elif token.startswith("u:"):
                owner_id = int(token.split(":", 1)[1])
    except Exception as parse_err:
        logger.warning("Ошибка парсинга callback топа (%s): %s", data, parse_err)
    if owner_id is None and query.message:
        owner_id = NOTEBOOK_MENU_OWNERSHIP.get((query.message.chat_id, query.message.message_id))
    if owner_id is not None and query.from_user.id != owner_id:
        await query.answer("⛔️ Эти кнопки может нажимать только тот, кто вызвал топ!", show_alert=True)
        return
    await query.answer()
    if data.startswith("mobatop_ignore"):
        return
    target_chat_id = None
    if scope == "chat" and query.message and query.message.chat:
        if query.message.chat.type in ("group", "supergroup"):
            target_chat_id = query.message.chat.id
    msg_text, markup = await _build_moba_leaderboard_message(
        context=context,
        chat_id=target_chat_id,
        view=view,
        scope=scope,
        page=page,
        current_user_id=query.from_user.id,
        owner_id=owner_id or query.from_user.id,)
    try:
        await query.edit_message_text(text=msg_text, reply_markup=markup, parse_mode=ParseMode.HTML)
        if query.message:
            NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = owner_id or query.from_user.id
    except BadRequest as e:
        if "Message is not modified" not in str(e):
            logger.warning("mobatop_callback_handler edit error: %s", e)


async def moba_top_global_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if not update.callback_query:
        if not await _check_moba_top_cooldown(update):
            return
    msg_text, markup = await _build_moba_leaderboard_message(
        context=context,
        chat_id=None,
        view="season",
        scope="global",
        page=1,
        current_user_id=user_id,
        owner_id=user_id, )
    if update.callback_query:
        await update.callback_query.answer()
        await update.callback_query.edit_message_text(
            text=msg_text,
            reply_markup=markup,
            parse_mode=ParseMode.HTML,)
        if update.callback_query.message:
            NOTEBOOK_MENU_OWNERSHIP[
                (update.callback_query.message.chat_id, update.callback_query.message.message_id)] = user_id
    else:
        sent = await update.effective_message.reply_text(
            text=msg_text,
            reply_markup=markup,
            parse_mode=ParseMode.HTML, )
        NOTEBOOK_MENU_OWNERSHIP[(sent.chat_id, sent.message_id)] = user_id


async def moba_top_chat_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    user_id = update.effective_user.id

    if not chat or chat.type == "private":
        text = ( "❗️ <b>Эта команда работает только в беседах и группах.</b>\n\n"
            "<blockquote>Чтобы посмотреть общий рейтинг всех игроков, "
            "используйте команду <code>/top</code> или напишите <b>«моба топ вся»</b>.</blockquote>"  )
        if update.callback_query:
            await update.callback_query.answer()
            await update.callback_query.edit_message_text(text=text, parse_mode=ParseMode.HTML)
        else:
            await update.effective_message.reply_text(text=text, parse_mode=ParseMode.HTML)
        return
    if not update.callback_query:
        if not await _check_moba_top_cooldown(update):
            return
    msg_text, markup = await _build_moba_leaderboard_message(
        context=context,
        chat_id=chat.id,
        view="season",
        scope="chat",
        page=1,
        current_user_id=user_id,
        owner_id=user_id, )
    if update.callback_query:
        await update.callback_query.answer()
        await update.callback_query.edit_message_text(
            text=msg_text,
            reply_markup=markup,
            parse_mode=ParseMode.HTML,)
        if update.callback_query.message:
            NOTEBOOK_MENU_OWNERSHIP[
                (update.callback_query.message.chat_id, update.callback_query.message.message_id)] = user_id
    else:
        sent = await update.effective_message.reply_text(
            text=msg_text,
            reply_markup=markup,
            parse_mode=ParseMode.HTML, )
        NOTEBOOK_MENU_OWNERSHIP[(sent.chat_id, sent.message_id)] = user_id


async def handle_moba_top_display(update: Update, context: ContextTypes.DEFAULT_TYPE, scope: str = "chat",page: int = 1,):
    if scope == "global":
        await moba_top_global_command(update, context)
    else:
        await moba_top_chat_command(update, context)


async def moba_top_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await moba_top_global_command(update, context)


async def get_cards_for_pack(rarity):
    card_names = {"1": ["Обычная карта 1", "Обычная карта 2", "Обычная карта 3"],
        "2": ["Редкая карта 1", "Редкая карта 2", "Редкая карта 3"],
        "3": ["Эпическая карта 1", "Эпическая карта 2", "Эпическая карта 3"],
        "4": ["Легендарная карта 1", "Легендарная карта 2", "Легендарная карта 3"],
        "5": ["Мифическая карта 1", "Мифическая карта 2", "Мифическая карта 3"],
        "ltd": ["Эксклюзивная карта 1", "Эксклюзивная карта 2", "Эксклюзивная карта 3"] }
    return card_names.get(rarity, [])


def as_utc(value):
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


async def check_shop_reset(user):
    if user is None:
        raise ValueError("Профиль пользователя не загружен")
    now = datetime.now(timezone.utc)
    last_daily = user.get("last_daily_reset")
    if last_daily and last_daily.tzinfo is None:
        last_daily = last_daily.replace(tzinfo=timezone.utc)
    today_utc = now.date()
    if last_daily is None or last_daily.astimezone(timezone.utc).date() < today_utc:
        user["bought_booster_today"] = 0
        user["last_daily_reset"] = now
    last_weekly = user.get("last_weekly_reset")
    if last_weekly and last_weekly.tzinfo is None:
        last_weekly = last_weekly.replace(tzinfo=timezone.utc)
    monday_utc = (now - timedelta(days=now.weekday())).date()
    if (last_weekly is None or last_weekly.astimezone(timezone.utc).date() < monday_utc):
        user["bought_luck_week"] = 0
        user["bought_protection_week"] = 0
        user["last_weekly_reset"] = now
    return user


async def create_shop_keyboard(user, bot):
    user_id = user['user_id']
    is_admin = (user_id == ADMIN_ID)
    if is_admin:
        premium_btn = InlineKeyboardButton("🚀 Premium ", callback_data="admin_free_premium_30")
    else:
        premium_invoice_link = await bot.create_invoice_link(
            title="Премиум",
            description="30 дней подписки",
            payload="premium_30",
            provider_token="",
            currency="XTR",
            prices=[LabeledPrice("Цена", 10)])
        premium_btn = InlineKeyboardButton("🚀 Premium", url=premium_invoice_link)
    keyboard = [[InlineKeyboardButton(f"⚡️ Бустер {user.get('bought_booster_today', 0)}/{SHOP_BOOSTER_DAILY_LIMIT}", callback_data="booster_item"),
         InlineKeyboardButton(f"💎 Алмазы", callback_data="diamond_item")],
        [InlineKeyboardButton(f"🍀 Удача {user.get('bought_luck_week', 0)}/{SHOP_LUCK_WEEKLY_LIMIT}", callback_data="luck_item"),
         InlineKeyboardButton(f"💰 БО", callback_data="coins_item")],
        [InlineKeyboardButton(f"🛡 Защита {user.get('bought_protection_week', 0)}/{SHOP_PROTECT_WEEKLY_LIMIT}",callback_data="protect_item"),
         InlineKeyboardButton(f"🔖 Наборы", callback_data="shop_packs")],
        [premium_btn]]
    return keyboard
from datetime import datetime, timedelta, timezone


def _next_midnight_utc(now: datetime) -> datetime:
    if now.tzinfo is None or now.tzinfo.utcoffset(now) is None:
        now = now.replace(tzinfo=timezone.utc)
    tomorrow = now.date() + timedelta(days=1)
    return datetime.combine(tomorrow, datetime.min.time(), tzinfo=timezone.utc)


def _next_monday_utc(now: datetime) -> datetime:
    if now.tzinfo is None or now.tzinfo.utcoffset(now) is None:
        now = now.replace(tzinfo=timezone.utc)
    days_until_monday = (7 - now.weekday()) % 7
    if days_until_monday == 0:
        days_until_monday = 7
    next_monday = now.date() + timedelta(days=days_until_monday)
    return datetime.combine(next_monday, datetime.min.time(), tzinfo=timezone.utc)


def _format_timedelta_short(td: timedelta) -> str:
    total = max(0, int(td.total_seconds()))
    days, remainder = divmod(total, 86400)
    hours, remainder = divmod(remainder, 3600)
    minutes, seconds = divmod(remainder, 60)
    parts = []
    for value, suffix in ( (days, "д"),  (hours, "ч"), (minutes, "м"),(seconds, "с"),):
        if value:
            parts.append(f"{value}{suffix}")
    return " ".join(parts[:3]) or "0с"


async def get_moon_status(user_id, context, current_chat_id):
    if not CHAT_ISSUE_USERNAME:
        return ""
    try:
        chat_member = await context.bot.get_chat_member(f"@{CHAT_ISSUE_USERNAME}", user_id)
        if chat_member.status in ('member', 'creator', 'administrator'):
            return "🌙"
    except Exception as e:
        logger.debug(f"Ошибка проверки членства в @{CHAT_ISSUE_USERNAME} для {user_id}: {e}")
        pass
    return ""


async def shop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    user = await asyncio.to_thread(get_moba_user, user_id)
    user = await check_shop_reset(user)
    await asyncio.to_thread(save_moba_user, user)
    now = datetime.now(timezone.utc)
    logger.info(
        "Лимиты магазина user=%s: booster=%s luck=%s protect=%s daily_reset=%s weekly_reset=%s",
        user_id,
        user.get("bought_booster_today"),
        user.get("bought_luck_week"),
        user.get("bought_protection_week"),
        user.get("last_daily_reset"),
        user.get("last_weekly_reset"),)

    keyboard_rows = await create_shop_keyboard(user, context.bot)
    rich_html = _build_shop_rich_html(user, now, keyboard_rows)
    if update.callback_query:
        query = update.callback_query
        if query.message:
            await edit_rich_message(
                bot_token=context.bot.token,
                chat_id=query.message.chat_id,
                message_id=query.message.message_id,
                html_content=rich_html, )
            NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = user_id
    else:
        chat_id = update.effective_chat.id
        sent = await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat_id,
            html_content=rich_html,
            reply_to_message_id=update.message.message_id if update.message else None,  )
        if sent and "message_id" in sent:
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, sent["message_id"])] = user_id


async def handle_pack_purchase(query: CallbackQuery, context: ContextTypes.DEFAULT_TYPE, user, pack_type: str):
    user_id = user['user_id']
    is_admin = (user_id == ADMIN_ID)
    price = PACK_PRICES.get(pack_type)
    diamond_emoji = "<tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji>"
    if not price:
        return "<b>💢 Неизвестный тип набора</b>"
    if not is_admin and user["diamonds"] < price:
        return ("<b>💢 Покупка не совершена</b>"
            f"<blockquote>{diamond_emoji} Не хватает алмазов!</blockquote>")
    if not is_admin:
        user["diamonds"] -= price
    await asyncio.to_thread(save_moba_user, user)
    gained_cards_info = []
    inventory = await asyncio.to_thread(get_user_inventory, user_id)
    initial_owned_card_ids = {c['card_id'] for c in inventory}
    current_pack_owned_card_ids = initial_owned_card_ids.copy()
    for _ in range(CARDS_PER_PACK):
        possible_card_ids = [card_id for card_id, rarity_name in FIXED_CARD_RARITIES.items()
            if rarity_name in PACK_RARITIES_MAP.get(pack_type, [])]
        if not possible_card_ids:
            chosen_card_id = random.choice(list(CARDS.keys()))
        else:
            chosen_card_id = random.choice(possible_card_ids)
            was_initially_repeat = chosen_card_id in current_pack_owned_card_ids
            if was_initially_repeat:
                if random.random() < 0.40:
                    unowned_of_this_rarity = [ cid for cid in possible_card_ids if cid not in current_pack_owned_card_ids ]
                    if unowned_of_this_rarity:
                        chosen_card_id = random.choice(unowned_of_this_rarity)
                        was_initially_repeat = False
        is_repeat = chosen_card_id in current_pack_owned_card_ids
        current_pack_owned_card_ids.add(chosen_card_id)
        chosen_rarity = FIXED_CARD_RARITIES.get(chosen_card_id, "regular card")
        card_info = CARDS[chosen_card_id]
        card_stats = generate_card_stats(chosen_rarity, card_info, is_repeat=is_repeat)
        await asyncio.to_thread(add_card_to_inventory, user_id, { "card_id": chosen_card_id,   "name": card_info["name"], "collection": card_info.get("collection", " "),  "rarity": chosen_rarity,  "bo": card_stats["bo"], "points": card_stats["points"], "diamonds": card_stats["diamonds"] })
        gained_cards_info.append({ "name": card_info["name"], "rarity": chosen_rarity, "diamonds_gained": card_stats["diamonds"],"is_repeat": is_repeat,})
        if is_repeat:
            user["diamonds"] += card_stats["diamonds"]
            await asyncio.to_thread(save_moba_user, user)
    cards_lines = []
    for card_data in gained_cards_info:
        card_name_safe = html.escape(str(card_data['name']))
        rarity_safe = html.escape(str(card_data['rarity']))
        if card_data['is_repeat']:
            repeat_text = f" <i>(Повторка: +{card_data['diamonds_gained']} {diamond_emoji})</i>"
        else:
            repeat_text = ""
        cards_lines.append(f"• <b>{card_name_safe}</b> ({rarity_safe}){repeat_text}")
    price_text = (f"0 {diamond_emoji} (Бесплатно для Создателя 🎁)"  if is_admin else f"{price} {diamond_emoji}" )
    result_message = ("<b>🧧 Набор приобретен!</b><br>"
        "Вы получили:<br>"
        f"<blockquote>{'<br>'.join(cards_lines)}</blockquote>"
        f"<b>Списано:</b> {price_text}")
    return result_message


async def _edit_or_send_rich(query, context, text_html: str, rows) -> None:
    buttons_html = inline_rows_to_rich_html(rows)
    rich_html = f"{text_html}{buttons_html}"
    if query.message:
        await edit_rich_message(
            context.bot.token,
            query.message.chat_id,
            query.message.message_id,
            rich_html, )
    else:
        await send_rich_message(
            context.bot.token,
            query.from_user.id,
            rich_html,)


@check_menu_owner
async def shop_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    user_id = query.from_user.id
    data = query.data
    user = await asyncio.to_thread(get_moba_user, user_id)
    logger.info(f"Callback data received: {data} from user {user_id}")
    if data and data.startswith("admin_free_"):
        if user_id != ADMIN_ID:
            await query.answer("❌ Эта функция доступна только Создателю бота!", show_alert=True)
            return
        await query.answer()
        payload = data.replace("admin_free_", "")
        back_kb = [[InlineKeyboardButton("🛍 В магазин", callback_data="back_to_shop")]]
        if payload.startswith("diamonds_"):
            try:
                amount = int(payload.split("_")[1])
                user["diamonds"] += amount
                await asyncio.to_thread(save_moba_user, user)
                text = (
                    f"🎁 <b>Успешно зачислено!</b>\n\n"
                    f"Вы получили <b>{amount} <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> </b> за 0 ⭐️ (Привилегия Создателя).\n"
                    f"Ваш баланс: <b>{user['diamonds']} <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> </b>")
                await _edit_or_send_rich(query, context, text, back_kb)
            except Exception:
                await query.answer("Ошибка начисления", show_alert=True)

        elif payload.startswith("coins_"):
            try:
                amount = int(payload.split("_")[1])
                user["coins"] += amount
                await asyncio.to_thread(save_moba_user, user)
                text = ( f"🎁 <b>Успешно зачислено!</b>\n\n"
                    f"Вы получили <b>{amount} <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  БО</b> за 0 ⭐️ (Привилегия Создателя).\n"
                    f"Ваш баланс: <b>{user['coins']} БО</b>" )
                await _edit_or_send_rich(query, context, text, back_kb)
            except Exception:
                await query.answer("Ошибка начисления", show_alert=True)

        elif payload == "premium_30":
            current_time_utc = datetime.now(timezone.utc)
            if ( user.get("premium_until")and user["premium_until"] > current_time_utc):
                user["premium_until"] += timedelta(days=30)
            else:
                user["premium_until"] = current_time_utc + timedelta(days=30)
            await asyncio.to_thread(save_moba_user, user)
            success_text = (  "🚀 <b>Premium активирован бесплатно!</b>\n\n"
                "Срок вашего Premium статуса успешно продлен на 30 дней за 0 ⭐️." )
            await _edit_or_send_rich(query, context, success_text, back_kb)
        return

    if data and data.startswith("confirm_pack_"):
        await query.answer()
        pack_type = data.split("_")[-1]
        pack_info = {
            "1": {"name": "Regular pack (1★)", "price": 1100},
            "2": {"name": "Rare pack (2★)", "price": 1300},
            "3": {"name": "Exclusive pack (3★)", "price": 1600},
            "4": {"name": "Epic pack (4★)", "price": 2100},
            "5": {"name": "Collectible pack (5★)", "price": 3000},
            "ltd": {"name": "LIMITED pack (Эксклюзив)", "price": 5000},
        }
        info = pack_info.get(pack_type, {"name": "Неизвестный набор", "price": 0})
        is_admin = (user_id == ADMIN_ID)
        diamond_emoji = "<tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji>"
        price_display = (
            f"0 {diamond_emoji} (Бесплатно для Создателя 🎁)"
            if is_admin
            else f"{info['price']} {diamond_emoji}"
        )
        confirm_text = (
            "<b>🛍 Подтверждение покупки набора</b>"
            f"<blockquote>• Набор: <b>{html.escape(info['name'])}</b><br>"
            f"• Стоимость: <b>{price_display}</b></blockquote>"
            "<i>Карты будут мгновенно добавлены в ваш инвентарь!</i>"
        )
        kb = [
            [
                InlineKeyboardButton("Купить", callback_data=f"do_buy_pack_{pack_type}", api_kwargs={"style": "success"}),
                InlineKeyboardButton("Отмена", callback_data="shop_packs"),
            ]
        ]
        await _edit_or_send_rich(query, context, confirm_text, kb)
        return


    if data and data.startswith("do_buy_pack_"):
        await query.answer()
        pack_type = data.split("_")[-1]
        result_message = await handle_pack_purchase(query, context, user, pack_type)
        keyboard_on_success = [[InlineKeyboardButton("Купить ещё", callback_data=f"do_buy_pack_{pack_type}", api_kwargs={"style": "success"})],
            [InlineKeyboardButton("< Назад", callback_data="back_to_shop")],]
        await _edit_or_send_rich(query, context, result_message, keyboard_on_success)
        return


    user = await asyncio.to_thread(get_moba_user, user_id)
    user = await check_shop_reset(user)  # Обновляем лимиты магазина
    await asyncio.to_thread(save_moba_user, user)
    await query.answer()
    item_type = None
    if data == "booster_item":
        item_type = "booster"
        booster_limit = SHOP_BOOSTER_DAILY_LIMIT
        bought_booster_today = user.get("bought_booster_today", 0)
        text = ( f"<b>⚡️Бустер [2500 бО ]</b>\n"
            f"<blockquote><b>MOBA.</b>Сокращает время ожидания карты на 2 часа. Суммируется с Premium</blockquote>\n"
            f"<b>Куплено сегодня {bought_booster_today}/{booster_limit}</b>")
        keyboard = [[InlineKeyboardButton("Купить", callback_data=f"do_buy_{item_type}", api_kwargs={"style": "success"})],
            [InlineKeyboardButton("< Назад", callback_data="back_to_shop")],]
        await _edit_or_send_rich(query, context, text, keyboard)
        return
    if data == "luck_item":
        item_type = "luck"
        luck_limit = SHOP_LUCK_WEEKLY_LIMIT
        bought_luck_week = user.get("bought_luck_week", 0)
        text = (f"<b>🍀 Удача [5000 бО ]</b>\n"
            f"<blockquote><b>MOBA.</b> Повышает шанс выпадения карты редкости epic и выше на 10 %  </blockquote>\n"
            f"<b>Куплено на этой неделе {bought_luck_week}/{luck_limit}</b>")
        keyboard = [[InlineKeyboardButton("Купить", callback_data=f"do_buy_{item_type}", api_kwargs={"style": "success"})],
            [InlineKeyboardButton("< Назад", callback_data="back_to_shop")], ]
        await _edit_or_send_rich(query, context, text, keyboard)
        return

    if data == "protect_item":
        item_type = "protect"
        protect_limit = SHOP_PROTECT_WEEKLY_LIMIT
        bought_protection_week = user.get("bought_protection_week", 0)
        text = (f"<b>🛡 Защита [5000 бО ]</b>\n"
            f"<blockquote><b>MOBA.</b> При проигрыше вы не потеряете звезду!</blockquote>\n"
            f"<b>Куплено на этой неделе {bought_protection_week}/{protect_limit}</b>")
        keyboard = [ [InlineKeyboardButton("Купить", callback_data=f"do_buy_{item_type}", api_kwargs={"style": "success"})],
            [InlineKeyboardButton("< Назад", callback_data="back_to_shop")],]
        await _edit_or_send_rich(query, context, text, keyboard)
        return
        
    if data == "coins_item":
        try:
            await buy_coins_menu(query, context, user)
        except BadRequest as e:
            logger.warning(f"Failed to edit coins_item menu for user {user_id}: {e}")
            text = (
                "<tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  <b>Покупка БО за Звезды Telegram</b>\n"
                f"<b>Время сервера: {datetime.now(timezone.utc).strftime('%H:%M:%S')}</b>\n\n"
                "Нажмите на кнопку ниже, чтобы перейти к оплате:\n" )
            coins_pack_1_link = await context.bot.create_invoice_link(
                title="100 БО", description="Игровые боевые очки", payload="coins_100",
                provider_token="", currency="XTR", prices=[LabeledPrice("Цена", 1)])
            coins_pack_2_link = await context.bot.create_invoice_link(
                title="500 БО", description="Игровые боевые очки", payload="coins_500",
                provider_token="", currency="XTR", prices=[LabeledPrice("Цена", 4)] )
            kb = [[InlineKeyboardButton("100 БО (1 ⭐️)", url=coins_pack_1_link)],
                [InlineKeyboardButton("500 БО (4 ⭐️)", url=coins_pack_2_link)],
                [InlineKeyboardButton("< Назад", callback_data="back_to_shop")], ]
            target_chat_id = query.message.chat_id if query.message else user_id
            await send_rich_message(
                context.bot.token,
                target_chat_id,
                f"{text}{inline_rows_to_rich_html(kb)}", )
        return

    if data == "shop_packs":
        try:
            await shop_packs_diamonds(query, user)
        except BadRequest as e:
            logger.warning(f"Failed to edit shop_packs menu for user {user_id}: {e}")
            text = ("📦 <b>Магазин наборов карт</b>\n"
                "Карты выпадают случайным образом из соответствующей редкости и добавляются в инвентарь!\n\n"
                f"<tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji>  Ваш баланс: {user['diamonds']}\n\n"
                "<b>Наборы за Алмазы:</b>\n"
                "1★ (3 шт) — 1800 <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> \n"
                "2★ (3 шт) — 2300 <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> \n"
                "3★ (3 шт) — 3400 <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> \n"
                "4★ (3 шт) — 5700 <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> \n"
                "5★ (3 шт) — 7500 <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> \n"
                "LTD (3 шт) — 15000 <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji>  (Эксклюзивные карты)")
            kb = [[InlineKeyboardButton("Regular\n1800<tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> ", callback_data="buy_pack_1"),
                 InlineKeyboardButton("RARE", callback_data="buy_pack_2")],
                [InlineKeyboardButton("EXCLUSIVE", callback_data="buy_pack_3"),
                 InlineKeyboardButton("EPIC", callback_data="buy_pack_4")],
                [InlineKeyboardButton("COLLECTIBLE", callback_data="buy_pack_5"),
                 InlineKeyboardButton("LIMITED", callback_data="buy_pack_ltd")],
                [InlineKeyboardButton("< Назад", callback_data="back_to_shop")],]
            target_chat_id = query.message.chat_id if query.message else user_id
            await send_rich_message(
                context.bot.token,
                target_chat_id,
                f"{text}{inline_rows_to_rich_html(kb)}", )
        return

    if data == "diamond_item":
        try:
            await buy_diamonds_menu(query, context, user)
        except BadRequest as e:
            logger.warning(f"Failed to edit diamond_item menu for user {user_id}: {e}")
            text = ("<tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji>  <b>Покупка Алмазов за Звезды Telegram</b>\n"
                f"<b>Время сервера: {datetime.now(timezone.utc).strftime('%H:%M:%S')}</b>\n\n"
                "Нажмите на кнопку ниже, чтобы перейти к оплате:\n" )
            diamond_pack_1_link = await context.bot.create_invoice_link(
                title="1000 Алмазов", description="Игровые алмазы", payload="diamonds_1000",
                provider_token="", currency="XTR", prices=[LabeledPrice("Цена", 5)] )
            diamond_pack_2_link = await context.bot.create_invoice_link(
                title="5000 Алмазов", description="Игровые алмазы", payload="diamonds_5000",
                provider_token="", currency="XTR", prices=[LabeledPrice("Цена", 20)])
            kb = [[InlineKeyboardButton("1000 Алмазов (5 ⭐️)", url=diamond_pack_1_link)],
                [InlineKeyboardButton("5000 Алмазов (20 ⭐️)", url=diamond_pack_2_link)],
                [InlineKeyboardButton("< Назад", callback_data="back_to_shop")],]
            target_chat_id = query.message.chat_id if query.message else user_id
            await send_rich_message(
                context.bot.token,
                target_chat_id,
                f"{text}{inline_rows_to_rich_html(kb)}",)
        return

    if data.startswith("confirm_buy_"):
        item_type = data.split("_")[2]
        price = 0
        currency = ""
        name = ""
        logger.info(f"DEBUG: Попытка покупки предмета: {item_type}")
        if item_type == "booster":
            price = 10
            currency = "БО"
            name = "Бустер ⚡️"
        elif item_type == "protect":
            price = 15
            currency = "БО"
            name = "Защиту 🛡"
        elif item_type == "diamond":
            price = 50
            currency = "БО"
            name = "Алмазы <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> "
        else:
            await query.answer(f"❌ Ошибка: предмет {item_type} не найден в списке магазина.", show_alert=True)
            return

        price_safe = html.escape(str(price))
        currency_safe = html.escape(currency)
        name_safe = html.escape(name)
        confirm_text = f"🛍 Подтверждение покупки\n {name_safe} • Цена [<tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji> {price_safe} {currency_safe}]"
        keyboard = [[InlineKeyboardButton("Купить", callback_data=f"do_buy_{item_type}", api_kwargs={"style": "success"})],
            [InlineKeyboardButton("< Назад", callback_data=f"{item_type}_item")],]
        await _edit_or_send_rich(query, context, confirm_text, keyboard)
        return

    if data.startswith("do_buy_"):
        item_type = data.split("_")[2]
        result_message = await handle_shop_purchase(query, user, item_type)
        final_text = f"{result_message}\n"

        # Проверяем, прошла ли покупка успешно
        is_success = "❌" not in str(result_message) and "недостаточно" not in str(result_message).lower()

        if is_success:
            await query.answer("Покупка совершена!", show_alert=True)
        else:
            await query.answer()

        # Загружаем обновлённые лимиты и баланс пользователя
        fresh_user = await asyncio.to_thread(get_moba_user, user_id)
        coins = fresh_user.get("coins", 0)
        can_buy_more = False

        if is_success:
            if item_type == "booster":
                can_buy_more = (
                    fresh_user.get("bought_booster_today", 0) < SHOP_BOOSTER_DAILY_LIMIT
                    and coins >= 2500
                )
            elif item_type == "luck":
                can_buy_more = (
                    fresh_user.get("bought_luck_week", 0) < SHOP_LUCK_WEEKLY_LIMIT
                    and coins >= 5000
                )
            elif item_type == "protect":
                can_buy_more = (
                    fresh_user.get("bought_protection_week", 0) < SHOP_PROTECT_WEEKLY_LIMIT
                    and coins >= 5000
                )

        # Кнопки в один ряд: красная «Купить ещё» (если можно) + «🛍 В МАГАЗИН»
        buttons_row = []
        if can_buy_more:
            buttons_row.append(
                InlineKeyboardButton(
                    "Купить ещё",
                    callback_data=f"do_buy_{item_type}",
                    api_kwargs={"style": "danger"},
                )
            )
        buttons_row.append(InlineKeyboardButton("< Назад", callback_data="back_to_shop"))

        keyboard_on_success = [buttons_row]
        await _edit_or_send_rich(query, context, final_text, keyboard_on_success)
        return


    if data == "back_to_shop":
        await shop(update, context)
        return

    if data.startswith("buy_pack_"):
        pack_type = data.split("_")[-1]
        result_message = await handle_pack_purchase(query, context, user, pack_type)
        keyboard_on_success = [[InlineKeyboardButton("Купить ещё", callback_data=f"buy_pack_{pack_type}", api_kwargs={"style": "success"})],
            [InlineKeyboardButton("< Назад", callback_data="back_to_shop")],]
        await _edit_or_send_rich(query, context, result_message, keyboard_on_success)
        return
    await query.answer("Неизвестное действие.", show_alert=True)


async def buy_coins_menu(query, context: ContextTypes.DEFAULT_TYPE, user):
    user_id = query.from_user.id
    is_admin = (user_id == ADMIN_ID)  
    text = ("<b><tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  Магазин БО </b>\n"
        "<blockquote>Используются для полезных покупок. Защита, Удача, Бустер — приятные бонусы за БО!</blockquote>"
        f"<b>Баланс: <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  {user.get('coins', 0)} БО</b>\n")
    packages = [(1000, 7),
        (5000, 34),
        (10000, 66),
        (15000, 98),
        (25000, 160),
        (50000, 300)]
    keyboard = []
    row = []
    for count, stars in packages:
        if is_admin:
            row.append(InlineKeyboardButton(f"{count} <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  ", callback_data=f"admin_free_coins_{count}"))
        else:
            link = await context.bot.create_invoice_link(
                title=f"{count} БО",
                description=f"Игровая валюта для MOBA бота",
                payload=f"coins_{count}",
                provider_token="",
                currency="XTR",
                prices=[LabeledPrice(f"{count} БО", stars)])
            row.append(InlineKeyboardButton(f"{count} <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  [{stars} ⭐️]", url=link))
        if len(row) == 1:
            keyboard.append(row)
            row = []
    if row:
        keyboard.append(row)
    keyboard.append([InlineKeyboardButton("< Назад", callback_data="back_to_shop")])
    await edit_rich_message(context.bot.token, query.message.chat_id,
                            query.message.message_id, f"{text}{inline_rows_to_rich_html(keyboard)}", )


def inline_rows_to_rich_html(rows) -> str:
    parts = []
    allowed_styles = {"success", "danger", "primary", "link"}
    for row in rows:
        if isinstance(row, InlineKeyboardButton):
            row = [row]
        buttons_html = []
        for btn in row:
            raw_text = str(getattr(btn, "text", "") or "")
            label = html.escape(raw_text, quote=True)
            label = re.sub(
                r"&lt;tg-emoji\s+emoji-id=['\"](\d+)['\"]&gt;(.*?)&lt;/tg-emoji&gt;",
                r"<tg-emoji emoji-id='\1'>\2</tg-emoji>",
                label,
                flags=re.IGNORECASE )
            extra = getattr(btn, "api_kwargs", None) or {}
            btn_style = extra.get("style")
            style_attr = f' style="{btn_style}"' if btn_style in allowed_styles else ""
            if getattr(btn, "callback_data", None):
                data = html.escape(str(btn.callback_data), quote=True)
                button_html = (  f'<tg-button type="callback_data" data="{data}"{style_attr}>'
                    f'{label}</tg-button>' )
            elif getattr(btn, "url", None):
                url = html.escape(str(btn.url), quote=True)
                button_html = ( f'<tg-button type="url" url="{url}"{style_attr}>'
                    f'{label}</tg-button>')
            else:
                continue
            buttons_html.append(button_html)
        if buttons_html:
            parts.append(f'<tg-button-row>{"".join(buttons_html)}</tg-button-row>')
    return "".join(parts)



async def edit_rich_message( bot_token: str, chat_id: int | str, message_id: int,  html_content: str,) -> dict | bool | None:
    url = f"https://api.telegram.org/bot{bot_token}/editMessageText"
    payload = { "chat_id": chat_id,
        "message_id": message_id,
        "rich_message": {"html": html_content}, }
    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.post(url, json=payload)
    data = resp.json()
    if not data.get("ok"):
        desc = str(data.get("description", ""))
        if "message is not modified" not in desc.lower():
            logger.error("Ошибка editMessageText (rich_message): %s", data)
        return None
    return data.get("result")

def _build_shop_rich_html(user: dict, now: datetime, keyboard_rows) -> str:
    booster_count = user.get('bought_booster_today', 0)
    booster_limit = SHOP_BOOSTER_DAILY_LIMIT
    luck_count = user.get('bought_luck_week', 0)
    luck_limit = SHOP_LUCK_WEEKLY_LIMIT
    protect_count = user.get('bought_protection_week', 0)
    protect_limit = SHOP_PROTECT_WEEKLY_LIMIT
    time_to_daily = _next_midnight_utc(now) - now
    time_to_weekly = _next_monday_utc(now) - now
    time_str = now.strftime("%H:%M:%S")
    coins = user.get('coins', 0)
    diamonds = user.get('diamonds', 0)
    custom_button_labels = {"diamond_item": '<tg-emoji emoji-id="5267077867220547369">💎</tg-emoji> Алмазы',
        "coins_item": '<tg-emoji emoji-id="5266998105382895459">🔥</tg-emoji> БО',}
    rows_html = []
    for row in keyboard_rows:
        btn_parts = []
        for btn in row:
            cb_data = getattr(btn, "callback_data", None)
            btn_url = getattr(btn, "url", None)
            label_html = custom_button_labels.get(  cb_data, html.escape(str(btn.text)),  )
            if cb_data is not None:
                safe_data = html.escape(str(cb_data), quote=True)
                btn_parts.append(f'<tg-button type="callback_data" data="{safe_data}">{label_html}</tg-button>'  )
            elif btn_url is not None:
                safe_url = html.escape(str(btn_url), quote=True)
                btn_parts.append(f'<tg-button type="url" url="{safe_url}">{label_html}</tg-button>')
        if btn_parts:
            rows_html.append(f"<tg-button-row>{''.join(btn_parts)}</tg-button-row>")
    buttons_html = "".join(rows_html)
    return (f"<b>🛍 Магазин</b>"
        f"<table>"
        f"<tr><th><tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  БО •  {coins}</th>"
        f"<th><tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji>  Алмазы •  {diamonds}</th></tr>"
        f"</table>"
        f"<b>Время сервера: {time_str}</b>\n"
        f"{buttons_html}" )


async def edit_shop_message(query: CallbackQuery, context: ContextTypes.DEFAULT_TYPE, user, now: datetime,premium_invoice_link, bo_invoice_link):
    now = datetime.now(timezone.utc)
    keyboard_rows = await create_shop_keyboard(user, context.bot)
    rich_html = _build_shop_rich_html(user, now, keyboard_rows)
    try:
        await edit_rich_message(
            bot_token=context.bot.token,
            chat_id=query.message.chat_id,
            message_id=query.message.message_id,
            html_content=rich_html, )
        NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = user['user_id']
    except Exception as e:
        logger.error(f"Error editing rich shop message: {e}", exc_info=True)


async def buy_diamonds_menu(query, context: ContextTypes.DEFAULT_TYPE, user):
    user_id = query.from_user.id
    is_admin = (user_id == ADMIN_ID)
    diamond_emoji = "<tg-emoji emoji-id='5267077867220547369'>💎</tg-emoji>"
    text = f"<b>{diamond_emoji} Магазин алмазов</b><br>"

    packages = [
        (50, 10),
        (100, 18),
        (200, 35),
        (400, 68),
        (600, 100),
        (1000, 165),
    ]

    rows_html = []
    for count, stars in packages:
        if is_admin:
            rows_html.append(
                f'<tg-button-row><tg-button type="callback_data" data="admin_free_diamonds_{count}">'
                f"{count} {diamond_emoji}</tg-button></tg-button-row>"
            )
        else:
            link = await context.bot.create_invoice_link(
                title=f"{count} Алмазов",
                description="Игровая валюта для MOBA бота",
                payload=f"diamonds_{count}",
                provider_token="",
                currency="XTR",
                prices=[LabeledPrice(f"{count} Алмазов", stars)],
            )
            safe_link = html.escape(str(link), quote=True)
            rows_html.append(
                f'<tg-button-row><tg-button type="url" url="{safe_link}">'
                f"{count} {diamond_emoji} [ {stars} ⭐️]</tg-button></tg-button-row>"
            )

    rows_html.append(
        '<tg-button-row><tg-button type="callback_data" data="back_to_shop">'
        "< Назад</tg-button></tg-button-row>"
    )

    await edit_rich_message(
        context.bot.token,
        query.message.chat_id,
        query.message.message_id,
        f"{text}{''.join(rows_html)}",
    )

async def buy_coins_menu(query, context: ContextTypes.DEFAULT_TYPE, user):
    user_id = query.from_user.id
    is_admin = (user_id == ADMIN_ID)
    bo_emoji = "<tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>"
    text = (
        f"<b>{bo_emoji} Магазин БО</b>"
        "<blockquote>Используются для полезных покупок. Защита, Удача, Бустер — приятные бонусы за БО!</blockquote>"
        f"<b>Баланс: {bo_emoji} {user.get('coins', 0)} БО</b><br>"
    )

    packages = [
        (1000, 7),
        (5000, 34),
        (10000, 66),
        (15000, 98),
        (25000, 160),
        (50000, 300),
    ]

    rows_html = []
    for count, stars in packages:
        if is_admin:
            rows_html.append(
                f'<tg-button-row><tg-button type="callback_data" data="admin_free_coins_{count}">'
                f"{count} {bo_emoji}</tg-button></tg-button-row>"
            )
        else:
            link = await context.bot.create_invoice_link(
                title=f"{count} БО",
                description="Игровая валюта для MOBA бота",
                payload=f"coins_{count}",
                provider_token="",
                currency="XTR",
                prices=[LabeledPrice(f"{count} БО", stars)],
            )
            safe_link = html.escape(str(link), quote=True)
            rows_html.append(
                f'<tg-button-row><tg-button type="url" url="{safe_link}">'
                f"{count} {bo_emoji} [{stars} ⭐️]</tg-button></tg-button-row>"
            )

    rows_html.append(
        '<tg-button-row><tg-button type="callback_data" data="back_to_shop">'
        "< Назад</tg-button></tg-button-row>"
    )

    await edit_rich_message(
        context.bot.token,
        query.message.chat_id,
        query.message.message_id,
        f"{text}{''.join(rows_html)}",
    )



async def start_payment_link(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()


async def handle_pre_checkout_query(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.pre_checkout_query
    await query.answer(ok=True)


async def handle_shop_purchase(query, user, item_type):
    if item_type == "booster":
        price = 2500
        if user["coins"] < price: return "💢 Недостаточно БО"
        if user.get("bought_booster_today",
                    0) >= SHOP_BOOSTER_DAILY_LIMIT: return "<b>💢 Покупка не совершена</b>\n<blockquote>Лимит на сегодня исчерпан</blockquote>"
        user["coins"] -= price
        user["bought_booster_today"] += 1
        user["pending_boosters"] = user.get("pending_boosters", 0) + 1
        await asyncio.to_thread(save_moba_user, user)
        return f"<b>🛍️ Покупка успешна!</b>\n<blockquote>⚡️Бустер • [{user['pending_boosters']} шт] в сумке</blockquote><b>Списано : <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  2500 БО</b>"
    elif item_type == "luck":
        price = 5000
        if user["coins"] < price: return "💢 Недостаточно БО"
        if user.get("bought_luck_week",
                    0) >= SHOP_LUCK_WEEKLY_LIMIT: return "<b>💢 Покупка не совершена</b>\n<blockquote>Лимит на неделю исчерпан</blockquote>"
        user["coins"] -= price
        user["bought_luck_week"] += 1
        user["luck_active"] = user.get("luck_active", 0) + 1
        await asyncio.to_thread(save_moba_user, user)
        return f"<b>🛍️ Покупка успешна!</b>\n<blockquote>🍀 Удача • [{user['luck_active']} шт] в сумке</blockquote><b>Списано : <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  5000 БО</b>"
    elif item_type == "protect":
        price = 5000
        if user["coins"] < price: return "💢 Недостаточно БО"
        if user.get("bought_protection_week",
                    0) >= SHOP_PROTECT_WEEKLY_LIMIT: return "<b>💢 Покупка не совершена</b>\n<blockquote>Лимит на неделю исчерпан</blockquote>"
        user["coins"] -= price
        user["bought_protection_week"] += 1
        user["protection_active"] = user.get("protection_active", 0) + 1
        await asyncio.to_thread(save_moba_user, user)
        return f"<b>🛍️ Покупка успешна!</b>\n<blockquote>🛡️Защита • [{user['protection_active']} шт ]  в сумке</blockquote><b>Списано : <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  5000 БО</b>"
    return "❌ Ошибка: предмет не найден."


async def shop_packs_diamonds(query, user):
    chat_id = query.message.chat_id
    message_id = query.message.message_id
    user_id = user["user_id"]
    diamonds = user.get("diamonds", 0)
    diamond_emoji = '<tg-emoji emoji-id="5267077867220547369">💎</tg-emoji>'
    text = ("<b>🧧 Наборы</b>\n"
        "<blockquote><i>Каждый набор содержит 3 карточки определенной редкости. Шанс на повторки снижен на 40%</i></blockquote>\n\n"
        f"<b>Текущий баланс • {user['diamonds']}<tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> </b>")
    buttons_html = (
        f'<tg-button-row><tg-button type="callback_data" data="confirm_pack_1">Regular pack • [1100 {diamond_emoji}]</tg-button></tg-button-row>'
        f'<tg-button-row><tg-button type="callback_data" data="confirm_pack_2">Rare pack • [1300 {diamond_emoji}]</tg-button></tg-button-row>'
        f'<tg-button-row><tg-button type="callback_data" data="confirm_pack_3">Exclusive pack • [1600 {diamond_emoji}]</tg-button></tg-button-row>'
        f'<tg-button-row><tg-button type="callback_data" data="confirm_pack_4">Epic pack • [2100 {diamond_emoji}]</tg-button></tg-button-row>'
        f'<tg-button-row><tg-button type="callback_data" data="confirm_pack_5">Collectible pack • [3000 {diamond_emoji}]</tg-button></tg-button-row>'
        f'<tg-button-row><tg-button type="callback_data" data="confirm_pack_ltd">LIMITED pack • [5000 {diamond_emoji}]</tg-button></tg-button-row>'
        '<tg-button-row><tg-button type="callback_data" data="back_to_shop">&lt; Назад</tg-button></tg-button-row>'
    )
    rich_html = f"{text}{buttons_html}"
    try:
        if not getattr(query.message, "photo", None):
            result = await edit_rich_message(
                bot_token=query.get_bot().token,
                chat_id=chat_id,
                message_id=message_id,
                html_content=rich_html, )
            if result is not None and result is not False:
                NOTEBOOK_MENU_OWNERSHIP[(chat_id, message_id)] = user_id
                return
        sent = await send_rich_message(
            bot_token=query.get_bot().token,
            chat_id=chat_id,
            html_content=rich_html,
            message_thread_id=getattr(query.message, "message_thread_id", None),)
        if sent and sent.get("message_id"):
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, sent["message_id"])] = user_id
            try:
                await query.message.delete()
            except Exception:
                pass
    except Exception as e:
        logger.exception("Ошибка обновления меню shop_packs_diamonds: %s", e)

async def start_payment(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    if query.data == "buy_prem":
        title = "Премиум подписка"
        description = "Доступ к премиум функциям на 30 дней"
        payload = "premium_30"
        price = 10
    elif query.data == "shop_coins":
        title = "100 БО"
        description = "Игровая валюта"
        payload = "coins_100"
        price = 1
    else:
        return

    invoice_link = await context.bot.create_invoice_link(
        title=title,
        description=description,
        payload=payload,
        provider_token="", 
        currency="XTR",
        prices=[LabeledPrice("Цена", price)])
    keyboard = [
        [InlineKeyboardButton(f"💳 Подтвердить оплату ({price} ⭐️)", url=invoice_link)],
        [InlineKeyboardButton("< Отмена", callback_data="back_to_shop")]]
    await query.edit_message_text(
        text=f"{title}\n\n{description}\n\nНажмите на кнопку ниже для перехода к оплате:",
        reply_markup=InlineKeyboardMarkup(keyboard),
        parse_mode=ParseMode.HTML)


@check_menu_owner
async def handle_bag(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.message:
        return
    await query.answer()
    user_id = query.from_user.id
    chat_id = query.message.chat_id
    message_id = query.message.message_id
    user = await asyncio.to_thread(get_moba_user, user_id)
    if user is None:
        logger.error("handle_bag: не удалось загрузить пользователя %s", user_id)
        return
    boosters = user.get("pending_boosters", 0) or 0
    lucks = user.get("luck_active", 0) or 0
    protects = user.get("protection_active", 0) or 0
    items = []
    if boosters > 0:
        items.append(f"<blockquote>⚡️ Бустер: [ {boosters} шт ]</blockquote>")
    if lucks > 0:
        items.append( f"<blockquote>🍀 Удача: [ {lucks} шт ]</blockquote>"  )
    if protects > 0:
        items.append(f"<blockquote>🛡 Защита: [ {protects} шт ]</blockquote>" )
    if not items:
        msg_text = ( "<b>👝 Сумка</b>"
            "<blockquote>Ваша сумка пока пуста</blockquote>" )
    else:
        msg_text = "<b>👝 Сумка</b>" + "".join(items)
    keyboard_rows = [[InlineKeyboardButton("< Назад", callback_data="back_to_moba_profile" ), InlineKeyboardButton("🛍 Магазин", callback_data="back_to_shop")]]
    rich_html = msg_text + inline_rows_to_rich_html(keyboard_rows)
    if query.message.photo:
        sent = await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat_id,
            html_content=rich_html,)
        if sent and sent.get("message_id"):
            NOTEBOOK_MENU_OWNERSHIP[
                (chat_id, sent["message_id"]) ] = user_id
            try:
                await query.message.delete()
            except Exception:
                logger.exception(
                    "handle_bag: не удалось удалить старое сообщение с фото"  )
    else:
        result = await edit_rich_message(
            bot_token=context.bot.token,
            chat_id=chat_id,
            message_id=message_id,
            html_content=rich_html, )
        if result is not None and result is not False:
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, message_id)] = user_id


async def precheckout_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.pre_checkout_query
    await query.answer(ok=True)
STARS_LOG_CHAT_ID = 2123680656


async def notify_admin_star_payment(   context: ContextTypes.DEFAULT_TYPE,  tg_user, payment, status_text: str,) -> None:
    if getattr(payment, "currency", None) != "XTR":
        return
    full_name = html.escape((tg_user.full_name if tg_user else None) or "Без имени")
    username = f"@{html.escape(tg_user.username)}" if (tg_user and tg_user.username) else "нет"
    tg_user_id = tg_user.id if tg_user else "неизвестен"
    payload_safe = html.escape(str(payment.invoice_payload))
    charge_id_safe = html.escape(str(payment.telegram_payment_charge_id))
    status_safe = html.escape(status_text)
    text = (f"⭐️ <b>Покупка за Звёзды</b>\n"
        f"• Статус: <b>{status_safe}</b>\n"
        f"• Пользователь: {full_name} ({username})\n"
        f"• ID: <code>{tg_user_id}</code>\n"
        f"• Товар: <code>{payload_safe}</code>\n"
        f"• Сумма: <b>{payment.total_amount} ⭐️</b>\n"
        f"• ID платежа: <code>{charge_id_safe}</code>" )
    try:
        await context.bot.send_message(
            chat_id=STARS_LOG_CHAT_ID,
            text=text,
            parse_mode=ParseMode.HTML, )
    except Exception as e:
        logger.error("Не удалось отправить уведомление о покупке Stars: %s", e)


async def successful_payment_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    payment = update.message.successful_payment
    user_id = update.effective_user.id
    payload = payment.invoice_payload
    charge_id = payment.telegram_payment_charge_id
    user = await asyncio.to_thread(get_moba_user, user_id)
    if user is None:
        logger.error(f"Successful payment for unknown user {user_id}. Payload: {payload}")
        await notify_admin_star_payment(
            context,
            tg_user,
            payment,
            "❌ Ошибка: профиль не найден (товар не выдан)",  )
        await update.message.reply_text(
            "❌ Произошла ошибка при начислении средств. Ваш профиль не найден. "
            "Пожалуйста, свяжитесь с администратором." )
        return
    if payload.startswith("diamonds_"):
        try:
            amount = int(payload.split("_")[1])
            user["diamonds"] += amount
            await asyncio.to_thread(save_moba_user, user)
            await asyncio.to_thread(
                save_star_payment,
                user_id,
                charge_id,
                payload,
                payment.total_amount,
                payment.currency,   )

            await notify_admin_star_payment(
                context,
                tg_user,
                payment,
                f"✅ Начислено: {amount} <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> ", )
            await update.message.reply_text(
                f"✅ <b> Успешная оплата!</b> \n<blockquote>Вы получили {amount} <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> </blockquote>\n"
                f"Ваш текущий баланс: <b>{user['diamonds']} <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> </b>",
                parse_mode=ParseMode.HTML,  )
        except (IndexError, ValueError) as e:
            logger.error(f"Error parsing diamond amount from payload '{payload}': {e}", exc_info=True)
            await notify_admin_star_payment(
                context,
                tg_user,
                payment,
                "❌ Ошибка начисления алмазов",  )
            await update.message.reply_text("❌ Ошибка при начислении алмазов. Пожалуйста, свяжитесь с администратором.")
    elif payload == "premium_30":
        current_time_utc = datetime.now(timezone.utc)
        if user.get("premium_until") and user["premium_until"] > current_time_utc:
            user["premium_until"] += timedelta(days=30)
        else:
            user["premium_until"] = current_time_utc + timedelta(days=30)
        await asyncio.to_thread(save_moba_user, user)
        await asyncio.to_thread(
            save_star_payment,
            user_id,
            charge_id,
            payload,
            payment.total_amount,
            payment.currency,  )
        await notify_admin_star_payment(
            context,
            tg_user,
            payment,
            "✅ Активирован Premium на 30 дней",    )
        await update.message.reply_text("🚀 <b>Premium активирован на 30 дней!</b>", parse_mode=ParseMode.HTML)
    elif payload.startswith("coins_"):
        try:
            amount = int(payload.split("_")[1])
            user["coins"] += amount
            await asyncio.to_thread(save_moba_user, user)
            await asyncio.to_thread(
                save_star_payment,
                user_id,
                charge_id,
                payload,
                payment.total_amount,
                payment.currency,  )

            await notify_admin_star_payment( context, tg_user,payment, f"✅ Начислено: {amount} <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  БО", )
            await update.message.reply_text( f"✅ <b> Успешная оплата!</b> \n<blockquote>Вы получили {amount} <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  БО</blockquote>\n"
                                            f"Ваш текущий баланс: <b>{user['coins']} <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  БО</b>",parse_mode=ParseMode.HTML, )
        except (IndexError, ValueError) as e:
            logger.error(f"Error parsing coin amount from payload '{payload}': {e}", exc_info=True)
            await notify_admin_star_payment(context, tg_user,payment, "❌ Ошибка начисления БО", )
            await update.message.reply_text("❌ Ошибка при начислении БО. Пожалуйста, свяжитесь с администратором.")
    else:
        logger.warning(f"Unhandled successful payment payload: {payload} for user {user_id}")
        await notify_admin_star_payment( context,  tg_user, payment, "⚠️ Неизвестный товар (товар не выдан)", )
        await update.message.reply_text( "✅ Оплата прошла успешно, но не удалось определить, что именно было куплено. "
            "Пожалуйста, свяжитесь с администратором, предоставив скриншот чека.")


@check_menu_owner
async def handle_moba_my_cards(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    user_id = update.effective_user.id
    chat_id = update.effective_chat.id
    username = (update.effective_user.username
            or update.effective_user.first_name
            or str(user_id))
    if query:
        await query.answer()
        if is_recent_callback(user_id, query.data or "moba_my_cards"):
            return
    moba_cards = await asyncio.to_thread(get_user_inventory, user_id)
    love_user_data = await asyncio.to_thread(get_user_data, user_id, username)
    love_cards = (love_user_data or {}).get("cards", {})
    fav_count = await asyncio.to_thread(get_user_favorites_count, user_id)
    moba_count = len(moba_cards)
    love_count = len(love_cards)
    keyboard_layout = [[InlineKeyboardButton(
        f"❤️ Избранное ({fav_count})",
        callback_data="cards_favorites_0",
        api_kwargs={"style": "danger"}, )]]
    if moba_count > 0:
        keyboard_layout.append([InlineKeyboardButton(f"⚔️ Mobile Legends ({moba_count}/269)",
                                                     callback_data="cards_col_moba", )])
    if love_count > 0:
        keyboard_layout.append([
            InlineKeyboardButton(
                f"❤️‍🔥 Love is... ({love_count}/{NUM_PHOTOS})",
                callback_data="cards_col_loveis_0_from_cards",  )])
    if moba_count == 0 and love_count == 0:
        msg_text = ("🃏 <b>У тебя пока нет карт</b>"
                    "<blockquote>Получи карту командой «моба» или «лав иска»</blockquote>")
    else:
        msg_text = ("🗂 <b>Ваши коллекции</b>"
                    "<blockquote>Выберите коллекцию, чтобы посмотреть карты</blockquote>")
    rich_html = msg_text + inline_rows_to_rich_html(keyboard_layout)
    if query:
        if not query.message:
            logger.warning("handle_moba_my_cards: сообщение кнопки недоступно")
            return
        if query.message.photo:
            sent = await send_rich_message(
                bot_token=context.bot.token,
                chat_id=chat_id,
                html_content=rich_html, )
            if sent and sent.get("message_id"):
                NOTEBOOK_MENU_OWNERSHIP[(chat_id, sent["message_id"])] = user_id
                try:
                    await query.message.delete()
                except Exception:
                    logger.exception("Не удалось удалить старое сообщение с фото")
        else:
            result = await edit_rich_message(
                bot_token=context.bot.token,
                chat_id=chat_id,
                message_id=query.message.message_id,
                html_content=rich_html, )
            if result is not None:
                NOTEBOOK_MENU_OWNERSHIP[(chat_id, query.message.message_id)] = user_id
    else:
        sent = await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat_id,
            html_content=rich_html, )
        if sent and sent.get("message_id"):
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, sent["message_id"])] = user_id


@check_menu_owner
async def toggle_favorite_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user:
        return
    user_id = query.from_user.id
    try:
        _, col_type, card_id_str = query.data.split(":", 2)
        card_id = int(card_id_str)
    except Exception:
        await query.answer("❌ Ошибка данных карты.", show_alert=True)
        return
    is_now_fav = await asyncio.to_thread(toggle_favorite_card, user_id, col_type, card_id)
    new_heart = "❤️" if is_now_fav else "🤍"
    old_markup = query.message.reply_markup
    if old_markup and old_markup.inline_keyboard:
        new_rows = []
        for row in old_markup.inline_keyboard:
            new_row = []
            for btn in row:
                if btn.callback_data == query.data:
                    new_row.append(InlineKeyboardButton(new_heart, callback_data=btn.callback_data))
                else:
                    new_row.append(btn)
            new_rows.append(new_row)
        try:
            await query.edit_message_reply_markup(reply_markup=InlineKeyboardMarkup(new_rows))
        except BadRequest as e:
            if "Message is not modified" not in str(e):
                logger.warning(f"toggle_favorite_callback: {e}")
    await query.answer("❤️ Добавлено в избранное" if is_now_fav else "🤍 Убрано из избранного")


@check_menu_owner
async def handle_cards_favorites(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    user_id = query.from_user.id
    chat_id = query.message.chat_id
    username = query.from_user.username or query.from_user.first_name or str(user_id)
    await query.answer()
    if is_recent_callback(user_id, "cards_favorites"):
        return
    try:
        index = int(query.data.rsplit("_", 1)[-1])
    except Exception:
        index = 0
    raw_favs = await asyncio.to_thread(get_user_favorites, user_id)
    moba_rows = await asyncio.to_thread(get_user_inventory, user_id)
    love_data = await asyncio.to_thread(get_user_data, user_id, username)
    moba_by_id = {int(c["card_id"]): c for c in moba_rows if c.get("card_id") is not None}
    love_cards = (love_data or {}).get("cards", {})
    items = []
    for fav in raw_favs:
        col_type = fav["collection_type"]
        cid = int(fav["card_id"])
        if col_type == "moba" and cid in moba_by_id:
            items.append(("moba", cid, moba_by_id[cid]))
        elif col_type == "love" and str(cid) in love_cards and cid in PHOTO_DETAILS:
            items.append(("love", cid, love_cards[str(cid)]))
    if not items:
        empty_text = ( "❤️ <b>Избранное пусто</b>\n"
            "<blockquote>Нажимай 🤍 под любой картой, чтобы добавить её сюда.</blockquote>" )
        back_kb = InlineKeyboardMarkup([ [InlineKeyboardButton("< К коллекциям", callback_data="moba_my_cards")] ])
        if query.message.photo:
            try:
                await query.message.delete()
            except Exception:
                pass
            msg = await context.bot.send_message( chat_id=chat_id,  text=empty_text, reply_markup=back_kb,  parse_mode=ParseMode.HTML,)
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, msg.message_id)] = user_id
        else:
            await query.edit_message_text( text=empty_text,reply_markup=back_kb,  parse_mode=ParseMode.HTML, )
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, query.message.message_id)] = user_id
        return
    index = max(0, min(index, len(items) - 1))
    col_type, card_id, payload = items[index]
    if col_type == "moba":
        card = payload
        photo_path = (
                card.get("image_path")
                or CARDS.get(card_id, {}).get("path")
                or PHOTO_DETAILS.get(card_id, {}).get("path") )
        caption = _moba_card_caption(card, index, len(items))
    else:
        photo_path = PHOTO_DETAILS[card_id]["path"]
        raw_caption = html.escape(PHOTO_DETAILS[card_id]["caption"])
        caption = (f"❤️‍🔥 <b>Love is...</b>\n"
            f"{raw_caption}\n"
            f"<blockquote>Таких карт у вас — {payload}\n"
            f"Карта {index + 1} из {len(items)}</blockquote>" )
    nav = []
    if index > 0:
        nav.append(InlineKeyboardButton("<", callback_data=f"cards_favorites_{index - 1}"))
    nav.append(InlineKeyboardButton("❤️", callback_data=f"fav_t:{col_type}:{card_id}"))
    if index < len(items) - 1:
        nav.append(InlineKeyboardButton(">", callback_data=f"cards_favorites_{index + 1}"))
    keyboard = InlineKeyboardMarkup([nav, [ InlineKeyboardButton(f"{index + 1}/{len(items)}", callback_data="moba_ignore"),
            InlineKeyboardButton("< К коллекциям", callback_data="moba_my_cards"),],])
    msg = None
    try:
        if query.message.photo:
            with open(photo_path, "rb") as ph:
                await query.edit_message_media( InputMediaPhoto(media=ph, caption=caption, parse_mode=ParseMode.HTML), reply_markup=keyboard,)
            msg = query.message
        else:
            try:
                await query.message.delete()
            except Exception:
                pass
            with open(photo_path, "rb") as ph:
                msg = await context.bot.send_photo( chat_id=chat_id, photo=ph,  caption=caption,   reply_markup=keyboard, parse_mode=ParseMode.HTML, )
    except FileNotFoundError:
        logger.error(f"Photo not found for favorite card: {photo_path}")
        msg = await context.bot.send_message( chat_id=chat_id, text=caption + "\n\n(Фото не найдено)", reply_markup=keyboard, parse_mode=ParseMode.HTML, )
    except BadRequest as e:
        logger.warning(f"BadRequest in handle_cards_favorites: {e}", exc_info=True)
        with open(photo_path, "rb") as ph:
            msg = await context.bot.send_photo(  chat_id=chat_id,     photo=ph,  caption=caption,  reply_markup=keyboard, parse_mode=ParseMode.HTML, )
    if msg:
        NOTEBOOK_MENU_OWNERSHIP[(chat_id, msg.message_id)] = user_id


@check_menu_owner
async def handle_cards_col_moba(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.message:
        return
    user_id = update.effective_user.id
    chat_id = update.effective_chat.id
    message_id = query.message.message_id
    await query.answer()
    if is_recent_callback(user_id, query.data or "cards_col_moba"):
        return
    user_cards = await asyncio.to_thread(get_user_inventory, user_id)
    total_cards_count = len(user_cards)
    if total_cards_count == 0:
        msg_text = ("🃏 <b>У тебя нет карт Mobile Legends</b>\n"
            "<blockquote>Получи карту командой «моба»</blockquote>")
        keyboard_rows = [[InlineKeyboardButton("< К коллекциям", callback_data="moba_my_cards")]]
    else:
        msg_text = (f"⚔️ <b>Mobile Legends</b>\n"
            f"<blockquote>Всего {total_cards_count}/269 карт</blockquote>")
        keyboard_rows = [ [InlineKeyboardButton("❤️‍🔥 Коллекции", callback_data="moba_show_collections")],
            [InlineKeyboardButton("🪬 LIMITED", callback_data="moba_show_cards_rarity_LIMITED_0")],
            [InlineKeyboardButton("🃏 Все карты", callback_data="moba_show_cards_all_0")],
            [InlineKeyboardButton("< Назад", callback_data="moba_my_cards")],]
    rich_html = f"{msg_text}{inline_rows_to_rich_html(keyboard_rows)}"
    result = await edit_rich_message( bot_token=context.bot.token,   chat_id=chat_id, message_id=message_id, html_content=rich_html, )
    if result is not None:
        NOTEBOOK_MENU_OWNERSHIP[(chat_id, message_id)] = user_id
    else:
        logger.warning( "handle_cards_col_moba: не удалось обновить Rich Message для чата %s сообщения %s", chat_id, message_id,)


def _moba_card_caption(card_row: dict, index: int, total: int) -> str:
    name = card_row.get('card_name') or CARDS.get(card_row.get('card_id'), {}).get('name', 'Карта')
    collection = card_row.get('collection') or CARDS.get(card_row.get('card_id'), {}).get('collection', '')
    rarity = card_row.get('rarity', '—')
    bo = card_row.get('bo', '—')
    points = card_row.get('points', '—')
    diamonds = card_row.get('diamonds', 0)
    caption = (f"<b>🃏 {collection} {name}</b>\n"
               f"<blockquote>Принесла вам  <b>{points}</b> очков!</blockquote>\n\n"
               f"✨ <b>Редкость</b> • <i>{rarity}</i>\n"
               f"<tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji> <b> БО </b>•  <i>{bo}</i>\n\n"
               f"<blockquote>Карта из твоей коллекции! Помнишь как выбил ее?</blockquote>")
    return caption


async def moba_get_sorted_user_cards_list(user_id: int) -> List[dict]:
    rows = get_user_inventory(user_id)  # возвращает list[dict] из БД
    try:
        sorted_rows = sorted(rows, key=lambda r: r.get('obtained_at') or r.get('id') or r.get('card_id'))
    except Exception:
        sorted_rows = rows[:]
    return sorted_rows


@check_menu_owner
async def moba_show_cards_all(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    cb_base = (query.data or "moba_my_cards").rsplit("_", 1)[0]
    if is_recent_callback(query.from_user.id, cb_base):
        return
    data = query.data
    try:
        index = int(data.split("_")[-1])
    except Exception:
        index = 0
    user_id = query.from_user.id
    cards = await moba_get_sorted_user_cards_list(user_id)
    if not cards:
        try:
            await query.edit_message_text(
                "У вас пока нет карт, полученных командой 'моба'. Попробуйте написать 'моба'."  )
        except BadRequest:
            await query.bot.send_message(
                chat_id=user_id,
                text="У вас пока нет карт, полученных командой 'моба'. Попробуйте написать 'моба'.", )
        return
    if index < 0:
        index = 0
    if index >= len(cards):
        index = len(cards) - 1
    card = cards[index]
    card_id = int(card.get("card_id"))
    photo_path = (
            card.get("image_path")
            or CARDS.get(card_id, {}).get("path")
            or PHOTO_DETAILS.get(card_id, {}).get("path"))
    caption = _moba_card_caption(card, index, len(cards))
    is_fav = await asyncio.to_thread(is_card_favorite, user_id, "moba", card_id)
    heart_icon = "❤️" if is_fav else "🤍"
    nav = []
    if index > 0:
        nav.append(InlineKeyboardButton("<", callback_data=f"moba_show_cards_all_{index - 1}"))
    nav.append(InlineKeyboardButton(heart_icon, callback_data=f"fav_t:moba:{card_id}"))
    if index < len(cards) - 1:
        nav.append(InlineKeyboardButton(">", callback_data=f"moba_show_cards_all_{index + 1}"))
    keyboard = [  nav, [  InlineKeyboardButton(f"{index + 1}/{len(cards)}", callback_data="moba_ignore"),
            InlineKeyboardButton("< В коллекцию", callback_data="moba_show_collections"),  ], ]
    msg = None
    try:
        if query.message.photo:
            with open(photo_path, "rb") as ph:
                await query.edit_message_media(  InputMediaPhoto(media=ph, caption=caption, parse_mode=ParseMode.HTML),  reply_markup=InlineKeyboardMarkup(keyboard), )
            msg = query.message
        else:
            await query.message.delete()
            with open(photo_path, "rb") as ph:
                msg = await context.bot.send_photo( chat_id=query.message.chat_id, photo=ph,  caption=caption, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode=ParseMode.HTML, )
    except FileNotFoundError:
        logger.error(f"Photo not found for moba card: {photo_path}")
        try:
            await query.edit_message_text(  caption + "\n\n(Фото не найдено)",   reply_markup=InlineKeyboardMarkup(keyboard),parse_mode=ParseMode.HTML, )
        except Exception:
            msg = await query.bot.send_message(  chat_id=query.message.chat_id,   text=caption + "\n\n(Фото не найдено)", reply_markup=InlineKeyboardMarkup(keyboard),    parse_mode=ParseMode.HTML, )
    except BadRequest as e:
        logger.warning(f"BadRequest in moba_show_cards_all: {e}", exc_info=True)
        try:
            with open(photo_path, "rb") as ph:
                msg = await context.bot.send_photo(   chat_id=query.message.chat_id,  photo=ph,   caption=caption,  reply_markup=InlineKeyboardMarkup(keyboard), parse_mode=ParseMode.HTML, )
        except Exception as e2:
            logger.error(f"Failed to fallback send photo in moba_show_cards_all: {e2}", exc_info=True)
            await context.bot.send_message(chat_id=query.message.chat_id, text=caption, parse_mode=ParseMode.HTML)
    if msg:
        NOTEBOOK_MENU_OWNERSHIP[(msg.chat_id, msg.message_id)] = user_id


async def handle_moba_collections(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.message:
        return
    await query.answer()
    user_id = query.from_user.id
    chat_id = query.message.chat_id
    message_id = query.message.message_id
    thread_id = getattr(query.message, "message_thread_id", None)
    if query.data == "ignore_me":
        return
    cb_base = (query.data or "moba_my_cards").rsplit("_", 1)[0]
    if is_recent_callback(user_id, cb_base):
        return

    async def _send_or_edit_rich(rich_html: str):
        if query.message.photo or not query.message.text:
            sent = await send_rich_message(bot_token=context.bot.token, chat_id=chat_id,html_content=rich_html, message_thread_id=thread_id)
            if sent and sent.get("message_id"): 
                NOTEBOOK_MENU_OWNERSHIP[(chat_id, sent["message_id"])] = user_id
                try:
                    await query.message.delete()
                except Exception:
                    pass
        else:
            result = await edit_rich_message(bot_token=context.bot.token,chat_id=chat_id,message_id=message_id, html_content=rich_html)
            if result is not None and result is not False:
                NOTEBOOK_MENU_OWNERSHIP[(chat_id, message_id)] = user_id
    current_page = 0
    if query.data and query.data.startswith("moba_collections_page_"):
        try:
            current_page = int(query.data.split("_")[-1])
        except ValueError:
            current_page = 0
    rows = await asyncio.to_thread(get_user_inventory, user_id)
    if not rows:
        text = ( "<b>🃏 У тебя нет карт</b>"
            "<blockquote>Получи карту командой «моба»</blockquote>" )
        keyboard = [[InlineKeyboardButton("< Назад к картам", callback_data="moba_my_cards")]]
        await _send_or_edit_rich(text + inline_rows_to_rich_html(keyboard))
        return
    excluded_names = {"", " ", "z", "common", "обычная", "none", "common card", "regular card"}
    collections_data = {}
    for r in rows:
        col = r.get("collection")
        if not col:
            continue
        col_stripped = col.strip()
        if not col_stripped or col_stripped.lower() in excluded_names:
            continue
        total_in_col = sum(
            1 for cid, cdata in CARDS.items()
            if (cdata.get("collection") or "").strip() == col_stripped)
        if total_in_col == 0:
            continue
        collections_data.setdefault(col_stripped, set()).add(r.get("card_id"))
    sorted_collection_names = sorted(collections_data.keys())
    if not sorted_collection_names:
        text = ( "<b>❤️‍🔥 Ваши коллекции</b>"
            "<blockquote>"
            "У вас пока нет карт, принадлежащих к тематическим коллекциям.\n\n"
            "Все имеющиеся у вас обычные карты можно посмотреть "
            "в разделе <b>«Все карты»</b>!"
            "</blockquote>" )
        keyboard = [[InlineKeyboardButton("< Назад к картам", callback_data="moba_my_cards")]]
    else:
        total_collections = len(sorted_collection_names)
        total_pages = (total_collections + COLLECTIONS_PER_PAGE - 1) // COLLECTIONS_PER_PAGE
        current_page = max(0, min(current_page, total_pages - 1))
        start_index = current_page * COLLECTIONS_PER_PAGE
        end_index = min(start_index + COLLECTIONS_PER_PAGE, total_collections)
        collections_on_page = sorted_collection_names[start_index:end_index]
        keyboard = []
        for col_name in collections_on_page:
            ids = collections_data[col_name]
            total_in_col = sum(
                1 for cid, cdata in CARDS.items()
                if (cdata.get("collection") or "").strip() == col_name)
            btn_text = f"{col_name} ({len(ids)}/{total_in_col})"
            short_token = COLLECTION_SHORT_MAP.get(col_name, col_name)
            keyboard.append([InlineKeyboardButton(btn_text, callback_data=f"moba_view_col_{short_token}_0")])
        pagination_buttons = []
        if current_page > 0:
            pagination_buttons.append(InlineKeyboardButton("< Назад", callback_data=f"moba_collections_page_{current_page - 1}")            )
        if total_pages > 1:
            pagination_buttons.append(InlineKeyboardButton(f"{current_page + 1}/{total_pages}", callback_data="ignore_me"))
        if current_page < total_pages - 1:
            pagination_buttons.append(InlineKeyboardButton("Вперед >", callback_data=f"moba_collections_page_{current_page + 1}")            )
        if pagination_buttons:
            keyboard.append(pagination_buttons)
        keyboard.append([InlineKeyboardButton("< Назад к картам", callback_data="moba_my_cards")])
        text = "❤️‍🔥 <b>Ваши коллекции</b><blockquote>Выберите коллекцию для просмотра</blockquote>"
        if total_pages > 1:
            text += f"<i>Страница {current_page + 1} из {total_pages}</i>"
    await _send_or_edit_rich(text + inline_rows_to_rich_html(keyboard))


async def moba_view_collection_cards(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    prefix = "moba_view_col_"
    if not query.data.startswith(prefix):
        try:
            await query.answer("Неверный формат callback", show_alert=True)
        except Exception:
            pass
        return
    rest = query.data[len(prefix):]
    try:
        safe_enc, idx_str = rest.rsplit("_", 1)
        idx = int(idx_str)
    except Exception:
        safe_enc = rest
        idx = 0
    collection_name = decode_collection_short_token(safe_enc)
    norm_target = normalize_collection_name(collection_name)
    rows = await asyncio.to_thread(get_user_inventory, query.from_user.id)
    filtered = [r for r in rows if normalize_collection_name(r.get('collection')) == norm_target]
    if not filtered:
        try:
            await query.answer("У вас пока нет карт в этой коллекции.", show_alert=True)
        except Exception:
            pass
        return
    await _moba_send_filtered_card(query, context, filtered, idx, back_cb="moba_show_collections")


async def top_category_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    text = ""
    keyboard_buttons = []
    if query.data == "top_category_cards":
        text = "🏆 <b>Рейтинг коллекционеров</b>"
        keyboard_buttons = [ [InlineKeyboardButton("✨ По очкам", callback_data="top_points"), InlineKeyboardButton("🃏 По количеству карт", callback_data="top_cards")],
            [InlineKeyboardButton("< Назад", callback_data="top_main")]]
    elif query.data == "top_category_game":
        text = "🏆 <b>Рейтинг игроков (Ранг)</b>"
        keyboard_buttons = [[InlineKeyboardButton("🌟 Топ сезона", callback_data="top_stars_season"), InlineKeyboardButton("🌍 За все время", callback_data="top_stars_all")],
            [InlineKeyboardButton("< Назад", callback_data="top_main")]]
    if not text:
        return
    reply_markup = InlineKeyboardMarkup(keyboard_buttons)
    try:
        await query.edit_message_text(text, reply_markup=reply_markup, parse_mode=ParseMode.HTML)
    except BadRequest as e:
        if "Message is not modified" in str(e):
            return
        logger.warning(f"Failed to edit top_category_callback: {e}. Sending new message.")
        try:
            await context.bot.send_message(chat_id=query.from_user.id, text=text, reply_markup=reply_markup,parse_mode=ParseMode.HTML)
        except Exception as send_e:
            logger.error(f"Critical error in top_category_callback: {send_e}")


@check_menu_owner
async def moba_show_cards_by_rarity(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    user_id = query.from_user.id
    parts = query.data.split("_")
    try:
        rarity = parts[4]  # LIMITED
        index = int(parts[5])  # 0
    except (IndexError, ValueError):
        rarity = "LIMITED"
        index = 0
    rows = await asyncio.to_thread(get_user_inventory, user_id)
    filtered = [r for r in rows if (r.get('rarity') or "").upper() == rarity.upper()]
    if not filtered:
        text = (f"🪬 <b>Карты редкости {rarity}</b>\n\n"
            f"<blockquote>У вас пока нет ни одной карты этой редкости.\n\n"
            f"Вы можете выбить их с помощью команды «<code>моба</code>» или "
            f"приобрести соответствующий набор в магазине «<code>/shop</code>»!</blockquote>")
        keyboard = [[InlineKeyboardButton("< Назад к картам", callback_data="moba_my_cards")]]
        try:
            await query.edit_message_text(text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode=ParseMode.HTML)
        except Exception:
            try:
                await query.message.delete()
            except Exception:
                pass
            await context.bot.send_message(  chat_id=query.message.chat_id,  text=text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode=ParseMode.HTML)
        return
    await _moba_send_filtered_card(query, context, filtered, index, back_cb="moba_my_cards")


def access_required(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        return await func(update, context, *args, **kwargs)
    return wrapper


async def format_duration(start_date_obj: datetime) -> str:
    try:
        now = datetime.now(timezone.utc)
        duration = now - start_date_obj
        days = duration.days
        hours = duration.seconds // 3600
        minutes = (duration.seconds % 3600) // 60
        parts = []
        if days > 0:
            parts.append(f"{days} дн")
        if hours > 0:
            parts.append(f"{hours} ч")
        if minutes > 0:
            parts.append(f"{minutes} мин")
        if not parts:
            return "меньше минуты"
        return ", ".join(parts)
    except Exception as e:
        logger.error(f"Ошибка форматирования длительности для {start_date_obj}: {e}")
        return "неизвестно"

def get_db_connection():
    max_attempts = 10
    retry_keywords = (
        "starting up",
        "connection refused",
        "shutting down",
        "завершает работу",
        "the database system is in recovery mode",
        "closed the connection unexpectedly",
        "ssl-соединение",
        "reset by peer",
        "could not receive data from server",
    )
    for attempt in range(1, max_attempts + 1):
        try:
            return psycopg2.connect(DATABASE_URL)
        except (psycopg2.OperationalError, psycopg2.DatabaseError) as e:
            err_text = str(e).lower()
            is_transient = any(kw in err_text for kw in retry_keywords)
            if is_transient and attempt < max_attempts:
                logger.warning(
                    "БД перезапускается/просыпается (попытка %s/%s), жду 1.5 сек...",
                    attempt,
                    max_attempts,
                )
                time.sleep(1.5)
                continue
            logger.error("Ошибка подключения к базе данных PostgreSQL: %s", e, exc_info=True)
            raise
        except Exception as e:
            logger.error("Непредвиденная ошибка подключения к базе данных: %s", e, exc_info=True)
            raise


def init_db():
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("""CREATE TABLE IF NOT EXISTS moba_users (
                nickname TEXT DEFAULT 'моблер',
                game_id TEXT,
                points INTEGER DEFAULT 0,
                diamonds INTEGER DEFAULT 0,
                coins INTEGER DEFAULT 0,
                stars INTEGER DEFAULT 0,
                max_stars INTEGER DEFAULT 0,
                stars_all_time INTEGER DEFAULT 0,
                vseregnyt INTEGER DEFAULT 0,
                reg_total INTEGER DEFAULT 0,
                reg_success INTEGER DEFAULT 0,

                season_reg_success INTEGER DEFAULT 0,
                premium_until TIMESTAMP WITH TIME ZONE,
                last_mobba_time DOUBLE PRECISION DEFAULT 0,
                last_reg_time DOUBLE PRECISION DEFAULT 0,
                protection_active INTEGER DEFAULT 0,
                luck_active INTEGER DEFAULT 0,
                pending_boosters INTEGER DEFAULT 0,
                bought_booster_today INTEGER DEFAULT 0,
                bought_luck_week INTEGER DEFAULT 0,
                bought_protection_week INTEGER DEFAULT 0,
                last_daily_reset TIMESTAMP WITH TIME ZONE,
                user_id BIGINT PRIMARY KEY,
                last_weekly_reset TIMESTAMP WITH TIME ZONE  );""")
        cursor.execute("""ALTER TABLE moba_users   ADD COLUMN IF NOT EXISTS server TEXT;  """)
        cursor.execute("ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS vseregnyt INTEGER DEFAULT 0;")
        cursor.execute("ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS season_reg_success INTEGER DEFAULT 0;")
        cursor.execute("""  ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS vseregnyt INTEGER DEFAULT 0;
        ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS season_reg_success INTEGER DEFAULT 0;
            CREATE TABLE IF NOT EXISTS moba_season_history (
                id SERIAL PRIMARY KEY,
                user_id BIGINT,
                season_id TEXT,
                total_games INTEGER,
                wins INTEGER,
                final_rank TEXT   );  """)
        cursor.execute("""
            INSERT INTO system_settings (key, value) 
            VALUES ('roman_season_counter', '0')
            ON CONFLICT (key) DO NOTHING;""")
        cursor.execute("""
            INSERT INTO system_settings (key, value) 
            VALUES ('current_active_display_season_id', '1/2 SEASON')
            ON CONFLICT (key) DO NOTHING; """)
        cursor.execute("""
            INSERT INTO system_settings (key, value) 
            VALUES ('last_monthly_trigger_season', '')
            ON CONFLICT (key) DO NOTHING; """)
        conn.commit()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS moba_season_history (
                id SERIAL PRIMARY KEY,
                user_id BIGINT,
                season_id TEXT,
                total_games INTEGER,
                wins INTEGER,
                final_rank TEXT  );  """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS moba_inventory (
                id SERIAL PRIMARY KEY,
                user_id BIGINT,
                card_id INTEGER,
                card_name TEXT,
                collection TEXT,
                rarity TEXT,
                bo INTEGER,
                points INTEGER,
                diamonds INTEGER );  """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS user_favorite_cards (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                collection_type TEXT NOT NULL,
                card_id INTEGER NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE (user_id, collection_type, card_id) );  """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS system_settings (
                key TEXT PRIMARY KEY,
                value TEXT  );  """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS global_banned_users (
                user_id BIGINT PRIMARY KEY,
                reason TEXT,
                banned_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()  ); """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS moba_chat_activity (
                chat_id BIGINT,
                user_id BIGINT,
                last_activity TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (chat_id, user_id) );  """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS star_payments (
                charge_id TEXT PRIMARY KEY,
                user_id BIGINT NOT NULL,
                payload TEXT NOT NULL,
                total_amount INTEGER NOT NULL,
                currency TEXT NOT NULL,
                refunded BOOLEAN NOT NULL DEFAULT FALSE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                refunded_at TIMESTAMPTZ   )  """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS pref_permissions (
                chat_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                PRIMARY KEY (chat_id, user_id)  );  """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS moba_inventory (
                id SERIAL PRIMARY KEY,
                user_id BIGINT REFERENCES moba_users(user_id),
                card_id INTEGER,
                card_name TEXT,
                collection TEXT,
                rarity TEXT,
                bo INTEGER,
                points INTEGER,
                diamonds INTEGER,
                obtained_at TIMESTAMP WITH TIME ZONE DEFAULT NOW() ); """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS gospel_users (
                user_id BIGINT PRIMARY KEY,
                prayer_count INTEGER DEFAULT 0,
                total_piety_score REAL DEFAULT 0,
                last_prayer_time TIMESTAMP WITH TIME ZONE,
                initialized BOOLEAN NOT NULL DEFAULT FALSE,
                cursed_until TIMESTAMP WITH TIME ZONE NULL,
                gospel_found BOOLEAN NOT NULL DEFAULT FALSE,
                first_name_cached TEXT,
                username_cached TEXT );  """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_gospel_users_piety ON gospel_users (total_piety_score DESC);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_gospel_users_prayers ON gospel_users (prayer_count DESC);")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS gospel_chat_activity (
                user_id BIGINT NOT NULL,
                chat_id BIGINT NOT NULL,
                prayer_count INTEGER DEFAULT 0,
                total_piety_score REAL DEFAULT 0,
                PRIMARY KEY (user_id, chat_id)  );""")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_gospel_chat_activity_chat_id ON gospel_chat_activity (chat_id);")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS laviska_users (
                user_id BIGINT PRIMARY KEY,
                username TEXT,
                data JSONB NOT NULL DEFAULT '{}'::jsonb,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
                updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW() );  """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_laviska_users_username ON laviska_users (username);")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS marriage_users (
                user_id BIGINT PRIMARY KEY,
                username TEXT,
                first_name TEXT,
                last_name TEXT,
                updated_at TIMESTAMP WITH TIME ZONE,
                last_message_in_group_at TIMESTAMP WITH TIME ZONE NULL  );   """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_marriage_users_username ON marriage_users (LOWER(username));")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS marriages (
                id SERIAL PRIMARY KEY,
                initiator_id BIGINT NOT NULL,
                target_id BIGINT NOT NULL,
                chat_id BIGINT NOT NULL,
                status TEXT NOT NULL,
                created_at TIMESTAMP WITH TIME ZONE NOT NULL,
                accepted_at TIMESTAMP WITH TIME ZONE NULL,
                divorced_at TIMESTAMP WITH TIME ZONE NULL,
                prev_accepted_at TIMESTAMP WITH TIME ZONE NULL,
                reunion_period_end_at TIMESTAMP WITH TIME ZONE NULL,
                private_message_id BIGINT NULL,
                UNIQUE(initiator_id, target_id) );     """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS muted_users (
                user_id BIGINT NOT NULL,
                chat_id BIGINT NOT NULL,
                mute_until TIMESTAMP WITH TIME ZONE,
                PRIMARY KEY (user_id, chat_id)   );  """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS banned_users (
                user_id BIGINT NOT NULL,
                chat_id BIGINT NOT NULL,
                PRIMARY KEY (user_id, chat_id)  );   """)
        cursor.execute("""
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS luck_active INTEGER DEFAULT 0;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS protection_active INTEGER DEFAULT 0;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS last_daily_reset TIMESTAMP WITH TIME ZONE;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS last_weekly_reset TIMESTAMP WITH TIME ZONE;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS shop_last_reset TIMESTAMP WITH TIME ZONE DEFAULT NOW();
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS bought_booster_today INTEGER DEFAULT 0;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS bought_luck_week INTEGER DEFAULT 0;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS bought_protection_week INTEGER DEFAULT 0;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS pending_boosters INTEGER DEFAULT 0;   """)
        cursor.execute("""UPDATE moba_users 
            SET stars_all_time = stars 
            WHERE stars_all_time = 0 OR stars_all_time IS NULL;   """)
        cursor.execute("""
            CREATE OR REPLACE FUNCTION update_last_activity_timestamp()
            RETURNS TRIGGER AS $$ BEGIN
               NEW.last_activity = CURRENT_TIMESTAMP;
               RETURN NEW;  END;
            $$ LANGUAGE plpgsql; """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS moba_season_history (
                id BIGSERIAL PRIMARY KEY,
                season_id TEXT NOT NULL,
                user_id BIGINT NOT NULL,
                nickname TEXT NOT NULL DEFAULT 'моблер',
                game_id TEXT,
                season_stars INTEGER NOT NULL DEFAULT 0,
                max_stars INTEGER NOT NULL DEFAULT 0,
                stars_all_time INTEGER NOT NULL DEFAULT 0,
                season_games INTEGER NOT NULL DEFAULT 0,
                season_wins INTEGER NOT NULL DEFAULT 0,
                season_points INTEGER NOT NULL DEFAULT 0,
                season_cards_count INTEGER NOT NULL DEFAULT 0,
                final_rank TEXT,
                saved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE (season_id, user_id) ); """)

        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_moba_season_history_user
            ON moba_season_history (user_id, id DESC) """)

        cursor.execute(""" DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'update_moba_chat_activity_timestamp') THEN
                    CREATE TRIGGER update_moba_chat_activity_timestamp
                    BEFORE UPDATE ON moba_chat_activity
                    FOR EACH ROW
                    EXECUTE FUNCTION update_last_activity_timestamp();  END IF;  END  $$; """)

        conn.commit()
        init_hero_rating_tables()
        init_scheduled_broadcast_tables()
        init_poll_tables()
        init_settings_tables()
        init_privacy_and_stop_tables()
        init_rules_tables()
        init_custom_commands_table()
        init_moderation_tables()
        init_moderation_actions_tables()

        logger.info("База данных успешно проинициализирована без дубликатов.")
    except Exception as e:
        logger.error(f"Ошибка при инициализации базы данных: {e}")
        if conn:
            conn.rollback()
    finally:
        if conn:
            cursor.close()
            conn.close()


def register_moba_chat_activity(user_id, chat_id):
    if not chat_id or chat_id > 0:
        return

    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            sql = """  INSERT INTO moba_chat_activity (chat_id, user_id, last_activity)
                VALUES (%s, %s, CURRENT_TIMESTAMP)
                ON CONFLICT (chat_id, user_id) DO UPDATE
                SET last_activity = CURRENT_TIMESTAMP; """
            cursor.execute(sql, (chat_id, user_id))
            conn.commit()
    finally:
        conn.close()


def get_user_data(user_id, username) -> dict:
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=DictCursor)
        cursor.execute("SELECT data FROM laviska_users WHERE user_id = %s", (user_id,))
        row = cursor.fetchone()
        if row:
            user_data = row['data']
            if user_data.get('username') != username:
                user_data['username'] = username
                update_user_data(user_id, {"username": username})  # Отдельный вызов для обновления в БД
            return user_data
        else:
            initial_data = {
                "username": username,
                "cards": {},
                "crystals": 0,
                "spins": 0,
                "last_spin_time": 0,
                "last_spin_cooldown": COOLDOWN_SECONDS,
                "current_collection_view_index": 0,
                "achievements": []}
            cursor.execute(
                """INSERT INTO laviska_users (user_id, username, data) VALUES (%s, %s, %s)
                   ON CONFLICT (user_id) DO UPDATE SET username = EXCLUDED.username, data = EXCLUDED.data, updated_at = NOW()""",
                (user_id, username, json.dumps(initial_data)))
            conn.commit()
            return initial_data
    except psycopg2.Error as e:
        logger.error(f"Ошибка при получении данных пользователя Лависки {user_id}: {e}", exc_info=True)
        return {}
    finally:
        if conn:
            conn.close()

def update_piety_and_prayer_db_chat(user_id: int, chat_id: int, gained_piety: float):
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO gospel_chat_activity (user_id, chat_id, prayer_count, total_piety_score)
            VALUES (%s, %s, 1, %s)
            ON CONFLICT (user_id, chat_id) DO UPDATE SET
                prayer_count = gospel_chat_activity.prayer_count + 1,
                total_piety_score = gospel_chat_activity.total_piety_score + %s  ''', (user_id, chat_id, gained_piety, gained_piety))
        conn.commit()
    except psycopg2.Error as e:
        logger.error(f"Ошибка при обновлении чат-активности для {user_id} в чате {chat_id}: {e}", exc_info=True)
        if conn:
            conn.rollback()
    finally:
        if conn:
            conn.close()


def get_gospel_leaderboard_by_chat(chat_id: int, sort_by: str, limit: int = 50) -> List[Dict]:
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=DictCursor)
        order_clause = "gu.prayer_count DESC" if sort_by == 'prayers' else "gu.total_piety_score DESC"
        cursor.execute(f"""
            SELECT
                gu.user_id,
                gu.prayer_count,
                gu.total_piety_score,
                gu.first_name_cached,
                gu.username_cached
            FROM gospel_users gu
            WHERE EXISTS (
                SELECT 1
                FROM gospel_chat_activity gca
                WHERE gca.user_id = gu.user_id
                  AND gca.chat_id = %s )
            AND gu.gospel_found = TRUE -- Только те, кто нашел Евангелие
            ORDER BY {order_clause}
            LIMIT %s """, (chat_id, limit))

        return [dict(row) for row in cursor.fetchall()]
    except psycopg2.Error as e:
        logger.error(f"Ошибка при получении чат-лидерборда для чата {chat_id}: {e}", exc_info=True)
        return []
    finally:
        if conn:
            conn.close()


def get_gospel_leaderboard_global(sort_by: str, limit: int = 50) -> List[Dict]:
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=DictCursor)
        order_clause = "prayer_count DESC" if sort_by == 'prayers' else "total_piety_score DESC"
        cursor.execute(f""" 
        SELECT
        user_id,
                prayer_count,
                total_piety_score,
                first_name_cached,
                username_cached
            FROM gospel_users
            WHERE gospel_found = TRUE
            ORDER BY {order_clause}
            LIMIT %s
        """, (limit,))
        return [dict(row) for row in cursor.fetchall()]
    except psycopg2.Error as e:
        logger.error(f"Ошибка при получении глобального лидерборда: {e}", exc_info=True)
        return []
    finally:
        if conn:
            conn.close()


def is_card_favorite(user_id: int, collection_type: str, card_id: int) -> bool:
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1 FROM user_favorite_cards
                WHERE user_id = %s AND collection_type = %s AND card_id = %s
                """,
                (user_id, collection_type, card_id),  )
            return cur.fetchone() is not None
    finally:
        if conn:
            conn.close()


def toggle_favorite_card(user_id: int, collection_type: str, card_id: int) -> bool:
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute( """
                DELETE FROM user_favorite_cards
                WHERE user_id = %s AND collection_type = %s AND card_id = %s""",
                (user_id, collection_type, card_id),   )
            if cur.rowcount > 0:
                conn.commit()
                return False
            cur.execute( """
                INSERT INTO user_favorite_cards (user_id, collection_type, card_id)
                VALUES (%s, %s, %s)
                ON CONFLICT (user_id, collection_type, card_id) DO NOTHING   """,
                (user_id, collection_type, card_id),  )
        conn.commit()
        return True
    except Exception:
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()


def get_user_favorites(user_id: int) -> list[dict]:
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor(cursor_factory=DictCursor) as cur:
            cur.execute( """
                SELECT collection_type, card_id
                FROM user_favorite_cards
                WHERE user_id = %s
                ORDER BY created_at ASC, id ASC  """,
                (user_id,),  )
            return [dict(r) for r in cur.fetchall()]
    finally:
        if conn:
            conn.close()


def get_user_favorites_count(user_id: int) -> int:
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute( "SELECT COUNT(*) FROM user_favorite_cards WHERE user_id = %s",
                (user_id,), )
            row = cur.fetchone()
            return int(row[0]) if row else 0
    finally:
        if conn:
            conn.close()


def update_piety_and_prayer_db(user_id: int, gained_piety: float, last_prayer_time: datetime):
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute('''
            UPDATE gospel_users SET
                prayer_count = prayer_count + 1,
                total_piety_score = total_piety_score + %s,
                last_prayer_time = %s
            WHERE user_id = %s ''', (gained_piety, last_prayer_time, user_id))
        conn.commit()
        if cursor.rowcount == 0:
            logger.warning(f"Попытка атомарного обновления молитвы для {user_id}, но пользователь не найден.")
    except psycopg2.Error as e:
        logger.error(f"Ошибка при атомарном обновлении молитвы для {user_id}: {e}", exc_info=True)
        if conn:
            conn.rollback()
    finally:
        if conn:
            conn.close()


def update_curse_db(user_id: int, cursed_until: datetime):
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute('''
            UPDATE gospel_users SET
                cursed_until = %s
            WHERE user_id = %s ''', (cursed_until, user_id))
        conn.commit()
    except psycopg2.Error as e:
        logger.error(f"Ошибка при обновлении проклятия для {user_id}: {e}", exc_info=True)
        if conn:
            conn.rollback()
    finally:
        if conn:
            conn.close()


def add_gospel_game_user(user_id: int, first_name: str, username: Optional[str] = None):
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO gospel_users (user_id, initialized, gospel_found, first_name_cached, username_cached)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (user_id) DO NOTHING  ''', (user_id, False, False, first_name, username))
        conn.commit()
    except psycopg2.Error as e:
        logger.error(f"Ошибка при добавлении пользователя {user_id} в gospel_game.db: {e}", exc_info=True)
    finally:
        if conn:
            conn.close()


def update_gospel_game_user_cached_data(user_id: int, first_name: str, username: Optional[str] = None):
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute(''' UPDATE gospel_users SET first_name_cached = %s, username_cached = %s WHERE user_id = %s ''', (first_name, username, user_id))
        conn.commit()
    except psycopg2.Error as e:
        logger.error(f"Ошибка при обновлении кэшированных данных пользователя {user_id} в gospel_game.db: {e}",  exc_info=True)
    finally:
        if conn:
            conn.close()


def get_gospel_game_user_data(user_id: int) -> Optional[dict]:
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=DictCursor)
        cursor.execute('SELECT * FROM gospel_users WHERE user_id = %s', (user_id,))
        user_data = cursor.fetchone()
        if user_data:
            data = dict(user_data)
            data['prayer_count'] = data.get('prayer_count') or 0
            data['total_piety_score'] = data.get('total_piety_score') or 0.0
            return data
        return None
    except psycopg2.Error as e:
        logger.error(f"Ошибка при получении данных пользователя {user_id} из gospel_game.db: {e}", exc_info=True)
        return None
    finally:
        if conn:
            conn.close()


def update_gospel_game_user_data(user_id: int, prayer_count: int, total_piety_score: float, last_prayer_time: datetime, cursed_until: Optional[datetime], gospel_found: bool, first_name_cached: str,username_cached: Optional[str]):
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute('''UPDATE gospel_users SET prayer_count = %s, total_piety_score = %s, last_prayer_time = %s, cursed_until = %s, gospel_found = %s, first_name_cached = %s, username_cached = %s WHERE user_id = %s''',
            (prayer_count, total_piety_score, last_prayer_time, cursed_until, gospel_found, first_name_cached,
             username_cached, user_id))
        conn.commit()
    except psycopg2.Error as e:
        logger.error(f"Ошибка при обновлении данных пользователя {user_id} в gospel_game.db: {e}", exc_info=True)
    finally:
        if conn:
            conn.close()


async def prayer_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.message.from_user
    user_id = user.id
    chat_id = update.effective_chat.id
    await asyncio.to_thread(update_gospel_game_user_cached_data, user.id, user.first_name, user.username)
    user_data = await asyncio.to_thread(get_gospel_game_user_data, user_id)
    if not user_data or not user_data['gospel_found']:
        await update.message.reply_text("⛩️ Для того чтоб ходить на службу вам нужно найти важные реликвии — книги Евангелие \n\n"
            "Возможно если вы взовете к помощи, вы обязательно ее получите \n\n"
            "📜 «Найти Евангелие» — кто знает, может так у вас получится…🤫")
        return
    current_time = datetime.now(timezone.utc)
    cursed_until = user_data['cursed_until']
    if cursed_until and current_time < cursed_until:
        remaining_time = cursed_until - current_time
        hours = int(remaining_time.total_seconds() // 3600)
        minutes = int((remaining_time.total_seconds() % 3600) // 60)
        await update.message.reply_text(f'У вас бесноватость 👹\n<blockquote>📿 Вы не сможете молиться еще {hours} часа(ов), {minutes} минут(ы). </blockquote> ', parse_mode=ParseMode.HTML)
        return
    is_friday = current_time.weekday() == 4
    is_early_morning = current_time.hour >= 21 or current_time.hour < 1
    if (is_friday or is_early_morning) and random.random() < 0.08:
        cursed_until_new = current_time + timedelta(hours=8)
        await asyncio.to_thread(update_curse_db, user_id, cursed_until_new)
        await update.message.reply_text("У вас бесноватость 👹. Похоже вашу мольбу услышал кое-кто….другой\n<blockquote>📿 Вы пока не можете молиться.</blockquote>",parse_mode=ParseMode.HTML)
        return
    last_prayer_time = user_data['last_prayer_time']
    if last_prayer_time and current_time < last_prayer_time + timedelta(hours=1):
        remaining_time = (last_prayer_time + timedelta(hours=1)) - current_time
        minutes = int(remaining_time.total_seconds() // 60)
        seconds = int(remaining_time.total_seconds() % 60)
        await update.message.reply_text(f'...Похоже никто не слышит вашей мольбы\n<blockquote>📿 Попробуйте прийти на службу через {minutes} минут(ы) и {seconds} секунд(ы).</blockquote>',parse_mode=ParseMode.HTML)
        return
    gained_piety = round(random.uniform(1, 20) / 2, 1)
    await asyncio.to_thread(update_piety_and_prayer_db, user_id, gained_piety, current_time)
    if update.effective_chat.type in ['group', 'supergroup']:
        await asyncio.to_thread(update_piety_and_prayer_db_chat, user_id, chat_id, gained_piety)
    await update.message.reply_text(f'⛩️ Ваши мольбы были услышаны! \n<blockquote>✨ Набожность +{gained_piety}</blockquote>',parse_mode=ParseMode.HTML)


async def _get_leaderboard_message(context: ContextTypes.DEFAULT_TYPE, chat_id: int, view: str, scope: str,page: int = 1) -> Tuple[
    str, InlineKeyboardMarkup]:
    limit = PAGE_SIZE  
    if scope == 'chat':
        limit = 20
        leaderboard_data = await asyncio.to_thread(get_gospel_leaderboard_by_chat, chat_id, view, limit)
        title = (f"⛩️ Топ {'услышанных молитв:' if view == 'prayers' else 'самых набожных:'}\n"
                 f"<i>\n*Чтобы ваше имя высветилось в «топ чата», вам нужно совершить хотя бы одну молитву в этом чате</i>")
    elif scope == 'global':
        leaderboard_data = await asyncio.to_thread(get_gospel_leaderboard_global, view)
        title = f"🪐 Общий топ {'услышанных молитв:' if view == 'prayers' else 'самых набожных:'}"
    else:
        return "Неверная область топа.", InlineKeyboardMarkup([])
    total_users = len(leaderboard_data)
    if scope == 'global':
        total_pages = (total_users + PAGE_SIZE - 1) // PAGE_SIZE
        if page < 1: page = 1
        if total_users > 0 and page > total_pages: page = total_pages
        start_index = (page - 1) * PAGE_SIZE
        end_index = start_index + PAGE_SIZE
        current_page_leaderboard = leaderboard_data[start_index:end_index]
    else:
        total_pages = 1
        start_index = 0
        current_page_leaderboard = leaderboard_data[:limit]  # Ограничиваем для чата
    message_text = f"<b>{title}</b>\n\n"
    keyboard_buttons = []
    if total_users == 0:
        message_text += "<i>Пока нет активных пользователей.</i>"
        return message_text, InlineKeyboardMarkup([])
    for rank_offset, row in enumerate(current_page_leaderboard):
        uid = row['user_id']
        score = row['prayer_count'] if view == 'prayers' else row['total_piety_score']
        cached_first_name = row['first_name_cached']
        cached_username = row['username_cached']
        rank = start_index + rank_offset + 1
        display_text = cached_first_name or (f"@{cached_username}" if cached_username else f"ID: {uid}")
        mention = mention_html(uid, display_text)
        score_formatted = f"{score}" if view == 'prayers' else f"{score:.1f}"
        unit = "молитв" if view == 'prayers' else "набожности"
        message_text += f"<code>{rank}.</code> {mention} — <b>{score_formatted}</b> {unit}\n"
    switch_view_button = InlineKeyboardButton( "✨ Набожность" if view == 'prayers' else "📿 Молитвы",
        callback_data=f"gospel_top_{'piety' if view == 'prayers' else 'prayers'}_scope_{scope}_page_1" )
    if scope == 'chat':
        scope_button = InlineKeyboardButton("🪐 Общий Топ", callback_data=f"gospel_top_{view}_scope_global_page_1")
        keyboard_buttons.append([scope_button, switch_view_button])
    else:  
        scope_button = InlineKeyboardButton("🏠 Топ чата", callback_data=f"gospel_top_{view}_scope_chat_page_1")
        keyboard_buttons.append([scope_button, switch_view_button])
        if total_pages > 1:
            nav_row = []
            if page > 1:
                nav_row.append(InlineKeyboardButton("< Назад", callback_data=f"gospel_top_{view}_scope_global_page_{page - 1}"))
            nav_row.append(InlineKeyboardButton(f"{page}/{total_pages}", callback_data="ignore_page_num"))
            if page < total_pages:
                nav_row.append(InlineKeyboardButton("Вперед >>", callback_data=f"gospel_top_{view}_scope_global_page_{page + 1}"))
            if nav_row:
                keyboard_buttons.append(nav_row)
    return message_text, InlineKeyboardMarkup(keyboard_buttons)


async def top_gospel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.message.from_user
    user_id = user.id
    chat_id = update.effective_chat.id
    await asyncio.to_thread(update_gospel_game_user_cached_data, user.id, user.first_name, user.username)
    user_data = await asyncio.to_thread(get_gospel_game_user_data, user_id)
    if not user_data or not user_data['gospel_found']:
        await update.message.reply_text("⛩️ Для того чтоб просмотреть топ, вам нужно найти важные реликвии — книги Евангелие \n\n"
            "Возможно если вы взовете к помощи, вы обязательно ее получите \n\n"
            "📜 «Найти Евангелие» — кто знает, может так у вас получится…🤫" )
        return
    scope = 'chat'
    if update.effective_chat.type == 'private':
        scope = 'global'
    message_text, reply_markup = await _get_leaderboard_message(context, chat_id, 'prayers', scope, 1)
    try:
        await update.message.reply_text(message_text, reply_markup=reply_markup, parse_mode=ParseMode.HTML)
    except Exception as e:
        logger.error(f"Ошибка при отправке сообщения топа Евангелий: {e}", exc_info=True)
        await update.message.reply_text("Произошла ошибка при получении топа. Пожалуйста, попробуйте еще раз.")


async def check_and_award_achievements(update_or_user_id, context: ContextTypes.DEFAULT_TYPE, user_data: dict):
    if isinstance(update_or_user_id, Update):
        user_id = update_or_user_id.effective_user.id
    else:
        user_id = int(update_or_user_id)

    
    async def send_notification(text):
        if isinstance(update_or_user_id, Update) and update_or_user_id.message:
            try:
                await update_or_user_id.message.reply_text(text, parse_mode=ParseMode.HTML)
                return
            except Exception:
                pass
        try:
            await context.bot.send_message(chat_id=user_id, text=text, parse_mode=ParseMode.HTML)
        except Exception:
            logger.warning(f"Не удалось отправить уведомление о достижении пользователю {user_id}")

    unique_count = len(user_data.get("cards", {}))
    newly_awarded = []

    for ach in ACHIEVEMENTS:
        ach_id = ach["id"]
        if ach_id in user_data.get("achievements", []):
            continue
        if unique_count >= ach["threshold"]:
            reward = ach["reward"]
            if reward["type"] == "spins":
                user_data["spins"] = user_data.get("spins", 0) + int(reward["amount"])
                msg = f"🏆 Получено достижение! {ach['name']}\nПолучено 🧧 {reward['amount']} жетонов!"
            elif reward["type"] == "crystals":
                user_data["crystals"] = user_data.get("crystals", 0) + int(reward["amount"])
                msg = f"🏆 Получено достижение! {ach['name']}\nВам начислено {reward['amount']} 🧩!"
            else:
                msg = f"🏆 Получено достижение!  {ach['name']}\nНаграда получена!"

            user_data.setdefault("achievements", []).append(ach_id)
            newly_awarded.append(msg)
    if newly_awarded:
        await asyncio.to_thread(update_user_data, user_id, user_data)
        for text in newly_awarded:
            await send_notification(text)


async def lav_iska(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user_id = update.effective_user.id
    username = update.effective_user.username or update.effective_user.first_name
    user_data = await asyncio.to_thread(get_user_data, user_id, username)
    current_time = time.time()
    last_time = user_data.get("last_spin_time", 0)
    last_cd = user_data.get("last_spin_cooldown", COOLDOWN_SECONDS)
    if current_time - last_time < last_cd:
        remaining = int(last_cd - (current_time - last_time))
        hours = remaining // 3600
        minutes = (remaining % 3600) // 60
        seconds = remaining % 60
        parts = []
        if hours > 0:
            parts.append(f"{hours} ч")
        if minutes > 0:
            parts.append(f"{minutes} мин")
        if hours == 0 and minutes == 0:
            parts.append(f"{seconds} сек")
        await update.message.reply_text(
            f"⏳ <b>Вы уже получали карту</b>\n<blockquote> Получить карту можно через {' '.join(parts)}</blockquote>",
            parse_mode=ParseMode.HTML)
        return
    owned_card_ids_set = set(user_data["cards"].keys())
    all_card_ids_set = set(str(i) for i in range(1, NUM_PHOTOS + 1))
    new_card_ids_available = list(all_card_ids_set - owned_card_ids_set)
    chosen_card_id = None
    is_new_card = False
    used_spin = False
    if user_data.get("spins", 0) > 0:
        old_spins = user_data["spins"]
        user_data["spins"] -= 1
        new_spins = user_data["spins"]
        used_spin = True
        user_data["last_spin_time"] = current_time
        user_data["last_spin_cooldown"] = SPIN_USED_COOLDOWN  # 10 минут
        if new_card_ids_available:
            chosen_card_id = int(random.choice(new_card_ids_available))
            is_new_card = True
            await update.message.reply_text("<b>Вы потратили жетон и получили уникальную карточку!</b>\n"
                "<blockquote>Ожидание следующей карты снижено до 10 минут!</blockquote>\n"
                f"<b>{old_spins} 🧧 &gt;&gt; {new_spins} 🧧</b>", parse_mode=ParseMode.HTML, )
        else:
            chosen_card_id = int(random.choice(list(owned_card_ids_set))) if owned_card_ids_set else random.choice(
                range(1, NUM_PHOTOS + 1))
            await update.message.reply_text(  "<b>У вас уже есть все карточки!</b>\n"
                f"<blockquote>Вы потратили жетон, вам начислены {REPEAT_CRYSTALS_BONUS} 🧩 фрагментов.\n"
                "Ожидание следующей карты снижено до 10 минут!</blockquote>\n"
                f"<b>{old_spins} 🧧 &gt;&gt; {new_spins} 🧧</b>", parse_mode=ParseMode.HTML, )
    else:
        user_data["last_spin_time"] = current_time
        user_data["last_spin_cooldown"] = COOLDOWN_SECONDS
        if new_card_ids_available and owned_card_ids_set:
            if random.random() < 0.8:
                chosen_card_id = int(random.choice(new_card_ids_available))
                is_new_card = True
            else:
                chosen_card_id = int(random.choice(list(owned_card_ids_set)))
        elif new_card_ids_available:
            chosen_card_id = int(random.choice(new_card_ids_available))
            is_new_card = True
        elif owned_card_ids_set: 
            chosen_card_id = int(random.choice(list(owned_card_ids_set)))
        else: 
            chosen_card_id = random.choice(range(1, NUM_PHOTOS + 1))
            is_new_card = True
    if chosen_card_id is None:
        await update.message.reply_text("Не удалось выбрать карточку. Пожалуйста, свяжитесь с администратором.")
        await asyncio.to_thread(update_user_data, user_id, user_data)
        return
    card_id_str = str(chosen_card_id)
    caption_suffix_actual = ""
    if is_new_card:
        user_data["cards"][card_id_str] = 1
        if not owned_card_ids_set:  # Проверяем, что это действительно первая карточка
            user_data["first_card_date"] = datetime.now(timezone.utc).isoformat()
        caption_suffix_actual = ( "\n<blockquote>Вкладыши Love is… появились в конце 1960-х из личных "
            "зарисовок Ким Гроув, которые она рисовала для своего возлюбленного Роберта</blockquote>" )
    else:
        user_data["cards"][card_id_str] = user_data["cards"].get(card_id_str, 0) + 1
        user_data["crystals"] += REPEAT_CRYSTALS_BONUS
        caption_suffix_actual = ( "\n<blockquote>Вкладыши Love is… появились в конце 1960-х из личных "
            "зарисовок Ким Гроув, которые она рисовала для своего возлюбленного Роберта</blockquote>"
            f"\n<b>Вы получили {REPEAT_CRYSTALS_BONUS} 🧩 фрагментов за повторку!</b>")
    photo_path = PHOTO_DETAILS[chosen_card_id]["path"]
    base_caption = html.escape(PHOTO_DETAILS[chosen_card_id]["caption"])
    caption = base_caption + caption_suffix_actual
    try:
        with open(photo_path, "rb") as photo_file:
            await update.message.reply_photo( photo=photo_file,  caption=caption,  parse_mode=ParseMode.HTML,)
    except FileNotFoundError:
        await update.message.reply_text(f"Ошибка: Файл фотографии не найден по пути {photo_path}")
        logger.error(f"File not found: {photo_path}")
    except Exception as e:
        await update.message.reply_text(f"Произошла ошибка при отправке фото: {e}")
        logger.error(f"Error sending photo: {e}", exc_info=True)
    await check_and_award_achievements(update, context, user_data)
    await asyncio.to_thread(update_user_data, user_id, user_data)


def update_user_data(user_id, new_data: dict):
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=DictCursor)
        cursor.execute("SELECT data FROM laviska_users WHERE user_id = %s", (user_id,))
        row = cursor.fetchone()
        if not row:
            initial_data = {"username": new_data.get("username", "unknown"),  "cards": {}, "crystals": 0, "spins": 0, "last_spin_time": 0,  "last_spin_cooldown": COOLDOWN_SECONDS, "current_collection_view_index": 0, "achievements": []  }
            initial_data.update(new_data) 
            cursor.execute("""INSERT INTO laviska_users (user_id, username, data, updated_at) VALUES (%s, %s, %s, NOW())
                   ON CONFLICT (user_id) DO UPDATE SET username = EXCLUDED.username, data = EXCLUDED.data, updated_at = NOW()""", (user_id, initial_data.get("username"), json.dumps(initial_data)))
        else:
            existing_data = row['data']
            existing_data.update(new_data)
            cursor.execute("""UPDATE laviska_users SET data = %s, username = %s, updated_at = NOW() WHERE user_id = %s""",(json.dumps(existing_data), existing_data.get("username", "unknown"), user_id) )
        conn.commit()
    except psycopg2.Error as e:
        logger.error(f"Ошибка при обновлении данных пользователя Лависки {user_id}: {e}", exc_info=True)
    finally:
        if conn:
            conn.close()


async def handle_cards_col_loveis(update: Update, context: ContextTypes.DEFAULT_TYPE,):
    query = update.callback_query
    if not query or not query.from_user:
        return
    user_id = query.from_user.id
    chat_id = query.message.chat_id
    message_id = query.message.message_id
    owner_id = NOTEBOOK_MENU_OWNERSHIP.get((chat_id, message_id))
    if owner_id is not None and owner_id != user_id:
        await query.answer("Это меню другого игрока.", show_alert=True)
        return
    await query.answer()
    data = query.data or ""
    index = 0
    source = "cards" 
    if "_from_" in data:
        base_part, src = data.rsplit("_from_", 1)
        source = src 
        if "_" in base_part and base_part.rsplit("_", 1)[-1].isdigit():
            index = int(base_part.rsplit("_", 1)[-1])
    elif "_" in data and data.rsplit("_", 1)[-1].isdigit():
        index = int(data.rsplit("_", 1)[-1])
    username = query.from_user.username or query.from_user.first_name or str(user_id)
    user_data = await asyncio.to_thread(get_user_data, user_id, username)
    cards_dict = (user_data or {}).get("cards", {})
    owned_ids = sorted([ int(cid) for cid, qty in cards_dict.items() if qty > 0 and str(cid).isdigit() and int(cid) in PHOTO_DETAILS ])
    if not owned_ids:
        await query.answer("У вас пока нет вкладышей Love is…", show_alert=True)
        return
    index = max(0, min(index, len(owned_ids) - 1))
    card_id = owned_ids[index]
    count = cards_dict.get(str(card_id), 1)
    photo_path = PHOTO_DETAILS[card_id]["path"]
    raw_caption = PHOTO_DETAILS[card_id].get("caption", "❤️‍🔥 LOVE IS…")
    caption = (f"{html.escape(raw_caption)}\n\n"
        f"<blockquote>Таких вкладышей: <b>{count} шт.</b>\n"
        f"Вкладыш {index + 1} из {len(owned_ids)}</blockquote>")

    is_fav = await asyncio.to_thread(is_card_favorite, user_id, "love", card_id)
    heart_icon = "❤️" if is_fav else "🤍"
    nav = []
    if index > 0:
        nav.append(InlineKeyboardButton("<", callback_data=f"cards_col_loveis_{index - 1}_from_{source}") )
    nav.append(InlineKeyboardButton(heart_icon, callback_data=f"fav_t:love:{card_id}"))
    if index < len(owned_ids) - 1:
        nav.append( InlineKeyboardButton(">", callback_data=f"cards_col_loveis_{index + 1}_from_{source}") )
    if source == "notebook":
        back_button = InlineKeyboardButton("« Блокнот", callback_data="back_to_main_collection")
    else:
        back_button = InlineKeyboardButton("⬅️ К коллекциям", callback_data="moba_my_cards")
    keyboard = [nav,[ InlineKeyboardButton(f"{index + 1}/{len(owned_ids)}", callback_data="moba_ignore"),
            back_button,],]
    reply_markup = InlineKeyboardMarkup(keyboard)
    try:
        if query.message and query.message.photo:
            with open(photo_path, "rb") as ph:
                await query.edit_message_media( media=InputMediaPhoto(media=ph, caption=caption, parse_mode=ParseMode.HTML),   reply_markup=reply_markup, )
        else:
            try:
                await query.message.delete()
            except Exception:
                pass
            thread_id = getattr(query.message, "message_thread_id", None)
            with open(photo_path, "rb") as ph:
                new_msg = await context.bot.send_photo(    chat_id=chat_id,    message_thread_id=thread_id,   photo=ph, caption=caption, reply_markup=reply_markup,  parse_mode=ParseMode.HTML,)
            NOTEBOOK_MENU_OWNERSHIP[(new_msg.chat_id, new_msg.message_id)] = user_id

    except FileNotFoundError:
        logger.error(f"Файл фото Love is не найден: {photo_path}")
        await query.answer("Фото карточки не найдено на сервере.", show_alert=True)
    except Exception as e:
        logger.exception("Ошибка при отображении карточки Love is: %s", e)


async def _open_love_is_menu(  user_id: int,  username: str,   context: ContextTypes.DEFAULT_TYPE, chat_id: int,   message_thread_id: int | None = None,query: CallbackQuery | None = None,):
    user_data = await asyncio.to_thread(get_user_data, user_id, username)
    moba_user = await asyncio.to_thread(get_moba_user, user_id)
    cards_count = len((user_data or {}).get("cards", {}))
    spins = (user_data or {}).get("spins", 0) or 0
    crystals = (user_data or {}).get("crystals", 0) or 0
    bot_uid = (moba_user or {}).get("bot_user_id")
    uid_str = str(bot_uid).zfill(4) if bot_uid is not None else str(user_id)[-4:]
    nickname = (moba_user or {}).get("nickname") or username or "Игрок"
    user_achs = set((user_data or {}).get("achievements", []))
    title = "Без звания"
    for ach in reversed(ACHIEVEMENTS):
        if ach["id"] in user_achs:
            raw_title = ach.get("name", "").split("\n")[0]
            if "«" in raw_title and "»" in raw_title:
                title = raw_title[raw_title.find("«"): raw_title.rfind("»") + 1]
            else:
                title = raw_title
            break
    avatar_bytes = None
    try:
        photos = await context.bot.get_user_profile_photos(user_id=user_id, limit=1)
        if photos.photos:
            file_obj = await context.bot.get_file(photos.photos[0][-1].file_id)
            buf = BytesIO()
            await file_obj.download_to_memory(out=buf)
            avatar_bytes = buf.getvalue()
        elif DEFAULT_PROFILE_IMAGE and os.path.exists(DEFAULT_PROFILE_IMAGE):
            with open(DEFAULT_PROFILE_IMAGE, "rb") as f:
                avatar_bytes = f.read()
    except Exception as av_err:
        logger.warning(f"Не удалось получить аватар для Love is: {av_err}")
    card_buf = await asyncio.to_thread(  build_loveis_card_image,   avatar_bytes=avatar_bytes,   nickname=nickname,  uid_str=uid_str,      title=title,    cards_count=cards_count,    total_cards=NUM_PHOTOS,  spins=spins, crystals=crystals,)
    caption = ( f"📙 <b>Блокнот Love is…</b>\n"
        f"<blockquote>🔖 Собрано вкладышей: <b>{cards_count}/{NUM_PHOTOS}</b>\n"
        f"🧧 Жетоны: <b>{spins}</b>\n 🧩 Фрагменты: <b>{crystals}</b></blockquote>")
    keyboard = [[InlineKeyboardButton("📒 Мои карты Love is", callback_data="cards_col_loveis_0_from_notebook")],
                [InlineKeyboardButton("🌙 Достижения", callback_data="show_achievements"),
                 InlineKeyboardButton("🧧 Жетоны", callback_data="buy_spins"), ], ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    if query and query.message and query.message.photo:
        card_buf.seek(0)
        await query.edit_message_media(media=InputMediaPhoto(media=card_buf, caption=caption, parse_mode=ParseMode.HTML), reply_markup=reply_markup,)
        NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = user_id
    else:
        if query and query.message:
            try:
                await query.message.delete()
            except Exception:
                pass
        card_buf.seek(0)
        new_msg = await context.bot.send_photo( chat_id=chat_id, message_thread_id=message_thread_id,  photo=card_buf,  caption=caption,   reply_markup=reply_markup, parse_mode=ParseMode.HTML,)
        NOTEBOOK_MENU_OWNERSHIP[(new_msg.chat_id, new_msg.message_id)] = user_id

async def show_love_is_menu(update_or_query, context: ContextTypes.DEFAULT_TYPE):
    if isinstance(update_or_query, Update):
        query = update_or_query.callback_query
        msg = update_or_query.effective_message
        user = update_or_query.effective_user
        chat = update_or_query.effective_chat
    else:
        query = update_or_query
        msg = query.message
        user = query.from_user
        chat = query.message.chat
    if query:
        await query.answer()
    user_id = user.id
    username = user.username or user.first_name or str(user_id)
    chat_id = chat.id
    thread_id = getattr(msg, "message_thread_id", None)
    await _open_love_is_menu(  user_id=user_id,     username=username,context=context,  chat_id=chat_id,  message_thread_id=thread_id,query=query,)

async def edit_to_love_is_menu(update_or_query,context: ContextTypes.DEFAULT_TYPE,):
    if isinstance(update_or_query, Update):
        query = update_or_query.callback_query
    else:
        query = update_or_query
    if not query or not query.message or not query.from_user:
        logger.warning("edit_to_love_is_menu: не удалось получить callback или сообщение")
        return
    user_id = query.from_user.id
    chat_id = query.message.chat_id
    message_id = query.message.message_id
    owner_id = NOTEBOOK_MENU_OWNERSHIP.get((chat_id, message_id))
    if owner_id is not None and owner_id != user_id:
        await query.answer("Это меню другого игрока.", show_alert=True)
        return
    await query.answer()
    username = query.from_user.username or query.from_user.first_name or str(user_id)
    await _open_love_is_menu( user_id=user_id,  username=username, context=context,   chat_id=chat_id,message_thread_id=query.message.message_thread_id, query=query,)

async def send_collection_card(query: Update.callback_query, user_data, card_id):
    user_id = query.from_user.id
    owned_card_ids = sorted([int(cid) for cid in user_data["cards"].keys()])
    if not owned_card_ids:
        await edit_to_love_is_menu(query, query.application)
        return
    card_count = user_data["cards"].get(str(card_id), 0)
    photo_path = PHOTO_DETAILS[card_id]["path"]
    caption_text = (
        f"{PHOTO_DETAILS[card_id]['caption']}"
        f" Таких карт у вас - {card_count}")
    is_fav = await asyncio.to_thread(is_card_favorite, user_id, "love", int(card_id))
    heart_icon = "❤️" if is_fav else "🤍"
    keyboard = []
    nav_buttons = []
    if len(owned_card_ids) > 1:
        nav_buttons.append(InlineKeyboardButton("← Предыдущая", callback_data="nav_card_prev"))
    nav_buttons.append(InlineKeyboardButton(heart_icon, callback_data=f"fav_t:love:{int(card_id)}"))
    if len(owned_card_ids) > 1:
        nav_buttons.append(InlineKeyboardButton("Следующая →", callback_data="nav_card_next"))
    keyboard.append(nav_buttons)
    keyboard.append([InlineKeyboardButton("Вернуться в коллекцию", callback_data="back_to_main_collection")])
    reply_markup = InlineKeyboardMarkup(keyboard)
    try:
        with open(photo_path, "rb") as ph:
            await query.edit_message_media(media=InputMediaPhoto(media=ph, caption=caption_text), reply_markup=reply_markup,)
        NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = user_id
    except BadRequest as e:
        logger.warning(f"Failed to edit message media for card view: {e}. Sending new message.", exc_info=True)
        try:
            with open(photo_path, "rb") as ph:
                msg = await query.bot.send_photo(   chat_id=query.message.chat_id,   photo=ph, caption=caption_text,  reply_markup=reply_markup,)
            NOTEBOOK_MENU_OWNERSHIP[(msg.chat_id, msg.message_id)] = user_id
        except Exception as new_send_e:
            logger.error(f"Failed to send new photo for card view after edit failure: {new_send_e}", exc_info=True)
            await query.bot.send_message( chat_id=query.from_user.id, text="Произошла ошибка при отображении карточки. Пожалуйста, попробуйте еще раз.",)
    except Exception as e:
        logger.error(f"Failed to edit message media for card view with unexpected error: {e}", exc_info=True)
        await query.bot.send_message( chat_id=query.from_user.id,  text="Произошла ошибка при отображении карточки. Пожалуйста, попробуйте еще раз.",)

async def unified_start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    chat = update.effective_chat
    if chat:
        await asyncio.to_thread( remember_broadcast_chat,  chat.id,  chat.type,  chat.title or chat.username or chat.first_name )

    if context.args and context.args[0].startswith("rules_"):
        raw_cid = context.args[0].removeprefix("rules_")
        try:
            rules_chat_id = int(raw_cid)
        except ValueError:
            rules_chat_id = None

        if rules_chat_id is not None:
            perm = await asyncio.to_thread(_get_command_perm_db, rules_chat_id, "rules", "all")
            if perm == "none":
                await update.effective_message.reply_text("📜 Правила для этого чата отключены.")
                return
            if perm == "admin":
                is_admin = await _is_chat_admin_or_owner(context.bot, rules_chat_id, update.effective_user.id)
                if not is_admin:
                    await update.effective_message.reply_text("📜 Правила доступны только администраторам.")
                    return

            cfg = await asyncio.to_thread(_get_rules_settings_db, rules_chat_id)
            if not cfg.get("text_html") and not cfg.get("media_file_id"):
                await update.effective_message.reply_text("📜 Правила для этого чата ещё не настроены.")
                return

            title = await asyncio.to_thread(_get_known_chat_title_db, rules_chat_id)
            try:
                await _send_welcome_payload(
                    context.bot,
                    update.effective_user.id,
                    cfg,
                    update.effective_user,
                    title,
                    only="full",
                )
            except Exception:
                logger.exception("Ошибка отправки правил по deep link для чата %s", rules_chat_id)
                await update.effective_message.reply_text("❌ Не удалось отправить правила.")
            return

    if context.args and context.args[0] == "universe":
        msg = update.effective_message
        if msg:
            text = (
                "<b>🌌 Выбор вселенной карт</b>\n\n"
                "Выберите вселенную, из которой бот будет выдавать вам карты по команде <code>карта</code>:"
            )
            await msg.reply_text(
                text,
                parse_mode=ParseMode.HTML,
                reply_markup=_build_universe_picker_markup(),
            )
        return


    
    if context.args and context.args[0] == "poll_reg":
        cfg = await asyncio.to_thread(_get_poll_config)
        if not cfg or not cfg[0]:
            await update.effective_message.reply_text("Регистрация уже закрыта!")
            return

        u = update.effective_user
        display_name = u.first_name or u.username or "Участник"
        added = await asyncio.to_thread(
            _toggle_participant,
            u.id,
            display_name,
            u.username,
        )
        pts = await asyncio.to_thread(_get_participants)
        count = len(pts)

        # Лог в специальную группу
        log_name = html.escape(str(display_name))
        log_user = (
            f"@{html.escape(str(u.username))}"
            if u.username
            else f"id: <code>{u.id}</code>"
        )
        action_text = (
            "Зарегистрировался по ссылке"
            if added
            else "Вышел из списка кандидатов (по ссылке)"
        )
        log_html = (
            "<b>🗳 Лог голосования</b>"
            "<blockquote>"
            f"{action_text}: <b>{log_name}</b> ({log_user})<br>"
            f"Всего участников: <b>{count}</b>"
            "</blockquote>"
        )
        await send_rich_message(
            bot_token=context.bot.token,
            chat_id=NOTIFY_LOG_CHAT_ID,
            message_thread_id=NOTIFY_LOG_THREAD_ID,
            html_content=log_html,
        )

        if added:
            dm_reg_html = (
                "<b>Вы зарегистрировались на новогоднюю номинацию!</b>"
                "<blockquote>"
                "24 декабря • начало голосования!<br>"
                "30 декабря • конец регистрации! Закрепление голосов<br>"
                "31 декабря • конец и результаты голосования!"
                "</blockquote>"
                "<tg-button-row>"
                '<tg-button type="callback_data" data="poll_list">Участники</tg-button>'
                "</tg-button-row>"
            )
            await send_rich_message(
                bot_token=context.bot.token,
                chat_id=u.id,
                html_content=dm_reg_html,
            )
        else:
            await update.effective_message.reply_text(
                "Вы уже зарегистрированы в голосовании!"
            )

        return
    if context.args and context.args[0].startswith("rules_"):
        try:
            rules_chat_id = int(context.args[0].replace("rules_", ""))
            perm = await asyncio.to_thread(_get_command_perm_db, rules_chat_id, "rules", "all")
            if perm in ("all", "private"):
                cfg = await asyncio.to_thread(_get_rules_settings_db, rules_chat_id)
                if cfg.get("text_html") or cfg.get("media_file_id"):
                    title = await asyncio.to_thread(_get_known_chat_title_db, rules_chat_id)
                    await _send_welcome_payload(context.bot, update.effective_user.id, cfg, update.effective_user, title, only="full")
                    return
        except Exception:
            logger.exception("Ошибка deep link правил")



    
    if context.args and context.args[0] == "vote":
        cfg = await asyncio.to_thread(_get_poll_config)
        if not cfg or not cfg[1]:
            await update.effective_message.reply_text(
                "Голосование еще не началось или уже закрыто."
            )
            return

        # Запускаем голосование новым сообщением
        rich_html = (
            "<b>🗳 Добро пожаловать в анонимное голосование!</b>"
            "<blockquote>Нажми кнопку ниже, чтобы начать.</blockquote>"
            "<tg-button-row>"
            '<tg-button type="callback_data" data="v_start_new" style="success">🚀 Начать</tg-button>'
            "</tg-button-row>"
        )
        await send_rich_message(
            bot_token=context.bot.token,
            chat_id=update.effective_user.id,
            html_content=rich_html,
        )
        return

    if user:
        await asyncio.to_thread(add_gospel_game_user, user.id, user.first_name, user.username)
        await asyncio.to_thread(update_gospel_game_user_cached_data, user.id, user.first_name, user.username)
    chat_url = GROUP_CHAT_INVITE_LINK if GROUP_CHAT_INVITE_LINK else f'https://t.me/{GROUP_USERNAME_PLAIN}'
    keyboard = [
        [ InlineKeyboardButton('Добавить в группу', url='https://t.me/ElytraMLbot?startgroup=join'),
            InlineKeyboardButton('Руководство', url='https://teletype.in/@meonimaw/ELYTRARUC'), ] ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    user_name = user.username or user.first_name or 'друг'
    message_text = (f'<b>Привет {user_name}!</b>\n''<blockquote>Это развлекательный бот\nФункционал постоянно пополняется, следи за обновлениями!</blockquote>')
    try:
        if os.path.exists(NOTEBOOK_MENU_IMAGE_PATH):
            data = await asyncio.to_thread(lambda: open(privetstvie, "rb").read())
            bio = io.BytesIO(data)
            bio.name = os.path.basename(privetstvie)
            bio.seek(0)
            await update.effective_message.reply_photo(   photo=bio, caption=message_text,  parse_mode=ParseMode.HTML,  reply_markup=reply_markup)
        else:
            logger.error(f"Collection menu image not found: {privetstvie}")
            await update.effective_message.reply_text(  message_text + "\n\n(Ошибка: фоновая картинка коллекции не найдена)",   parse_mode=ParseMode.HTML,   reply_markup=reply_markup)
    except Exception as e:
        logger.exception(f"Error sending collection menu photo: {e}")
        await update.effective_message.reply_text(  message_text + f"\n\n(Ошибка при отправке фоновой картинки: {e})",   parse_mode=ParseMode.HTML, reply_markup=reply_markup)

async def gospel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.message.from_user
    user_id = user.id
    await asyncio.to_thread(update_gospel_game_user_cached_data, user.id, user.first_name, user.username)
    user_data = await asyncio.to_thread(get_gospel_game_user_data, user_id)
    if not user_data or not user_data['gospel_found']:
        await update.message.reply_text(  "⛩️ Для того чтоб ходить на службу вам нужно найти важные реликвии — книги Евангелие \n\n"
            "Возможно если вы взовете к помощи, вы обязательно ее получите \n\n"
            "📜 «Найти Евангелие» — кто знает, может так у вас получится…🤫")
        return
    prayer_count = user_data['prayer_count']
    total_piety_score = user_data['total_piety_score']
    await update.message.reply_text(f'📜 Ваше евангелие:\n\nМолитвы — {prayer_count}📿\nНабожность — {total_piety_score:.1f} ✨')


async def check_hero_guess_answer(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    message = update.effective_message
    chat = update.effective_chat
    user = update.effective_user
    if not message or not message.text or not chat or not user or user.is_bot:
        return False

    thread_id = getattr(message, "message_thread_id", None)
    # Ищем сессию для этой темы или для всего чата
    session = HERO_GUESS_ROUNDS.get((chat.id, thread_id)) or HERO_GUESS_ROUNDS.get((chat.id, None))
    if not session:
        return False

    if session.get("paused") or not session.get("accepting_answers"):
        return False

    # Нормализуем текст (убираем лишние пробелы, приводим к нижнему регистру, меняем ё на е)
    user_text = message.text.strip().lower().replace("ё", "е")
    valid_answers = {str(a).strip().lower().replace("ё", "е") for a in session.get("answers", set())}

    if user_text not in valid_answers:
        return False

    # Ответ правильный! Фиксируем победу
    session["accepting_answers"] = False
    reward = session.get("reward", 450)
    display_name = user.first_name or user.username or "Игрок"

    player = session["scores"].setdefault(
        user.id,
        {"name": display_name, "points": 0, "correct": 0}
    )
    player["username"] = user.username
    player["points"] += reward
    player["correct"] += 1

    session["winner"] = {
        "name": display_name,
        "points": reward,
    }
    session["wake"].set()
    return True
async def give_card_by_universe(update: Update, context: ContextTypes.DEFAULT_TYPE, universe_key: str):
    if universe_key == "moba":
        await mobba_handler(update, context, force=True)
    elif universe_key == "love_iska":
        await lav_iska(update, context)
    elif universe_key == "abyss":
        await update.effective_message.reply_text("🌌 Вселенная «Абусс» пока в разработке!")

async def unified_text_message_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if await handle_settings_input_text(update, context):
        return
    if await handle_settings_command(update, context):
        return
    if await handle_custom_command_trigger(update, context):
        return
    if await handle_rules_text_command(update, context):
        return
    if await handle_moderation_actions_command(update, context):
        return

    if await handle_mod_role_change_command(update, context):
        return
    if await handle_staff_text_command(update, context):
        return
    
    if await handle_account_privacy_command(update, context):
        return
    if await handle_bot_stop_toggle_command(update, context):
        return
    if await handle_bot_stop_command(update, context):
        return
    if await handle_account_profile_routing(update, context):
        return
    message = update.effective_message
    if not message or not message.text:
        return
    if await handle_admin_broadcast_text(update, context):
        return
    if await handle_hero_up_request(update, context):
        return
    if message.text.strip().lower() == "мастерство":
        await masterstvo_command(update, context)
        return
    if await check_hero_guess_answer(update, context):
        return


    user = update.effective_user
    chat = update.effective_chat
    if chat:
        await asyncio.to_thread(  remember_broadcast_chat,   chat.id, chat.type,  chat.title or chat.username or chat.first_name,)
    if update.message:
        message = update.message
    elif update.edited_message:
        message = update.edited_message
    if not message or not message.text: 
        return
    user = message.from_user
    chat_id = message.chat_id
    full_message_text = message.text
    message_text_lower = full_message_text.lower().strip()
    session_key = (chat_id, getattr(message, "message_thread_id", None))
    if session_key in ACTIVE_GAMEWORLD_ROUNDS:
        session = ACTIVE_GAMEWORLD_ROUNDS[session_key]
        if (session.get("current_word_raw")
            and not session.get("word_solved")
            and is_gameworld_answer_correct(full_message_text, session["current_word_raw"])  ):
            session["word_solved"] = True
            if session.get("solved_event"):
                session["solved_event"].set()
            settings = await asyncio.to_thread(get_gameworld_chat_settings, chat_id)
            reward = GAMEWORLD_REWARDS.get(settings.get("difficulty", "легко"), 150)
            user_display = user.first_name or user.username or "Игрок"
            if user.id not in session["scores"]:
                session["scores"][user.id] = {"name": user_display, "points": 0}
            session["scores"][user.id]["points"] += reward
            await message.reply_text( f"+{reward} <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  БО! <b>{html.escape(user_display)}</b> быстрее всех на свете!", parse_mode=ParseMode.HTML,  )
            return
    if user and not user.is_bot:
        from_group = (chat_id == GROUP_CHAT_ID or (AQUATORIA_CHAT_ID and chat_id == AQUATORIA_CHAT_ID))
        await asyncio.to_thread(add_gospel_game_user, user.id, user.first_name, user.username)
        await asyncio.to_thread(update_gospel_game_user_cached_data, user.id, user.first_name, user.username)
        if message_text_lower == "блокнот":
            await show_love_is_menu(update, context)
            return
        if LAV_ISKA_REGEX.match(message_text_lower):
            await lav_iska(update, context)
            return
        elif message_text_lower == "мольба":
            await prayer_command(update, context)
            return
        elif message_text_lower == "евангелие":
            await gospel_command(update, context)
            return
        elif message_text_lower == "топ евангелий":
            await top_gospel_command(update, context)
            return
        elif message_text_lower == 'моя инфа':
            await update.message.reply_text(f'Ваш ID: {user.id}', parse_mode=ParseMode.HTML)
            return
    univ_msg = update.effective_message
    univ_user = update.effective_user
    clean_text = univ_msg.text.strip().lower() if (univ_msg and univ_msg.text) else ""
    # 0. ТЕСТ КАРТА (только для ADMIN_ID, без КД и записи в БД)
    if univ_user and univ_user.id == ADMIN_ID and (
        clean_text == "тест карта" or clean_text.startswith("тест карта ")
    ):
        raw_arg = univ_msg.text.strip()[len("тест карта"):].strip()
        await test_card_preview(update, context, raw_arg)
        return

    # 1. КОМАНДА: МОЯ ВСЕЛЕННАЯ
    if univ_user and clean_text in ("моя вселенная", "/universe", "вселенная"):
        cur_key = await asyncio.to_thread(_get_user_universe_db, univ_user.id)
        if cur_key and cur_key in CARD_UNIVERSES:
            u_info = CARD_UNIVERSES[cur_key]
            status_text = f"{u_info['emoji']} <b>{u_info['title']}</b>"
        else:
            status_text = "<i>не выбрана</i>"

        text_msg = (
            f"<blockquote>🌌 <b>Ваша карточная вселенная</b></blockquote>\n"
            f"└ Текущая: {status_text}\n\n"
            f"По команде <code>карта</code> вы получаете карты именно из этой вселенной."
        )
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("🔄 Сменить вселенную", callback_data="univ:menu")]
        ])
        await univ_msg.reply_text(text_msg, parse_mode=ParseMode.HTML, reply_markup=kb)
        return

    # 2. ПРЯМЫЕ КОМАНДЫ (не меняют дефолтную вселенную)
    direct_universe = None
    if univ_user and clean_text:
        for u_key, u_data in CARD_UNIVERSES.items():
            if clean_text in u_data["triggers"]:
                direct_universe = u_key
                break

    if direct_universe:
        await give_card_by_universe(update, context, direct_universe)
        return

    # 3. ОБЩАЯ КОМАНДА: КАРТА / КАРТУ
    if univ_user and clean_text in ("карта", "карту", "/card"):
        user_universe = await asyncio.to_thread(_get_user_universe_db, univ_user.id)

        if not user_universe or user_universe not in CARD_UNIVERSES:
            if univ_msg.chat.type in ("group", "supergroup"):
                bot_username = context.bot.username or "ElytraMLbot"
                kb = InlineKeyboardMarkup([
                    [InlineKeyboardButton("🌌 Выбрать вселенную в ЛС", url=f"https://t.me/{bot_username}?start=universe")]
                ])
                await univ_msg.reply_text(
                    f"@{univ_user.username or univ_user.first_name}, вы ещё не выбрали свою вселенную карт!\n"
                    f"Нажмите кнопку ниже, чтобы выбрать её в личных сообщениях с ботом:",
                    reply_markup=kb,
                )
            else:
                await univ_msg.reply_text(
                    "<b>🌌 Выберите вселенную для получения карт:</b>",
                    parse_mode=ParseMode.HTML,
                    reply_markup=_build_universe_picker_markup(),
                )
            return

        await give_card_by_universe(update, context, user_universe)
        return


COMMAND_LIST_TEXT = """⚙️ <b>Основные команды</b>
<b>👾 MOBA</b>
/account — профиль, карты и сумка
/shop — магазин предметов и наборов
/premium — статус и покупка Premium
/name ник — сменить игровой ник
моба — получить карточку
регнуть — сыграть матч
моба топ — рейтинг этого чата
моба топ вся — общий рейтинг
<b>❤️‍🔥 Love is…</b>
лав иска — получить вкладыш
блокнот — коллекция, достижения и жетоны
<b>⛩ Евангелие</b>
найти евангелие — начать игру
мольба — получить набожность
евангелие — личная статистика
топ евангелий — рейтинг игроков
"""

async def send_command_list(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query is None:
        if update.effective_message:
            await update.effective_message.reply_text(  COMMAND_LIST_TEXT,  parse_mode=ParseMode.HTML, )
        return
    await query.answer()
    if not isinstance(query.message, Message):
        return
    try:
        if query.message.photo:
            await query.edit_message_caption( caption=COMMAND_LIST_TEXT,  parse_mode=ParseMode.HTML, reply_markup=None, )
        else:
            await safe_edit_message_text(query, COMMAND_LIST_TEXT)
    except BadRequest as exc:
        error = str(exc).lower()
        if ( "message is not modified" in error or "message to edit not found" in error):
            return
        raise

def exchange_laviska_spins(user_id: int, spins_to_buy: int):
    conn = None

    try:
        if spins_to_buy not in (1, 5):
            raise ValueError("Некорректное количество жетонов")

        total_cost = SPIN_COST * spins_to_buy
        conn = get_db_connection()

        with conn.cursor(cursor_factory=DictCursor) as cursor:
            cursor.execute( "SELECT data FROM laviska_users WHERE user_id = %s FOR UPDATE",   (user_id,),)
            row = cursor.fetchone()
            if not row:
                conn.rollback()
                return "not_found", None
            user_data = row["data"]
            if not isinstance(user_data, dict):
                raise ValueError("Некорректные данные профиля Love is")
            crystals = int(user_data.get("crystals") or 0)
            spins = int(user_data.get("spins") or 0)
            if crystals < 0 or spins < 0:
                raise ValueError("Баланс не может быть отрицательным")
            if crystals < total_cost:
                conn.rollback()
                return "not_enough", {  "crystals": crystals, "cost": total_cost,}
            user_data["crystals"] = crystals - total_cost
            user_data["spins"] = spins + spins_to_buy
            cursor.execute( """
                UPDATE laviska_users
                SET data = %s, updated_at = NOW()
                WHERE user_id = %s """,
                (json.dumps(user_data, ensure_ascii=False), user_id),)
        conn.commit()
        return "success", {
            "crystals": user_data["crystals"],
            "spins": user_data["spins"],}
    except Exception:
        if conn:
            conn.rollback()
        logger.exception("Ошибка обмена жетонов Love is для user_id=%s", user_id)
        return "error", None
    finally:
        if conn:
            conn.close()

async def unified_button_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    data = query.data
    current_user_id = query.from_user.id
    current_user_first_name = query.from_user.first_name
    current_user_username = query.from_user.username
    if data and data.startswith("admin_free_"):
        if current_user_id != ADMIN_ID:
            await query.answer("❌ Эта функция доступна только Создателю бота!", show_alert=True)
            return
        payload = data.replace("admin_free_", "")
        user = await asyncio.to_thread(get_moba_user, current_user_id)
        if payload.startswith("diamonds_"):
            try:
                amount = int(payload.split("_")[1])
                user["diamonds"] += amount
                await asyncio.to_thread(save_moba_user, user)

                await query.edit_message_text(
                    f"🎁 <b>Успешно зачислено!</b>\n\n"
                    f"Вы получили <b>{amount} <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> </b> за 0 ⭐️ (Привилегия Создателя).\n"
                    f"Ваш баланс: <b>{user['diamonds']} <tg-emoji emoji-id='5267077867220547369'>🔥</tg-emoji> </b>",
                    reply_markup=InlineKeyboardMarkup(  [[InlineKeyboardButton("< Назад", callback_data="back_to_shop")]]), parse_mode=ParseMode.HTML )
            except Exception as e:
                await query.answer("Ошибка начисления", show_alert=True)
                
        elif payload.startswith("coins_"):
            try:
                amount = int(payload.split("_")[1])
                user["coins"] += amount
                await asyncio.to_thread(save_moba_user, user)

                await query.edit_message_text(
                    f"🎁 <b>Успешно зачислено!</b>\n\n"
                    f"Вы получили <b>{amount} <tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  БО</b> за 0 ⭐️ (Привилегия Создателя).\n"
                    f"Ваш баланс: <b>{user['coins']} БО</b>",
                    reply_markup=InlineKeyboardMarkup( [[InlineKeyboardButton("< Назад", callback_data="back_to_shop")]]),    parse_mode=ParseMode.HTML )
            except Exception as e:
                await query.answer("Ошибка начисления", show_alert=True)

        elif payload == "premium_30":
            current_time_utc = datetime.now(timezone.utc)
            if user.get("premium_until") and user["premium_until"] > current_time_utc:
                user["premium_until"] += timedelta(days=30)
            else:
                user["premium_until"] = current_time_utc + timedelta(days=30)
            await asyncio.to_thread(save_moba_user, user)
            await query.edit_message_text( "🚀 <b>Premium активирован бесплатно!</b>\n\n"
                "Срок вашего Premium статуса успешно продлен на 30 дней за 0 ⭐️.",
                reply_markup=InlineKeyboardMarkup( [[InlineKeyboardButton("🛍 В магазин", callback_data="back_to_shop")]]), parse_mode=ParseMode.HTML)
        return
    await asyncio.to_thread(update_gospel_game_user_cached_data, current_user_id, current_user_first_name,current_user_username)
    if data and (data.startswith("buy_shop_") or data.startswith("do_buy_") or data == "back_to_shop" or data.startswith(
        "buy_pack_") or data.endswith("_item") or data == "shop_packs"):
        await query.answer()
        return
    elif data == "show_commands":
        return await send_command_list(update, context)
    if data == "back_to_moba_profile":
        return
    elif data == "show_love_is_menu":
        await show_love_is_menu(query, context)
    elif data == "back_to_main_collection":
        await edit_to_love_is_menu(query, context)
    elif data == "show_collection":
        user_data_laviska = await asyncio.to_thread(get_user_data, current_user_id, current_user_username)
        owned_card_ids = sorted([int(cid) for cid in user_data_laviska["cards"].keys()])
        if not owned_card_ids:
            await edit_to_love_is_menu(query, context)
            return
        user_data_laviska["current_collection_view_index"] = 0
        await asyncio.to_thread(update_user_data, current_user_id, user_data_laviska)
        await send_collection_card(query, user_data_laviska, owned_card_ids[0])
    elif data.startswith("view_card_"):
        parts = data.split("_")
        card_to_view_id = int(parts[2])
        user_data = await asyncio.to_thread(get_user_data, current_user_id, current_user_username)
        owned_card_ids = sorted([int(cid) for cid in user_data["cards"].keys()])
        if not owned_card_ids:
            await edit_to_love_is_menu(query, context)
            return
        current_index = owned_card_ids.index(card_to_view_id)
        user_data["current_collection_view_index"] = current_index
        await asyncio.to_thread(update_user_data, current_user_id, user_data)
        await send_collection_card(query, user_data, card_to_view_id)

    elif data.startswith("nav_card_"):
        direction = data.split("_")[2]

        user_data = await asyncio.to_thread(get_user_data, current_user_id, current_user_username)
        owned_card_ids = sorted([int(cid) for cid in user_data["cards"].keys()])
        if not owned_card_ids:
            await edit_to_love_is_menu(query, context)
            return

        current_index = user_data.get("current_collection_view_index", 0)

        if direction == "next":
            next_index = (current_index + 1) % len(owned_card_ids)
        elif direction == "prev":
            next_index = (current_index - 1 + len(owned_card_ids)) % len(owned_card_ids)
        else:
            return

        user_data["current_collection_view_index"] = next_index
        await asyncio.to_thread(update_user_data, current_user_id, user_data)
        await send_collection_card(query, user_data, owned_card_ids[next_index])

    elif data == "show_achievements":
        user_data = await asyncio.to_thread(get_user_data, current_user_id, current_user_username)
        unique_count = len(user_data.get("cards", {}))
        achieved_ids = set(user_data.get("achievements", []))

        achievement_blocks = []
        for ach in ACHIEVEMENTS:
            raw_name = ach.get("name", "")
            if "\n" in raw_name:
                title, desc = raw_name.split("\n", 1)
            else:
                title, desc = raw_name, ""

            title = title.strip()
            desc = desc.strip()

            if ach["id"] in achieved_ids:
                clean_desc = desc.replace("Собрал ", "Собрано ").replace("Собрать ", "Собрано ")
                block = f"🌙  ▎ <b>{title}</b>\n<blockquote>{clean_desc}</blockquote>"
            else:
                clean_desc = desc.replace("Собрал ", "Собрать ").replace("Собрано ", "Собрать ")
                block = f"🃏  ▎ <b>{title}</b>\n<blockquote>{clean_desc} — {unique_count}/{ach['threshold']}</blockquote>"
            achievement_blocks.append(block)

        final_text = ("🏆 <b>Доступные достижения:</b>\n\n"
                + "\n\n".join(achievement_blocks)
                + "\n\n✨ Так держать! Не останавливайся! Кто знает, может в будущем это пригодится…")

        reply_markup = InlineKeyboardMarkup([
            [InlineKeyboardButton("< Назад", callback_data="back_to_main_collection")]])

        if query.message and query.message.photo:
            try:
                await query.message.delete()
            except Exception:
                pass

            new_msg = await context.bot.send_message(  chat_id=query.message.chat_id,  message_thread_id=getattr(query.message, "message_thread_id", None),    text=final_text, reply_markup=reply_markup,arse_mode=ParseMode.HTML,)
            NOTEBOOK_MENU_OWNERSHIP[(new_msg.chat_id, new_msg.message_id)] = current_user_id
        else:
            await query.edit_message_text(  text=final_text,   reply_markup=reply_markup, parse_mode=ParseMode.HTML,)
            if query.message:
                NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = current_user_id

    elif data == "buy_spins":
        user_data = await asyncio.to_thread( get_user_data,  current_user_id, current_user_username,)

        if not user_data:
            await query.answer(   "Не удалось загрузить данные профиля.", show_alert=True,)
            return

        await query.answer()

        crystals = user_data.get("crystals", 0) or 0
        spins = user_data.get("spins", 0) or 0

        message_text = ("<b>🧧 Обмен на жетоны</b><br>"
            f"<blockquote>В наличии: {crystals} 🧩 фрагментов<br>"
            f"Ваши жетоны: {spins} 🧧</blockquote>")

        keyboard_rows = [[nlineKeyboardButton(
                    f"🧧 1 жетон [{SPIN_COST} 🧩]",
                    callback_data="exchange_crystals_for_spin",),
                InlineKeyboardButton(
                    f"🧧 5 жетонов [{SPIN_COST * 5} 🧩]",
                    callback_data="exchange_crystals_for_5_spins",),],
            [InlineKeyboardButton(
                    "< Назад",
                    callback_data="back_to_main_collection", )],]

        buttons_html = inline_rows_to_rich_html(keyboard_rows)
        rich_html = f"{message_text}{buttons_html}"
        chat_id = query.message.chat_id
        message_id = query.message.message_id
        thread_id = getattr(query.message, "message_thread_id", None)

        if query.message.photo:
            try:
                sent = await send_rich_message(
                    bot_token=context.bot.token,
                    chat_id=chat_id,
                    html_content=rich_html,
                    message_thread_id=thread_id,)
            except Exception:
                logger.exception("Не удалось отправить меню обмена жетонов")
                return

            if sent and sent.get("message_id"):
                NOTEBOOK_MENU_OWNERSHIP[(chat_id, sent["message_id"])] = current_user_id
                try:
                    await query.message.delete()
                except Exception:
                    logger.exception("Не удалось удалить старое сообщение меню жетонов")
        else:
            try:
                result = await edit_rich_message( bot_token=context.bot.token,  chat_id=chat_id, message_id=message_id, html_content=rich_html, )
            except Exception:
                logger.exception("Не удалось обновить меню обмена жетонов")
                return
            if result is not None and result is not False:
                NOTEBOOK_MENU_OWNERSHIP[(chat_id, message_id)] = current_user_id


    elif data in ("exchange_crystals_for_spin", "exchange_crystals_for_5_spins"):
        if not query.message:
            await query.answer("Сообщение недоступно.", show_alert=True)
            return
        chat_id = query.message.chat_id
        message_id = query.message.message_id
        owner_id = NOTEBOOK_MENU_OWNERSHIP.get((chat_id, message_id))
        if owner_id is not None and owner_id != current_user_id:
            await query.answer("Это меню другого игрока.", show_alert=True)
            return
        spins_to_buy = 5 if data == "exchange_crystals_for_5_spins" else 1
        status, result = await asyncio.to_thread( exchange_laviska_spins,  current_user_id,spins_to_buy,)
        if status == "not_found":
            await query.answer("Не удалось найти профиль Love is.",show_alert=True,)
            return

        if status == "not_enough":
            await query.answer( f"❌ Недостаточно фрагментов!\n"
                f"Нужно: {result['cost']} 🧩 "
                f"(у вас: {result['crystals']} 🧩)", show_alert=True,)
            return

        if status != "success":
            await query.answer("Не удалось выполнить обмен. Попробуй позже.", show_alert=True,)
            return

        await query.answer(f"✅ Куплено жетонов: {spins_to_buy}!",)
        keyboard_rows = [ [InlineKeyboardButton(f"🧧 1 жетон [{SPIN_COST} 🧩]", callback_data="exchange_crystals_for_spin",)],
            [InlineKeyboardButton( f"🧧 5 жетонов [{SPIN_COST * 5} 🧩]",callback_data="exchange_crystals_for_5_spins",)],
            [InlineKeyboardButton( "< Назад", callback_data="back_to_main_collection",)],]
        spins_word = "жетон" if spins_to_buy == 1 else "жетонов"
        message_text = ( f"🧧 <b>Вы успешно купили {spins_to_buy} {spins_word}!</b>"
            f"<blockquote>Теперь у вас {result['spins']} жетонов "
            f"и {result['crystals']} фрагментов!</blockquote>")
        rich_html = message_text + inline_rows_to_rich_html(keyboard_rows)
        try:
            if query.message.photo:
                sent = await send_rich_message( bot_token=context.bot.token,  chat_id=chat_id, message_thread_id=query.message.message_thread_id, html_content=rich_html,)
                if sent and sent.get("message_id"):
                    NOTEBOOK_MENU_OWNERSHIP[(chat_id, sent["message_id"]) ] = current_user_id
                    try:
                        await query.message.delete()
                    except Exception:
                        logger.exception("Не удалось удалить старое сообщение обмена")
                else:
                    logger.warning( "Обмен выполнен, но новое меню не отправлено: user_id=%s",current_user_id,)
            else:
                edited = await edit_rich_message( bot_token=context.bot.token,   chat_id=chat_id,  message_id=message_id, html_content=rich_html,)

                if edited is not None and edited is not False:
                    NOTEBOOK_MENU_OWNERSHIP[ (chat_id, message_id) ] = current_user_id
                else:
                    logger.warning("Обмен выполнен, но меню не обновлено: user_id=%s", current_user_id,)

        except Exception:
            logger.exception("Обмен выполнен, но возникла ошибка обновления меню: user_id=%s", current_user_id,)

    elif data == 'send_papa':
        try:
            await query.message.reply_text('Добро пожаловать в мир "Евангелия" — интерактивной игры бота ISSUE! 🪐\n\n'
                '▎Что вас ждет в "Евангелии"? \n\n'
                '1. ⛩️ Хождение на службу — Молитвы...\n\n'
                '📜 «Найти Евангелие» — кто знает, может так у вас получится…🤫', parse_mode=ParseMode.HTML)
        except Exception as e:
            logger.error(f"Ошибка 'send_papa': {e}")

    elif data.startswith('gospel_top_'):
        await query.answer()
        parts = data.split('_')
        view = parts[2]
        scope = parts[4]
        page = int(parts[6]) if len(parts) > 6 else 1
        if scope == 'chat':
            target_chat_id = query.message.chat.id if query.message.chat.type in ['group', 'supergroup'] else GROUP_CHAT_ID
        else:
            target_chat_id = 0
        message_text, reply_markup = await _get_leaderboard_message(context, target_chat_id, view, scope, page)
        try:
            await query.edit_message_text(message_text, reply_markup=reply_markup, parse_mode=ParseMode.HTML)
        except Exception as e:
            logger.error(f"Leaderboard error: {e}")


async def _format_moba_top_section(context, rows: List[dict], category_label: str, position_message: str):
    lines = []
    for idx, row in enumerate(rows, start=1):
        uid = row.get('user_id')
        nickname = html.escape(row.get('nickname') or str(row.get('user_id')))
        val = row.get('val', 0)
        moon_emoji = ""
        if uid and CHAT_ISSUE_USERNAME:
            is_in_issue_chat = await get_user_chat_membership_status(uid, CHAT_ISSUE_USERNAME, context)
            if is_in_issue_chat:
                moon_emoji = " 🌙"
        lines.append(f"<code>{idx}.</code> <b>{nickname}</b>{moon_emoji} — <b>{val}</b>")
    body = "\n".join(lines) if lines else "<i>Данные отсутствуют</i>"
    return f"🏆 <b>{category_label}</b>\n\n{body}\n\n{position_message}"


async def send_moba_top_data(update: Update, context: ContextTypes.DEFAULT_TYPE,top_sections_data: Dict[str, Tuple[List[dict], str, str]],additional_buttons: List[List[InlineKeyboardButton]] = None, current_scope: str = "chat"):
    message_parts = []
    keyboard_rows = []
    for category_token, (rows, label, pos_message) in top_sections_data.items():
        message_parts.append(await _format_moba_top_section(context, rows, label, pos_message))
    full_message_text = "\n\n".join(message_parts)
    if "reg_leaderboard" in top_sections_data:
        keyboard_rows.append( [InlineKeyboardButton("📈 Топ по регнуть", callback_data="moba_top_reg_leaderboard_page_1")])
    if len(top_sections_data) > 1:
        cat_buttons = []
        if "cards" in top_sections_data and "points" in top_sections_data:
            cat_buttons.append(InlineKeyboardButton("🃏 Карты", callback_data="moba_top_chat_page_1"))
            cat_buttons.append(InlineKeyboardButton("<tg-emoji emoji-id='5266998105382895459'>🔥</tg-emoji>  Очки", callback_data="moba_top_points_chat_page_1"))
            keyboard_rows.append(cat_buttons)
        if "season_stars" in top_sections_data and "all_stars" in top_sections_data:
            cat_buttons = []
            cat_buttons.append(InlineKeyboardButton("🌟 Сезон", callback_data="moba_top_season_page_1"))
            cat_buttons.append(InlineKeyboardButton("🌍 Все время", callback_data="moba_top_all_page_1"))
            keyboard_rows.append(cat_buttons)

    keyboard_rows.append([InlineKeyboardButton("< Назад", callback_data="top_main")])
    if additional_buttons:
        keyboard_rows.extend(additional_buttons)
    reply_markup = InlineKeyboardMarkup(keyboard_rows)
    if update.callback_query:
        await update.callback_query.edit_message_text(full_message_text, reply_markup=reply_markup, parse_mode=ParseMode.HTML)
    else:
        await update.message.reply_text(full_message_text, reply_markup=reply_markup, parse_mode=ParseMode.HTML)

async def _get_moba_top_data_for_message(context, chat_id: int, scope: str, category: str, page: int = 1) -> Tuple[List[dict], str, str]:
    per_page = 10  # Топ-10
    offset = (page - 1) * per_page
    db_category = ""
    label = ""
    if category == "cards":
        db_category = "cards"
        label = "Топ по картам"
    elif category == "points":
        db_category = "points"
        label = "Топ по очкам"
    elif category == "season_stars":
        db_category = "stars_season"
        label = "Топ ранга (Сезон)"
    elif category == "all_stars":
        db_category = "stars_all"
        label = "Топ ранга (Все время)"
    elif category == "reg_leaderboard":
        pass
    else:
        db_category = "cards"
        label = "Топ по картам"
    if db_category:
        rows = await asyncio.to_thread(get_moba_leaderboard_paged, db_category, per_page, offset)
        position_message = "Вы на {rank} месте."
        return rows, label, position_message
    return [], "", ""



async def moba_top_switch_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    data = query.data
    if not data.startswith("moba_top_switch_"):
        return
    await query.answer()
    parts = data.split("_")
    section = parts[3]  # reg или cards
    is_global = parts[4] == "glob"
    await render_moba_top(update, context, is_global=is_global, section="cards" if section == "cards" else "reg")


async def handle_reg_leaderboard_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    user_id = query.from_user.id
    chat_id = query.message.chat_id if query.message and query.message.chat else GROUP_CHAT_ID 
    season_stars_data = await _get_moba_top_data_for_message(context, chat_id, "chat", "season_stars")
    all_stars_data = await _get_moba_top_data_for_message(context, chat_id, "chat", "all_stars")
    sections_to_display = { "season_stars": season_stars_data, "all_stars": all_stars_data}
    additional_buttons = [[InlineKeyboardButton("< Назад", callback_data="moba_top_chat_page_1")]]
    await send_moba_top_data(update, context, sections_to_display, additional_buttons=additional_buttons, current_scope="chat")


async def all_season_info_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    try:
        await query.answer()
    except Exception:
        pass
    user_id = query.from_user.id
    try:
        user = await asyncio.to_thread(get_moba_user, user_id)
        conn = get_db_connection()
        try:
            cursor = conn.cursor(cursor_factory=DictCursor)
            cursor.execute(""" SELECT season_id, total_games, wins, final_rank
                FROM moba_season_history
                WHERE user_id = %s
                ORDER BY id DESC """, (user_id,))
            history = cursor.fetchall()
        finally:
            conn.close()
        total_games = int(user.get("reg_total") or 0)
        total_wins = int(user.get("reg_success") or 0)
        winrate = total_wins / total_games * 100 if total_games else 0
        text = ( "📊 <b>Вся информация</b>\n\n"
            "📈 <b>За всё время:</b>\n"
            f"• Игр: {total_games}\n"
            f"• Побед: {total_wins}\n"
            f"• Winrate: {winrate:.1f}%\n\n"
            "📜 <b>История сезонов:</b>\n")

        if history:
            for row in history:
                games = int(row["total_games"] or 0)
                wins = int(row["wins"] or 0)
                wr = wins / games * 100 if games else 0
                text += ( f"• {row['season_id']}: "
                    f"{games} игр, побед {wins}, "
                    f"Winrate {wr:.1f}%, "
                    f"Ранг: {row['final_rank'] or '—'}\n")
        else:
            text += "История прошлых сезонов пока пуста.\n"
        keyboard = InlineKeyboardMarkup([  [InlineKeyboardButton(  "< Назад в профиль",  callback_data="back_to_moba_profile")]])
        if query.message and query.message.photo:
            await query.message.delete()
            new_message = await context.bot.send_message(  chat_id=query.message.chat_id,  text=text,  reply_markup=keyboard, parse_mode=ParseMode.HTML)
        else:
            new_message = await query.edit_message_text(   text=text,  reply_markup=keyboard,parse_mode=ParseMode.HTML)
        NOTEBOOK_MENU_OWNERSHIP[(new_message.chat_id, new_message.message_id)] = user_id
    except Exception as e:
        logger.exception("Ошибка кнопки all_season_info")
        try:
            await context.bot.send_message(   chat_id=query.message.chat_id,  text=f"❌ Ошибка открытия статистики:\n<code>{html.escape(str(e))}</code>",  parse_mode=ParseMode.HTML  )
        except Exception:
            pass


async def error_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    logger.error(f'Update "{update}" вызвал ошибку "{context.error}"', exc_info=True)
    if update and update.effective_message:
        try:
            await update.effective_message.reply_text( "Упс, произошла ошибка. Возможно бот сейчас на тех обслуживании, если проблема не устраняется спустя время сообщи об этом админу чата",
                parse_mode=ParseMode.HTML)
        except Exception as e:
            logger.error(f"Не удалось отправить сообщение об ошибке пользователю: {e}", exc_info=True)


def main():
    init_db()
    ensure_broadcast_tables()
    init_card_universe_table()
    application = ApplicationBuilder().token(TOKEN).build()
    application.add_handler(CommandHandler("gameworld", start_gameworld_round))
    application.add_handler( CommandHandler("emojiid", get_custom_emoji_id) )
    application.add_handler(CommandHandler("gameworldsetting", gameworld_settings_command))
    application.add_handler(CommandHandler("sendd", send_broadcast_command))
    application.add_handler(CommandHandler("offsendd", stop_broadcast_command))
    application.add_handler(CommandHandler("delbroadcast", delete_broadcast_command))
    application.add_handler(MessageHandler(filters.ALL & ~filters.COMMAND, collect_broadcast_message), group=-1)
    application.add_handler(CommandHandler("start", unified_start_command))
    application.add_handler(CommandHandler("name", set_name))
    application.add_handler(CommandHandler("shop", shop))
    application.add_handler(CommandHandler("premium", premium_info))
    application.add_handler(CommandHandler("reset_all_cards", reset_all_cards_command))
    application.add_handler(CommandHandler("account", profile))
    application.add_handler(CommandHandler("top", moba_top_command))
    application.add_handler(CommandHandler("reset_season", manual_reset_season_command))
    application.add_handler(CommandHandler("grant_prem", grant_premium_command))
    application.add_handler(CommandHandler("refundstars", refund_stars_command))
    application.add_handler(CommandHandler("registerstar", register_star_payment_command))
    application.add_handler(CommandHandler("stopgameworld", stop_gameworld_round))
    application.add_handler(CommandHandler("gameworldsetting", gameworld_settings_command))
    application.add_handler(CommandHandler("poll_close", poll_close_command))
    application.add_handler(CommandHandler("guesshero", start_hero_guess))
    application.add_handler(CommandHandler("pausehero", pause_hero_guess))
    application.add_handler(CommandHandler("resumehero", resume_hero_guess))
    application.add_handler(CommandHandler("stophero", stop_hero_guess))
    application.add_handler(CommandHandler("masterstvo", masterstvo_command))
    application.add_handler(CommandHandler("poll_setup", poll_setup_command))
    application.add_handler(CommandHandler("poll_start_voting", poll_open_voting_command))
    application.add_handler(CommandHandler("poll_results", poll_results_command))
    application.add_handler(CommandHandler("poll_close_reg", poll_close_reg_command))
    application.add_handler(CommandHandler("rules", rules_command_handler))
    application.add_handler(CommandHandler("staff", staff_command_handler))


    if application.job_queue is None:
        raise RuntimeError("JobQueue недоступен. Установи python-telegram-bot[job-queue]")
    application.job_queue.run_once(check_season_reset, when=5, name="season_reset_startup")
    application.job_queue.run_repeating(check_season_reset, interval=3600, first=3600, name="season_reset_hourly")
    application.add_handler(CallbackQueryHandler(handle_universe_callback, pattern=r"^univ:"))
    application.add_handler(CallbackQueryHandler(poll_callback_handler, pattern=r"^(poll_|v_)"))
    application.add_handler(CallbackQueryHandler(gameworld_settings_callback, pattern=r"^gw_(toggle|lock)_"))
    application.add_handler(CallbackQueryHandler(hero_up_callback, pattern=r"^hup_(yes|no):"))
    application.add_handler(CallbackQueryHandler(masterstvo_page_callback, pattern=r"^mast_p:"))
    application.add_handler(CallbackQueryHandler(gameworld_settings_callback,pattern=r"^gw_(toggle|lock)_",))
    application.add_handler(CallbackQueryHandler(set_name_confirm_callback, pattern=r"^nick_confirm_(yes|no):\d+$"))
    application.add_handler(CallbackQueryHandler(handle_all_season_info, pattern=r"^all_season_info$"))
    application.add_handler(CallbackQueryHandler(show_love_is_menu, pattern="^show_love_is_menu$"))
    application.add_handler(CallbackQueryHandler(delete_message_callback, pattern="^delete_message$"))
    application.add_handler(CallbackQueryHandler(profile, pattern="^back_to_moba_profile$"))
    application.add_handler(CallbackQueryHandler(edit_to_love_is_menu, pattern="^back_to_main_collection$"))
    application.add_handler(CallbackQueryHandler(send_command_list, pattern="^show_commands$"))
    application.add_handler(CallbackQueryHandler(handle_bag, pattern="^bag$"))
    application.add_handler(CallbackQueryHandler(handle_moba_collections, pattern=r"^moba_collections"))
    application.add_handler(CallbackQueryHandler(handle_moba_collections, pattern="^moba_show_collections$"))
    application.add_handler(CallbackQueryHandler(shop_callback_handler, pattern="^(buy_shop_|do_buy_|back_to_shop|booster_item|luck_item|protect_item|diamond_item|coins_item|shop_packs|confirm_buy_|buy_pack_|confirm_pack_|do_buy_pack_)"))
    application.add_handler(CallbackQueryHandler(moba_top_callback, pattern=r"^moba_top_"))
    application.add_handler(CallbackQueryHandler(moba_top_callback_handler, pattern=r"^mobatop_"))
    application.add_handler(CallbackQueryHandler(top_category_callback, pattern=r"^top_category_"))
    application.add_handler(CallbackQueryHandler(handle_moba_my_cards, pattern="^moba_my_cards$"))
    application.add_handler(CallbackQueryHandler(handle_cards_col_moba, pattern="^cards_col_moba$"))
    application.add_handler(CallbackQueryHandler(handle_cards_col_loveis, pattern=r"^cards_col_loveis(?:_\d+)?(?:_from_(?:notebook|cards))?$"))
    application.add_handler(CallbackQueryHandler(moba_show_cards_all, pattern="^moba_show_cards_all_"))
    application.add_handler(CallbackQueryHandler(moba_view_collection_cards, pattern="^moba_view_col_"))
    application.add_handler(CallbackQueryHandler(send_collection_card, pattern="^view_card_"))
    application.add_handler(CallbackQueryHandler(moba_show_cards_by_rarity, pattern="^moba_show_cards_rarity_"))
    application.add_handler(CallbackQueryHandler(handle_cards_favorites, pattern=r"^cards_favorites_\d+$"))
    application.add_handler(CallbackQueryHandler(toggle_favorite_callback, pattern=r"^fav_t:(moba|love):\d+$"))
    application.add_handler(ChatMemberHandler(on_bot_added_to_chat, ChatMemberHandler.MY_CHAT_MEMBER))
    application.add_handler(CallbackQueryHandler(set_server_confirm_callback, pattern=r"^server_confirm_(yes|no):\d+$"))
    application.add_handler(CallbackQueryHandler(confirm_id_callback, pattern=r"^confirm_add_id(?::\d+)?$"))
    application.add_handler(CallbackQueryHandler(cancel_id_callback, pattern=r"^cancel_add_id(?::\d+)?$"))
    application.add_handler(CallbackQueryHandler(unified_button_callback_handler, pattern=r"^(nav_card_|show_achievements|buy_spins|exchange_crystals_for_|send_papa|gospel_top_|ignore_page_num)")) 
    application.add_handler(CallbackQueryHandler(admin_broadcast_callback, pattern=r"^ebc:"))
    if application.job_queue:  application.job_queue.run_repeating(   scheduled_broadcast_tick,  interval=30,  first=15, name="admin_scheduled_broadcasts",  )
    application.add_handler(MessageHandler( filters.UpdateType.MESSAGE & filters.ChatType.GROUPS,enforce_bot_stop_and_cache, ), group=-10,)
    application.add_handler(MessageHandler(filters.Regex(r"(?i)^мой\s+ник(?:\s+.+)?$"), ask_set_name_confirm))
    application.add_handler(MessageHandler(filters.Regex(r"(?i)^мой\s+серв(?:ер)?(?:\s+(.+))?$"), ask_set_server_confirm))
    application.add_handler(MessageHandler(filters.FORWARDED, debug_forwarded_message), group=-2)
    application.add_handler(MessageHandler(filters.Regex(r"(?i)^аккаунт$"), profile))
    application.add_handler(MessageHandler(filters.SuccessfulPayment(), successful_payment_callback))
    application.add_handler(MessageHandler(filters.Regex(re.compile(r"(?i)^моба топ( вся)?$")), handle_moba_top_message))
    application.add_handler(MessageHandler(filters.Regex(r"(?i)^регнуть$"), regnut_handler))
    application.add_handler(MessageHandler(filters.Regex(r"(?i)^моба$"), mobba_handler))
    application.add_handler(MessageHandler(filters.Regex(r"^[0-9]{1,10} \([0-9]{1,6}\)\Z"), id_detection_handler))
    application.add_handler(MessageHandler(filters.Regex(re.compile(r"^(мои карты)$", re.IGNORECASE)), handle_moba_my_cards))
    application.add_handler(MessageHandler( filters.UpdateType.MESSAGE & filters.TEXT & ~filters.COMMAND,  unified_text_message_handler,  ) )
    application.add_handler( ChatMemberHandler(handle_chat_member_welcome, ChatMemberHandler.CHAT_MEMBER))
    application.add_handler(ChatMemberHandler(track_bot_chat_membership, ChatMemberHandler.MY_CHAT_MEMBER))
    application.add_handler(CallbackQueryHandler(settings_callback_handler, pattern=r"^st:"))
    application.add_handler(MessageHandler(filters.UpdateType.MESSAGE & filters.StatusUpdate.NEW_CHAT_MEMBERS, send_welcome_on_join, ), group=-5, )
    application.add_handler( MessageHandler(filters.UpdateType.MESSAGE & filters.ChatType.PRIVATE  & (filters.PHOTO | filters.VIDEO | filters.ANIMATION | filters.Document.ALL),   handle_settings_input_media, ), group=-5, )
    application.add_handler(PreCheckoutQueryHandler(precheckout_callback))
    application.add_handler(CallbackQueryHandler(unified_button_callback_handler))
    application.add_error_handler(error_handler)
    application.run_polling(drop_pending_updates=True,allowed_updates=Update.ALL_TYPES)
if __name__ == "__main__":
    main()
