import io, asyncio
import json
import logging
import os
from telegram.ext import (
    Application, ApplicationBuilder, CallbackContext, CommandHandler,
    ContextTypes, filters, MessageHandler, CallbackQueryHandler,
    PreCheckoutQueryHandler, ChatMemberHandler
)

import random
from psycopg2 import Error
from time import monotonic
import re
import time
import html
import httpx
import psycopg2
from dateutil import parser as date_parser
from telegram.ext import Application, ApplicationBuilder, CallbackContext, CommandHandler, ContextTypes, filters, \
    MessageHandler, CallbackQueryHandler, PreCheckoutQueryHandler
from telegram import Update, User, InlineKeyboardButton, InlineKeyboardMarkup, InputMediaPhoto, ChatPermissions, \
    Message, LabeledPrice, CallbackQuery
from telegram.constants import ChatAction, ParseMode
from datetime import datetime, timezone, timedelta
from collections import defaultdict, OrderedDict
from typing import Optional, Tuple, List, Dict
from telegram.helpers import mention_html
from psycopg2.extras import DictCursor
from telegram.error import BadRequest
from functools import wraps, partial
from dotenv import load_dotenv
from telegram.constants import ParseMode
from telegram.error import BadRequest, Forbidden, RetryAfter, TelegramError
from telegram.ext import CommandHandler, ContextTypes
from psycopg2.extras import DictCursor
from io import BytesIO
from PIL import Image, ImageDraw, ImageFont, ImageOps

# Ограничение параллельных отправок рассылки
BROADCAST_CONCURRENCY = 3
_CALLBACK_LAST_TS: Dict[Tuple[int, str], float] = {}
DEBOUNCE_SECONDS = 2
load_dotenv()
DEFAULT_PROFILE_IMAGE = os.path.join(".", "default_avatar.jpg")

NOTIFY_LOG_CHAT_ID = -1004298652006
NOTIFY_LOG_THREAD_ID = 1157

async def on_bot_added_to_chat(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Срабатывает при добавлении бота в группу: отправляет приветствие и отчёт администратору."""
    result = update.my_chat_member
    if not result:
        return

    chat = result.chat
    old_status = result.old_chat_member.status
    new_status = result.new_chat_member.status

    if chat.type not in ("group", "supergroup"):
        return

    # Срабатывает только когда бота именно добавили в чат
    if old_status not in ("left", "kicked") or new_status not in ("member", "administrator"):
        return

    chat_title = html.escape(chat.title or "чат")
    chat_id = chat.id
    added_by = result.from_user

    # 1. Пытаемся получить или создать ссылку на чат
    chat_link = None
    if chat.username:
        chat_link = f"https://t.me/{chat.username}"
    else:
        try:
            # Для приватных групп требуется право приглашать пользователей
            chat_link = await context.bot.export_chat_invite_link(chat_id)
        except Exception:
            chat_link = "<i>Не удалось получить (у бота нет прав администратора)</i>"

    # Формируем информацию о том, кто добавил бота
    if added_by:
        user_name = html.escape(added_by.full_name or added_by.first_name or "Пользователь")
        user_tag = f"@{added_by.username}" if added_by.username else f"ID: <code>{added_by.id}</code>"
        added_by_str = f"{user_name} ({user_tag})"
    else:
        added_by_str = "Неизвестно"

    # 2. Отправляем уведомление тебе в специальный чат логов
    admin_notify_text = (
        "📥 <b>Бот добавлен в новую группу!</b>\n\n"
        f"🏷 <b>Название:</b> <b>{chat_title}</b>\n"
        f"🆔 <b>ID чата:</b> <code>{chat_id}</code>\n"
        f"🔗 <b>Ссылка:</b> {chat_link}\n"
        f"👤 <b>Кто добавил:</b> {added_by_str}"
    )

    try:
        await context.bot.send_message(
    chat_id=NOTIFY_LOG_CHAT_ID,
    message_thread_id=NOTIFY_LOG_THREAD_ID,
    text=admin_notify_text,
    parse_mode=ParseMode.HTML,
    disable_web_page_preview=True,
)

    except Exception as e:
        logger.error("Не удалось отправить лог о добавлении бота в чат %s: %s", NOTIFY_LOG_CHAT_ID, e)

    # 3. Отправляем приветственное Rich-сообщение в сам чат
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
        "</tg-button-row>"
    )

    try:
        await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat_id,
            html_content=welcome_html,
        )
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
    """Отправляет Rich-сообщение, при необходимости — в тему форума."""
    url = f"https://api.telegram.org/bot{bot_token}/sendRichMessage"

    payload = {
        "chat_id": chat_id,
        "rich_message": {"html": html_content},
    }

    if reply_to_message_id is not None:
        payload["reply_parameters"] = {
            "message_id": reply_to_message_id,
        }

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
            chat_id,
        )
        return None

    except ValueError:
        logger.error(
            "sendRichMessage: Telegram вернул некорректный JSON, chat_id=%s",
            chat_id,
        )
        return None

    if not data.get("ok"):
        logger.error(
            "Ошибка sendRichMessage: код=%s, описание=%s, chat_id=%s",
            data.get("error_code"),
            data.get("description"),
            chat_id,
        )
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
            button_types,
        )





MIN_SERVER_LEN = 2
MAX_SERVER_LEN = 20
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
                (charge_id, user_id, payload, total_amount, currency),
            )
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
                (charge_id,),
            )
            row = cur.fetchone()
            return row
    finally:
        conn.close()










def _load_cyrillic_font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont:
    """Ищет шрифт с поддержкой кириллицы (в проекте или в системе Linux)."""
    candidates = [
        "assets/font_bold.ttf" if bold else "assets/font.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    ]
    for path in candidates:
        if os.path.exists(path):
            return ImageFont.truetype(path, size=size)
    return ImageFont.load_default()





import os
from io import BytesIO
from PIL import Image, ImageDraw, ImageFont, ImageOps, ImageFilter


def _get_font(size: int, bold: bool = True) -> ImageFont.FreeTypeFont:
    """Загружает шрифт Montserrat / DejaVu с поддержкой кириллицы."""
    candidates = [
        "assets/font_bold.ttf" if bold else "assets/font.ttf",
        "assets/font.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    ]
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
    """Генерирует карточку 1280x720 в стиле референса."""
    width, height = 1280, 720

    # 1. Загрузка фона (если картинка есть — берём её, иначе атмосферный арт-градиент)
    bg_path = "assets/profile_bg.jpg"
    if os.path.exists(bg_path):
        try:
            base = Image.open(bg_path).convert("RGBA")
            base = ImageOps.fit(base, (width, height), centering=(0.5, 0.5))
            # Затемнение для контраста текста
            darken = Image.new("RGBA", (width, height), (0, 0, 0, 85))
            base = Image.alpha_composite(base, darken)
        except Exception:
            base = Image.new("RGBA", (width, height), (22, 16, 28, 255))
    else:
        # Уютный глубокий фон с подсветкой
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

    # 2. Круглый аватар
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

    # Неоновое свечение вокруг аватара
    for offset, alpha in [(16, 25), (10, 45), (5, 75)]:
        draw.ellipse(
            [av_x - offset, av_y - offset, av_x + av_d + offset, av_y + av_d + offset],
            outline=(210, 190, 255, alpha),
            width=3,
        )

    base.paste(av_cropped, (av_x, av_y), mask)

    # Белая каёмка аватара
    draw.ellipse(
        [av_x, av_y, av_x + av_d, av_y + av_d],
        outline=(255, 255, 255, 240),
        width=4,
    )

    # 3. Никнейм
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

    # 4. Плашка UID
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
        width=2,
    )
    draw.text((nick_x + 24, badge_y + 10), uid_text, font=font_uid, fill=(255, 255, 255, 245))

    # 5. Нижняя стеклянная карточка
    c_x1, c_y1 = 60, 420
    c_x2, c_y2 = width - 60, 650

    draw.rounded_rectangle(
        [(c_x1, c_y1), (c_x2, c_y2)],
        radius=36,
        fill=(255, 255, 255, 38),
        outline=(255, 255, 255, 75),
        width=2,
    )

    col_w = (c_x2 - c_x1) / 3
    div1_x = c_x1 + col_w
    div2_x = c_x1 + col_w * 2

    # Разделители
    draw.line([(div1_x, c_y1 + 35), (div1_x, c_y2 - 35)], fill=(255, 255, 255, 80), width=2)
    draw.line([(div2_x, c_y1 + 35), (div2_x, c_y2 - 35)], fill=(255, 255, 255, 80), width=2)

    # 6. Значения: игры, winrate (ровно число без дробей), карты
    font_lbl = _get_font(36, bold=True)

    # Округляем винрейт до целого числа, например 62%
    winrate_display = f"{int(round(all_time_winrate))}%" if all_time_winrate > 0 else "0%"

    columns = [
        (str(all_time_games), "игры", c_x1, div1_x),
        (winrate_display, "winrate", div1_x, div2_x),
        (str(cards_count), "карты", div2_x, c_x2),
    ]

    for val_str, lbl_str, left_x, right_x in columns:
        center_x = (left_x + right_x) / 2

        # Подбираем размер шрифта под длину текста, чтобы не вылезало
        font_size = 76 if len(val_str) <= 4 else (62 if len(val_str) <= 6 else 48)
        val_font = _get_font(font_size, bold=True)

        v_bbox = val_font.getbbox(val_str)
        v_w = v_bbox[2] - v_bbox[0]
        # Центрируем значение
        y_offset = c_y1 + 40 + (76 - font_size) // 2
        draw.text((center_x - v_w / 2, y_offset), val_str, font=val_font, fill=(255, 255, 255, 255))

        # Центрируем подпись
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
    """Создаёт карточку блокнота Love is размером 1280×720."""
    width, height = 1280, 720

    # Фон находится в папке assets рядом с chat.py.
    bg_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "assets",
        "loveis_bg.jpg",
    )

    try:
        with Image.open(bg_path) as background:
            base = ImageOps.fit(
                background.convert("RGBA"),
                (width, height),
                centering=(0.5, 0.5),
            )

        # Немного затемняем фон, чтобы текст был заметнее.
        darken = Image.new("RGBA", (width, height), (0, 0, 0, 70))
        base = Image.alpha_composite(base, darken)

    except FileNotFoundError:
        # Временный фон, пока ты не загрузила картинку.
        base = Image.new("RGBA", (width, height), (48, 22, 45, 255))

    except Exception:
        logger.exception("Не удалось загрузить фон Love is: %s", bg_path)
        base = Image.new("RGBA", (width, height), (48, 22, 45, 255))

    overlay = Image.new("RGBA", (width, height), (0, 0, 0, 0))
    draw = ImageDraw.Draw(overlay)

    # Подбираем размер текста, чтобы он помещался по ширине.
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
            fill=fill,
        )

    # Аватар.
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

    # Розовые кольца и светлая обводка.
    for offset, alpha in [(16, 30), (10, 50), (5, 80)]:
        draw.ellipse(
            [
                av_x - offset,
                av_y - offset,
                av_x + av_d + offset,
                av_y + av_d + offset,
            ],
            outline=(255, 160, 225, alpha),
            width=3,
        )

    draw.ellipse(
        [av_x, av_y, av_x + av_d, av_y + av_d],
        outline=(255, 230, 250, 245),
        width=4,
    )

    # Ник справа от аватара.
    nick_x = 410
    nick_text, nick_font = fit_text(
        (nickname or "Игрок").strip(),
        max_width=790,
        start_size=72,
        min_size=30,
    )
    draw.text(
        (nick_x, 115),
        nick_text,
        font=nick_font,
        fill=(255, 255, 255, 255),
    )

    # Плашка UID.
    uid_text, uid_font = fit_text(
        f"UID {uid_str}",
        max_width=700,
        start_size=32,
        min_size=20,
    )
    uid_width = draw.textlength(uid_text, font=uid_font)
    badge_y = 215

    draw.rounded_rectangle(
        [nick_x, badge_y, nick_x + uid_width + 48, badge_y + 56],
        radius=28,
        fill=(255, 210, 245, 45),
        outline=(255, 200, 240, 150),
        width=2,
    )
    draw.text(
        (nick_x + 24, badge_y + 10),
        uid_text,
        font=uid_font,
        fill=(255, 255, 255, 245),
    )

    # Звание под аватаркой.
    title_text, title_font = fit_text(
        title or "Без звания",
        max_width=360,
        start_size=30,
        min_size=18,
    )
    centered_text(
        title_text,
        av_x + av_d / 2,
        355,
        title_font,
        (255, 205, 235, 255),
    )

    # Нижняя плашка.
    c_x1, c_y1 = 60, 420
    c_x2, c_y2 = width - 60, 650

    draw.rounded_rectangle(
        [c_x1, c_y1, c_x2, c_y2],
        radius=36,
        fill=(255, 220, 245, 42),
        outline=(255, 205, 240, 100),
        width=2,
    )

    col_width = (c_x2 - c_x1) / 3
    div1_x = c_x1 + col_width
    div2_x = c_x1 + col_width * 2

    for x in (div1_x, div2_x):
        draw.line(
            [(x, c_y1 + 35), (x, c_y2 - 35)],
            fill=(255, 230, 250, 120),
            width=2,
        )

    columns = [
        (f"🔖 {cards_count}/{total_cards}", "карты", c_x1, div1_x),
        (f"🧧 {spins}", "жетоны", div1_x, div2_x),
        (f"🧩 {crystals}", "фрагменты", div2_x, c_x2),
    ]


    label_font = _get_font(36, bold=True)

    for value, label, left_x, right_x in columns:
        center_x = (left_x + right_x) / 2

        value_text, value_font = fit_text(
            value,
            max_width=col_width - 35,
            start_size=72,
            min_size=24,
        )

        centered_text(
            value_text,
            center_x,
            c_y1 + 40,
            value_font,
            (255, 255, 255, 255),
        )
        centered_text(
            label,
            center_x,
            c_y1 + 130,
            label_font,
            (255, 245, 252, 235),
        )

    final_image = Image.alpha_composite(base, overlay).convert("RGB")

    output = BytesIO()
    final_image.save(output, format="JPEG", quality=95)
    output.seek(0)
    return output

def mark_star_payment_refunded(charge_id):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE star_payments
                SET refunded = TRUE, refunded_at = NOW()
                WHERE charge_id = %s AND refunded = FALSE
                """,
                (charge_id,),
            )
            updated = cur.rowcount == 1
        conn.commit()
        return updated
    finally:
        conn.close()


async def ask_set_server_confirm(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    """Спрашивает подтверждение добавления сервера с Rich-кнопками."""
    message = update.effective_message
    user = update.effective_user

    if not message or not message.text or not user:
        return

    user_id = user.id
    raw_text = message.text.strip()

    match = re.match(
        r"^мой\s+серв(?:ер)?(?:\s+(.+))?$",
        raw_text,
        flags=re.IGNORECASE,
    )
    new_server = match.group(1).strip() if match and match.group(1) else ""

    if not (MIN_SERVER_LEN <= len(new_server) <= MAX_SERVER_LEN):
        await message.reply_text(
            f"<b>📍 Укажи свой сервер</b>\n"
            f"<blockquote>Длина от {MIN_SERVER_LEN} до {MAX_SERVER_LEN} символов\n"
            "Пример: мой серв европа</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    user_data = await asyncio.to_thread(get_moba_user, user_id)
    if user_data is None:
        await message.reply_text(
            "Произошла ошибка: не удалось найти ваш профиль."
        )
        logger.error(
            "ask_set_server_confirm: профиль пользователя %s не найден",
            user_id,
        )
        return

    context.user_data["pending_server"] = new_server

    keyboard_rows = [
        [
            InlineKeyboardButton(
                "Добавить",
                callback_data=f"server_confirm_yes:{user_id}",
                api_kwargs={"style": "success"},
            ),
            InlineKeyboardButton(
                "Отмена",
                callback_data=f"server_confirm_no:{user_id}",
            ),
        ]
    ]

    safe_server = html.escape(new_server, quote=True)

    rich_html = (
        f"<b>📍 Добавить сервер «{safe_server}» в аккаунт?</b>"
        f"{inline_rows_to_rich_html(keyboard_rows)}"
    )

    try:
        sent = await send_rich_message(
            bot_token=context.bot.token,
            chat_id=message.chat_id,
            html_content=rich_html,
            reply_to_message_id=message.message_id,
            message_thread_id=getattr(message, "message_thread_id", None),
        )

        if sent and sent.get("message_id"):
            NOTEBOOK_MENU_OWNERSHIP[
                (message.chat_id, sent["message_id"])
            ] = user_id

            logger.info(
                "Rich-подтверждение сервера отправлено: user_id=%s, "
                "chat_id=%s, message_id=%s",
                user_id,
                message.chat_id,
                sent["message_id"],
            )
        else:
            logger.warning(
                "Rich-подтверждение сервера не отправлено: user_id=%s",
                user_id,
            )

    except Exception:
        logger.exception(
            "Ошибка отправки подтверждения сервера: user_id=%s",
            user_id,
        )



async def set_server_confirm_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обрабатывает нажатие Да / Нет при установке сервера (только для автора)."""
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
            parse_mode=ParseMode.HTML,
        )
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
        parse_mode=ParseMode.HTML,
    )
    logger.info(f"set_server_confirm_callback: Сервер пользователя {owner_id} изменен на '{new_server}'.")






def ensure_broadcast_tables() -> None:
    """Создаёт таблицы получателей и рассылок, не удаляя старые данные."""
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS broadcast_chats (
                    chat_id BIGINT PRIMARY KEY,
                    chat_type TEXT NOT NULL,
                    title TEXT,
                    is_active BOOLEAN NOT NULL DEFAULT TRUE,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS broadcasts (
                    id BIGSERIAL PRIMARY KEY,
                    admin_user_id BIGINT NOT NULL,
                    body TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS broadcast_messages (
                    broadcast_id BIGINT NOT NULL REFERENCES broadcasts(id) ON DELETE CASCADE,
                    chat_id BIGINT NOT NULL,
                    message_id BIGINT NOT NULL,
                    delivery_status TEXT NOT NULL DEFAULT 'sent',
                    PRIMARY KEY (broadcast_id, chat_id)
                )
            """)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


_REMEMBERED_CHATS_CACHE: dict[int, str | None] = {}


def remember_broadcast_chat(chat_id: int, chat_type: str, title: str | None) -> None:
    """Запоминает личный чат/группу один раз без лишних запросов к БД."""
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
                (admin_user_id, body),
            )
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
                ORDER BY chat_id
            """)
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
                (chat_id,),
            )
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
            button_types,
        )


def describe_rich_structure(value):
    """Показывает форму данных и названия полей, но не значения."""
    if isinstance(value, dict):
        return {
            "type": "dict",
            "fields": {
                key: describe_rich_structure(item)
                for key, item in value.items()
            },
        }
    if isinstance(value, list):
        return {
            "type": "list",
            "length": len(value),
            "first": describe_rich_structure(value[0]) if value else None,
        }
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
                    disable_web_page_preview=True,
                )
                await asyncio.to_thread(
                    save_broadcast_delivery,
                    broadcast_id,
                    chat_id,
                    sent.message_id,
                )
                return "sent"
            except RetryAfter as exc:
                wait_seconds = getattr(exc, "retry_after", 1)
                if hasattr(wait_seconds, "total_seconds"):
                    wait_seconds = wait_seconds.total_seconds()
                await asyncio.sleep(float(wait_seconds) + 0.2)
            except Forbidden:
                # Бот заблокирован или удалён из чата — исключаем адресата.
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
        await update.effective_message.reply_text(
            "❌ Команда доступна только администратору."
        )
        return

    context.user_data["broadcast_mode"] = True
    context.user_data["broadcast_messages"] = []

    await update.effective_message.reply_text(
        "📣 Режим сбора рассылки включён.\n\n"
        "Отправляй мне сообщения по одному: текст с форматированием, "
        "фото, видео, стикеры и другие поддерживаемые материалы.\n\n"
        "Когда закончишь — отправь /offsendd.\n"
        "Чтобы отменить — /offsendd отмена."
    )

async def collect_broadcast_message(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    message = update.effective_message
    user = update.effective_user

    if (
        not message
        or not user
        or user.id != ADMIN_ID
        or not context.user_data.get("broadcast_mode")
    ):
        return

    # Сохраняем исходный Telegram Message для copy_message:
    # это сохраняет форматирование, custom emoji, медиа и стикеры.
    messages = context.user_data.setdefault("broadcast_messages", [])
    messages.append(update.effective_message)


    await message.reply_text(
        f"Добавлено сообщений: {len(messages)}.\n"
        "Продолжай отправлять или заверши сбор командой /offsendd."
    )
    logger.info(
        "Broadcast collector: user=%s active=%s message_id=%s",
        update.effective_user.id,
        context.user_data.get("broadcast_mode"),
        update.effective_message.message_id,
    )


async def delete_broadcast_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Удаляет все сохранённые сообщения рассылки; в группах удаление зависит от прав бота."""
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
        "В личных чатах удаление возможно для сообщения бота. В группах оно зависит от прав бота и ограничений Telegram."
    )


async def stop_broadcast_command(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    if not update.effective_user or update.effective_user.id != ADMIN_ID:
        await update.effective_message.reply_text(
            "❌ Команда доступна только администратору."
        )
        return

    # /offsendd отмена — очистить подготовленную рассылку.
    if context.args and context.args[0].lower() in {"отмена", "cancel"}:
        context.user_data.pop("broadcast_mode", None)
        context.user_data.pop("broadcast_messages", None)
        await update.effective_message.reply_text("Рассылка отменена.")
        return

    messages = context.user_data.get("broadcast_messages", [])
    if not messages:
        context.user_data.pop("broadcast_mode", None)
        await update.effective_message.reply_text(
            "Рассылка не запущена: сообщений для отправки нет."
        )
        return

    # Выключаем сбор перед началом отправки.
    context.user_data["broadcast_mode"] = False

    try:
        targets = await asyncio.to_thread(get_broadcast_targets)
    except Exception:
        logger.exception("Не удалось получить адресатов рассылки")
        await update.effective_message.reply_text(
            "❌ Не удалось получить список адресатов. Проверь логи и базу данных."
        )
        return

    if not targets:
        context.user_data.pop("broadcast_mode", None)
        context.user_data.pop("broadcast_messages", None)
        await update.effective_message.reply_text(
            "Нет сохранённых адресатов. Пользователи должны сначала написать боту."
        )
        return

    first_body = next(
        (message.text or message.caption or "[рассылка с медиа]" for message in messages),
        "[рассылка]",
    )

    try:
        broadcast_id = await asyncio.to_thread(
            create_broadcast,
            ADMIN_ID,
            first_body[:4096],
        )
    except Exception:
        logger.exception("Не удалось создать запись рассылки")
        await update.effective_message.reply_text(
            "❌ Не удалось подготовить рассылку."
        )
        return

    await update.effective_message.reply_text(
        f"Начинаю рассылку №{broadcast_id}: "
        f"{len(messages)} сообщений для {len(targets)} чатов."
    )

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
                        message_id=source_message.message_id,
                    )
                    await asyncio.to_thread(
                        save_broadcast_delivery,
                        broadcast_id,
                        chat_id,
                        copied.message_id,
                    )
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
                        chat_id,
                    )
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
        f"Удалить отправленные сообщения: /delbroadcast {broadcast_id}"
    )




















































def normalize_collection_name(name: Optional[str]) -> str:
    if not name: return ""
    return name.strip().upper()

def decode_collection_short_token(token: str) -> str:
    return SHORT_TO_COLLECTION_MAP.get(token, token)
NOTEBOOK_MENU_CAPTION = (
    "─────── ⋆⋅☆⋅⋆ ───────\n📙Блокнот с картами 📙\n➖➖➖➖➖➖➖➖➖➖\n👤 Профиль: {username}\n🔖 ID: {user_id}\n➖➖➖➖➖➖➖➖➖➖\n🧧 Жетоны: {token_count}\n🧩 Фрагменты: {fragment_count}\n─────── ⋆⋅☆⋅⋆ ───────\n")

TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
if not TOKEN:
    raise ValueError("TELEGRAM_BOT_TOKEN не установлен в переменных окружения!")
TOP_COMMAND_COOLDOWN_SECONDS = 30

DATABASE_URL = os.environ.get("DATABASE_URL")
if not DATABASE_URL:
    raise ValueError("DATABASE_URL не установлен в переменных окружения!")
COLLECTIONS_PER_PAGE = 5
GROUP_CHAT_ID: int = int(os.environ.get("GROUP_CHAT_ID", "-1002372051836"))  # Основной ID элитры
AQUATORIA_CHAT_ID: Optional[int] = int(
    os.environ.get("AQUATORIA_CHAT_ID", "-1003405511585"))  # ID другой группы, если есть
CHAT_ISSUE_USERNAME = "chat_issue"
CHANNEL_USERNAME = os.getenv("CHANNEL_USERNAME", "issuemlbb")
CHAT_USERNAME = os.getenv("CHAT_USERNAME", "CHAT_ISSUE")
CHANNEL_ID = f"@{CHANNEL_USERNAME}"
CHAT_ID = f"@{CHAT_USERNAME}"
GROUP_USERNAME_PLAIN = os.environ.get("GROUP_USERNAME_PLAIN", "CHAT_ISSUE")
GROUP_CHAT_INVITE_LINK = os.environ.get("GROUP_CHAT_INVITE_LINK")
PHOTO_BASE_PATH = "."  # Относительный путь к папке с фотографиями
NUM_PHOTOS = 74
PAGE_SIZE = 15  # Количество записей на одной странице топа
COOLDOWN_SECONDS = 10800  # Задержка между командами "лав иска"
SPIN_COST = 200  # Стоимость крутки в кристаллах
SPIN_USED_COOLDOWN = 600  # 10 минут
REPEAT_CRYSTALS_BONUS = 80  # Кристаллы за повторную карточку
COLLECTION_MENU_IMAGE_PATH = os.path.join(PHOTO_BASE_PATH, "photo_2025-12-17_17-01-44.jpg")
NOTEBOOK_MENU_IMAGE_PATH = os.path.join(PHOTO_BASE_PATH, "photo_2025-12-17_17-03-14.jpg")
privetstvie = os.path.join(PHOTO_BASE_PATH, "photo_2026-06-09_19-22-09.jpg")
CACHED_CHANNEL_ID = None
CACHED_GROUP_ID = None
CHANNEL_INVITE_LINK = os.getenv("CHANNEL_INVITE_LINK")  # Добавил переменную для инвайт-линка канала
NOTEBOOK_MENU_OWNERSHIP: Dict[Tuple[int, int], int] = {}
LIFETIME_PREMIUM_USER_IDS = {2123680656}
ADMIN_ID = 2123680656  # Ваш ID
SHOP_BOOSTER_DAILY_LIMIT = 2  # ежедневный лимит бустеров
SHOP_LUCK_WEEKLY_LIMIT = 5  # недельный лимит удачи (в примере 1/2)
SHOP_PROTECT_WEEKLY_LIMIT = 5  # недельный лимит защиты (в примере 2/4)
LAV_ISKA_REGEX = re.compile(r"^(лав иска)$", re.IGNORECASE)
MY_COLLECTION_REGEX = re.compile(r"^(блокнот)$", re.IGNORECASE)

ACHIEVEMENTS = [{"id": "ach_10", "name": "1. «Новичок в любви»\nСобрал 10 уникальных карточек", "threshold": 10,
                 "reward": {"type": "spins", "amount": 5}},
                {"id": "ach_25", "name": "2. «Знающий о любви»\nСобрал 25 уникальных карточек", "threshold": 25,
                 "reward": {"type": "spins", "amount": 5}},
                {"id": "ach_50", "name": "3. «Мастер в любви»\nСобрал 50 уникальных карточек", "threshold": 50,
                 "reward": {"type": "spins", "amount": 10}},
                {"id": "ach_all", "name": "4. «Гуру в любви»\nСобрал все уникальные карточки", "threshold": NUM_PHOTOS,
                 "reward": {"type": "crystals", "amount": 1000}}, ]

DIAMONDS_REWARD_BASE = {
    "regular card": 10,
    "rare card": 20,
    "exclusive card": 40,
    "epic card": 80,
    "collectible card": 150,
    "limited": 250
}

# Бонус к базе, если карта состоит в коллекции
COLLECTION_BONUS = 15
# Множитель за повторку
REPEAT_DIAMOND_MULTIPLIER = 5

logging.basicConfig(format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
                    level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)
   

logger = logging.getLogger(__name__)

COLLECTION_SHORT_MAP = {
    "KISHIN DENSETSU": "KD", "ATOMIC POP": "AP",
    "ATTACK ON TITAN": "AOT","NEOBEASTS": "NB",
    "SOUL VESSELS": "SV","EXORCIST": "EX",
    "MYSTIC MEOW • ": "MM", "M-WORLD": "MW",
    "SANRIO CHARASTERS": "SC", "CLOUD": "CL",
    "LIMITED": "LTD", "STUN": "ST",
    "THE ASPIRANTS": "ASP", "NARUTO": "NR",
    "KUNG FU PANDA": "KFP", "SAINTS SERIES": "SS",
    "VENOM": "VM", "MISTBENDERS": "MB",
    "HUNTERxHUNTER": "HXH", "COVENANT": "CV",
    "STAR WARS": "SW","LIGHTBORN": "LB",
    "JUJUTSU KAISEN": "JK","TRANSFORMERS": "TF",
    "LEGEND": "LG","SPARKLE": "SPK", " ": "NONE", }


SHORT_TO_COLLECTION_MAP = {v: k for k, v in COLLECTION_SHORT_MAP.items()}
# Меняет текст меню; повторное отображение того же текста допустимо.
async def safe_edit_message_text(query, text, reply_markup=None):
    try:
        return await query.edit_message_text(
            text=text,
            reply_markup=reply_markup,
            parse_mode=ParseMode.HTML,        )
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
    """Возвращает True, только если сообщение действительно удалено."""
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

PACK_PRICES = {"1": 1100, "2": 1300, "3": 1600, "4": 2100, "5": 3000, "ltd": 5000,}

PACK_RARITIES_MAP = {
    "1": ["regular card"], "2": ["rare card"], "3": ["exclusive card"],
    "4": ["epic card"], "5": ["collectible card"], "ltd": ["LIMITED"],}

# Количество карт в каждом наборе
CARDS_PER_PACK = 3
PHOTO_DETAILS = {
    1: {"path": os.path.join(PHOTO_BASE_PATH, "1 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…рай!"},
    2: {"path": os.path.join(PHOTO_BASE_PATH, "2 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…когда вместе!"},
    3: {"path": os.path.join(PHOTO_BASE_PATH, "3 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…уметь переглядываться!"},
    4: {"path": os.path.join(PHOTO_BASE_PATH, "4 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…быть на коне!"},
    5: {"path": os.path.join(PHOTO_BASE_PATH, "5 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…почувствовать легкое головокружение!"},
    6: {"path": os.path.join(PHOTO_BASE_PATH, "6 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…обнимашки!"},
    7: {"path": os.path.join(PHOTO_BASE_PATH, "7 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…не только сахар!"},
    8: {"path": os.path.join(PHOTO_BASE_PATH, "8 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…понимать друг друга без слов!"},
    9: {"path": os.path.join(PHOTO_BASE_PATH, "9 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…уметь успокоить!"},
    10: {"path": os.path.join(PHOTO_BASE_PATH, "10 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…суметь удержаться!"},
    11: {"path": os.path.join(PHOTO_BASE_PATH, "11 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…не дать себя запутать!"},
    12: {"path": os.path.join(PHOTO_BASE_PATH, "12 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…суметь сохранить секретик!"},
    13: {"path": os.path.join(PHOTO_BASE_PATH, "13 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…под прикрытием"},
    14: {"path": os.path.join(PHOTO_BASE_PATH, "14 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…когда нам по пути!"},
    15: {"path": os.path.join(PHOTO_BASE_PATH, "15 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…прорыв."},
    16: {"path": os.path.join(PHOTO_BASE_PATH, "16 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…загадывать желание"},
    17: {"path": os.path.join(PHOTO_BASE_PATH, "17 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…лето круглый год!"},
    18: {"path": os.path.join(PHOTO_BASE_PATH, "18 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…романтика!"},
    19: {"path": os.path.join(PHOTO_BASE_PATH, "19 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…когда жарко!"},
    20: {"path": os.path.join(PHOTO_BASE_PATH, "20 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…раскрываться!"},
    21: {"path": os.path.join(PHOTO_BASE_PATH, "21 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…выполнять обещания"},
    22: {"path": os.path.join(PHOTO_BASE_PATH, "22 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…цирк вдвоем!"},
    23: {"path": os.path.join(PHOTO_BASE_PATH, "23 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…слышать друг друга!"},
    24: {"path": os.path.join(PHOTO_BASE_PATH, "24 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…сладость"},
    25: {"path": os.path.join(PHOTO_BASE_PATH, "25 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…не упустить волну!"},
    26: {"path": os.path.join(PHOTO_BASE_PATH, "26 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…сказать о важном!"},
    27: {"path": os.path.join(PHOTO_BASE_PATH, "27 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…искриться!"},
    28: {"path": os.path.join(PHOTO_BASE_PATH, "28 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…только мы вдвоём"},
    29: {"path": os.path.join(PHOTO_BASE_PATH, "29 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…первое прикосновение"},
    30: {"path": os.path.join(PHOTO_BASE_PATH, "30 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…взять дело в свои руки"},
    31: {"path": os.path.join(PHOTO_BASE_PATH, "31 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…когда не важно какая погода"},
    32: {"path": os.path.join(PHOTO_BASE_PATH, "32 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…уметь прощать!"},
    33: {"path": os.path.join(PHOTO_BASE_PATH, "33 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…отметиться!"},
    34: {"path": os.path.join(PHOTO_BASE_PATH, "34 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…первый поцелуй"},
    35: {"path": os.path.join(PHOTO_BASE_PATH, "35 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…когда без интернета!"},
    36: {"path": os.path.join(PHOTO_BASE_PATH, "36 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…легкое головокружение"},
    37: {"path": os.path.join(PHOTO_BASE_PATH, "37 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…позвонить просто так"},
    38: {"path": os.path.join(PHOTO_BASE_PATH, "38 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…всё что нужно"},
    39: {"path": os.path.join(PHOTO_BASE_PATH, "39 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…то, что создаёшь ты"},
    40: {"path": os.path.join(PHOTO_BASE_PATH, "40 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…свобода"},
    41: {"path": os.path.join(PHOTO_BASE_PATH, "41 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…когда пробежала искра!"},
    42: {"path": os.path.join(PHOTO_BASE_PATH, "42 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…изображать недотрогу"},
    43: {"path": os.path.join(PHOTO_BASE_PATH, "43 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…сварить ему борщ)"},
    44: {"path": os.path.join(PHOTO_BASE_PATH, "44 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…потрясать мир"},
    45: {"path": os.path.join(PHOTO_BASE_PATH, "45 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…когда он не ангел!"},
    46: {"path": os.path.join(PHOTO_BASE_PATH, "46 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…притягивать разных!"},
    47: {"path": os.path.join(PHOTO_BASE_PATH, "47 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…тепло внутри, когда холодно снаружи"},
    48: {"path": os.path.join(PHOTO_BASE_PATH, "48 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…делать покупки друг друга"},
    49: {"path": os.path.join(PHOTO_BASE_PATH, "49 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…немного колкости"},
    50: {"path": os.path.join(PHOTO_BASE_PATH, "50 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…когда тянет магнитом"},
    51: {"path": os.path.join(PHOTO_BASE_PATH, "51 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…быть на седьмом небе!"},
    52: {"path": os.path.join(PHOTO_BASE_PATH, "52 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…ты и я"},
    53: {"path": os.path.join(PHOTO_BASE_PATH, "53 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…когда купил самое необходимое!"},
    54: {"path": os.path.join(PHOTO_BASE_PATH, "54 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…как первый день весны!"},
    55: {"path": os.path.join(PHOTO_BASE_PATH, "55 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…поздравить первым!"},
    56: {"path": os.path.join(PHOTO_BASE_PATH, "56 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…оставить след!"},
    57: {"path": os.path.join(PHOTO_BASE_PATH, "57 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…микс чувств!"},
    58: {"path": os.path.join(PHOTO_BASE_PATH, "58 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…случайные порывы!"},
    59: {"path": os.path.join(PHOTO_BASE_PATH, "59 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…когда мысли сходятся!"},
    60: {"path": os.path.join(PHOTO_BASE_PATH, "60 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…посильная ноша!"},
    61: {"path": os.path.join(PHOTO_BASE_PATH, "61 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…выбрать свое сердце!"},
    62: {"path": os.path.join(PHOTO_BASE_PATH, "62 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…то, что требует заботы!"},
    63: {"path": os.path.join(PHOTO_BASE_PATH, "63 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…бессонные ночи!"},
    64: {"path": os.path.join(PHOTO_BASE_PATH, "64 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…быть на вершине мира"},
    65: {"path": os.path.join(PHOTO_BASE_PATH, "65 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…исправлять ошибки!"},
    66: {"path": os.path.join(PHOTO_BASE_PATH, "66 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…любоваться друг другом!"},
    67: {"path": os.path.join(PHOTO_BASE_PATH, "67 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…дарить главное!"},
    68: {"path": os.path.join(PHOTO_BASE_PATH, "68 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…когда совсем не холодно!"},
    69: {"path": os.path.join(PHOTO_BASE_PATH, "69 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…добавить изюминку!"},
    70: {"path": os.path.join(PHOTO_BASE_PATH, "70 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…снится друг другу!"},
    71: {"path": os.path.join(PHOTO_BASE_PATH, "71 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…пикник вдвоём!"},
    72: {"path": os.path.join(PHOTO_BASE_PATH, "72 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…дурачиться, как дети"},
    73: {"path": os.path.join(PHOTO_BASE_PATH, "73 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…дарить себя!"},
    74: {"path": os.path.join(PHOTO_BASE_PATH, "74 — копия.jpg"), "caption": "❤️‍🔥 LOVE IS…горячее сердце!"},
}

# Генерация заглушек, если PHOTO_DETAILS не заполнен до конца
for i in range(1, NUM_PHOTOS + 1):
    if i not in PHOTO_DETAILS:
        PHOTO_DETAILS[i] = {"path": os.path.join(PHOTO_BASE_PATH, f"{i}.jpg"),
                            "caption": f"Лависка номер {i}. Пока без уникальной подписи."}

RARITY_STATS = {
    "regular card": {"min_bo": 100, "max_bo": 300, "points": 400, "min_diamonds": 1, "max_diamonds": 2},
    "rare card": {"min_bo": 301, "max_bo": 600, "points": 500, "min_diamonds": 2, "max_diamonds": 3},
    "exclusive card": {"min_bo": 601, "max_bo": 900, "points": 800, "min_diamonds": 3, "max_diamonds": 4},
    "epic card": {"min_bo": 901, "max_bo": 1200, "points": 1000, "min_diamonds": 4, "max_diamonds": 5},
    "collectible card": {"min_bo": 901, "max_bo": 1200, "points": 1500, "min_diamonds": 4, "max_diamonds": 5},
    "LIMITED": {"min_bo": 901, "max_bo": 1200, "points": 2500, "min_diamonds": 4, "max_diamonds": 5}}
RARITY_CHANCES = {
    "regular card": 30, "rare card": 24, "exclusive card": 19, "epic card": 14,
    "collectible card": 10, "LIMITED": 3}
PREMIUM_RARITY_CHANCES = {"regular card": 12, "rare card": 12, "exclusive card": 25,
                          "epic card": 20, "collectible card": 25, "LIMITED": 10}

CARDS = {
    1: {"name": "Angela", "collection": "KISHIN DENSETSU", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "1.jpg")},
    2: {"name": "Karrie", "collection": "KISHIN DENSETSU", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "2.jpg")},
    3: {"name": "Lancelot", "collection": "KISHIN DENSETSU", "points": 1500,"path": os.path.join(PHOTO_BASE_PATH, "3.jpg")},
    4: {"name": "Miya", "collection": "ATOMIC POP", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "4.jpg")},
    5: {"name": "Eudora", "collection": "ATOMIC POP", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "5.jpg")},
    6: {"name": "Yin", "collection": "ATTACK ON TITAN", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "6.jpg")},
    7: {"name": "Martis", "collection": "ATTACK ON TITAN", "points": 1500,"path": os.path.join(PHOTO_BASE_PATH, "7.jpg")},
    8: {"name": "Fanny", "collection": "ATTACK ON TITAN", "points": 1500,"path": os.path.join(PHOTO_BASE_PATH, "8.jpg")},
    9: {"name": "Balmond", "path": os.path.join(PHOTO_BASE_PATH, "9.jpg")},
    10: {"name": "Lylia", "collection": "NEOBEASTS", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "10.jpg")},
    11: {"name": "Fasha", "collection": "NEOBEASTS", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "11.jpg")},
    12: {"name": "Ling", "collection": "NEOBEASTS", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "12.jpg")},
    13: {"name": "Brody", "collection": "NEOBEASTS", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "13.jpg")},
    14: {"name": "Fredrinn", "collection": "NEOBEASTS", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "14.jpg")},
    15: {"name": "Hanabi", "collection": "SOUL VESSELS", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "15.jpg")},
    16: {"name": "Aamon", "collection": "SOUL VESSELS", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "16.jpg")},
    17: {"name": "Hayabusa", "collection": "EXORCIST", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "17.jpg")},
    18: {"name": "Kagura", "collection": "EXORCIST", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "18.jpg")},
    19: {"name": "Granger", "collection": "EXORCIST", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "18.jpg")},
    20: {"name": "Chong", "collection": "EXORCIST", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "20.jpg")},
    21: {"name": "Lesley", "collection": "MYSTIC MEOW", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "21.jpg")},
    22: {"name": "Julian", "collection": "MYSTIC MEOW", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "22.jpg")},
    23: {"name": "Silvanna", "collection": "MYSTIC MEOW", "points": 1000,"path": os.path.join(PHOTO_BASE_PATH, "23.jpg")},
    24: {"name": "Ling", "collection": "M-WORLD", "points": 800, "path": os.path.join(PHOTO_BASE_PATH, "24.jpg")},
    25: {"name": "Wanwan", "collection": "M-WORLD", "points": 800, "path": os.path.join(PHOTO_BASE_PATH, "25.jpg")},
    26: {"name": "Yin", "collection": "M-WORLD", "points": 800, "path": os.path.join(PHOTO_BASE_PATH, "26.jpg")},
    27: {"name": "Chang'e", "collection": "SANRIO CHARASTERS", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "27.jpg")},
    28: {"name": "Floryn", "collection": "SANRIO CHARASTERS", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "28.jpg")},
    29: {"name": "Claude", "collection": "SANRIO CHARASTERS", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "29.jpg")},
    30: {"name": "Angela", "collection": "SANRIO CHARASTERS", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "30.jpg")},
    31: {"name": "Xavier", "collection": "CLOUD", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "31.jpg")},
    32: {"name": "Kagura", "collection": "CLOUD", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "32.jpg")},
    33: {"name": "Edith", "collection": "CLOUD", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "33.jpg")},
    34: {"name": "Nana", "path": os.path.join(PHOTO_BASE_PATH, "34.jpg")},
    35: {"name": "Dyrroth", "collection": "LIMITED", "path": os.path.join(PHOTO_BASE_PATH, "35.jpg")},
    36: {"name": "Karina", "collection": "LIMITED", "path": os.path.join(PHOTO_BASE_PATH, "36.jpg")},
    37: {"name": "Guinevere", "collection": "LIMITED", "path": os.path.join(PHOTO_BASE_PATH, "37.jpg")},
    38: {"name": "Masha", "collection": "LIMITED", "path": os.path.join(PHOTO_BASE_PATH, "38.jpg")},
    39: {"name": "Valir", "collection": "LIMITED", "path": os.path.join(PHOTO_BASE_PATH, "39.jpg")},
    40: {"name": "Chou", "collection": "LIMITED", "path": os.path.join(PHOTO_BASE_PATH, "40.jpg")},
    41: {"name": "Gusion", "collection": "LIMITED", "path": os.path.join(PHOTO_BASE_PATH, "41.jpg")},
    42: {"name": "Paquito", "collection": "LIMITED", "path": os.path.join(PHOTO_BASE_PATH, "42.jpg")},
    43: {"name": "Aurora", "collection": "LIMITED", "path": os.path.join(PHOTO_BASE_PATH, "43.jpg")},
    44: {"name": "Selena", "collection": "STUN", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "44.jpg")},
    45: {"name": "Brody", "collection": "STUN", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "45.jpg")},
    46: {"name": "Chou", "collection": "STUN", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "46.jpg")},
    47: {"name": "Wanwan", "path": os.path.join(PHOTO_BASE_PATH, "47.jpg")},
    48: {"name": "Atlas", "path": os.path.join(PHOTO_BASE_PATH, "48.jpg")},
    49: {"name": "Bane", "path": os.path.join(PHOTO_BASE_PATH, "49.jpg")},
    50: {"name": "Chang'e", "collection": "THE ASPIRANTS", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "50.jpg")},
    51: {"name": "Ruby", "collection": "THE ASPIRANTS", "points": 1500,  "path": os.path.join(PHOTO_BASE_PATH, "51.jpg")},
    52: {"name": "Fanny", "collection": "THE ASPIRANTS", "points": 1500,  "path": os.path.join(PHOTO_BASE_PATH, "52.jpg")},
    53: {"name": "Angela", "collection": "THE ASPIRANTS", "points": 1500,  "path": os.path.join(PHOTO_BASE_PATH, "53.jpg")},
    54: {"name": "Lesley", "collection": "THE ASPIRANTS", "points": 1500,  "path": os.path.join(PHOTO_BASE_PATH, "54.jpg")},
    55: {"name": "Layla", "collection": "THE ASPIRANTS", "points": 1500,  "path": os.path.join(PHOTO_BASE_PATH, "55.jpg")},
    56: {"name": "Guinevere", "collection": "THE ASPIRANTS", "points": 1500,  "path": os.path.join(PHOTO_BASE_PATH, "56.jpg")},
    57: {"name": "Vexana", "collection": "THE ASPIRANTS", "points": 1500,  "path": os.path.join(PHOTO_BASE_PATH, "57.jpg")},
    58: {"name": "Lukas", "collection": "NARUTO", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "58.jpg")},
    59: {"name": "Hayabusa", "collection": "NARUTO", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "59.jpg")},
    60: {"name": "Suyou", "collection": "NARUTO", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "60.jpg")},
    61: {"name": "Kalea", "collection": "NARUTO", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "61.jpg")},
    62: {"name": "Vale", "collection": "NARUTO", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "62.jpg")},
    63: {"name": "Chip", "path": os.path.join(PHOTO_BASE_PATH, "63.jpg")},
    64: {"name": "Rafaela", "path": os.path.join(PHOTO_BASE_PATH, "64.jpg")},
    65: {"name": "Thamu", "collection": "KUNG FU PANDA", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "65.jpg")},
    66: {"name": "Ling", "collection": "KUNG FU PANDA", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "66.jpg")},
    67: {"name": "Akai", "collection": "KUNG FU PANDA", "points": 1500,"path": os.path.join(PHOTO_BASE_PATH, "67.jpg")},
    68: {"name": "Eudura", "path": os.path.join(PHOTO_BASE_PATH, "68.jpg")},
    69: {"name": "Natalia", "path": os.path.join(PHOTO_BASE_PATH, "69.jpg")},
    70: {"name": "Valir", "collection": "SAINTS SERIES", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "70.jpg")},
    71: {"name": "Chou", "collection": "SAINTS SERIES", "points": 1000,  "path": os.path.join(PHOTO_BASE_PATH, "71.jpg")},
    72: {"name": "Badang", "collection": "SAINTS SERIES", "points": 1000,  "path": os.path.join(PHOTO_BASE_PATH, "72.jpg")},
    73: {"name": "Hano", "path": os.path.join(PHOTO_BASE_PATH, "73.jpg")},
    74: {"name": "Helcurt", "path": os.path.join(PHOTO_BASE_PATH, "74.jpg")},
    75: {"name": "Angela", "collection": "VENOM", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "75.jpg")},
    76: {"name": "Hanabi", "collection": "VENOM", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "76.jpg")},
    77: {"name": "Gusion", "collection": "VENOM", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "77.jpg")},
    78: {"name": "Dyrroth", "collection": "VENOM", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "78.jpg")},
    79: {"name": "Harley", "collection": "VENOM", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "79.jpg")},
    80: {"name": "Grock", "collection": "VENOM", "points": 1000, "path": os.path.join(PHOTO_BASE_PATH, "80.jpg")},
    81: {"name": "Irithel", "collection": "LIMITED", "path": os.path.join(PHOTO_BASE_PATH, "81.jpg")},
    82: {"name": "Leomord", "collection": "LIMITED", "path": os.path.join(PHOTO_BASE_PATH, "82.jpg")},
    83: {"name": "Benedetta", "collection": "LIMITED", "path": os.path.join(PHOTO_BASE_PATH, "83.jpg")},
    84: {"name": "Nana", "collection": "MISTBENDERS", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "84.jpg")},
    85: {"name": "Aldous", "collection": "MISTBENDERS", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "85.jpg")},
    86: {"name": "Julian", "collection": "HUNTERxHUNTER", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "86.jpg")},
    87: {"name": "Dyrroth", "collection": "HUNTERxHUNTER", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "87.jpg")},
    88: {"name": "Harith", "collection": "HUNTERxHUNTER", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "88.jpg")},
    89: {"name": "Cecilion", "collection": "HUNTERxHUNTER", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "89.jpg")},
    90: {"name": "Benedetta", "collection": "COVENANT", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "90.jpg")},
    91: {"name": "Lesley", "collection": "COVENANT", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "91.jpg")},
    92: {"name": "Thamuz", "path": os.path.join(PHOTO_BASE_PATH, "92.jpg")},
    93: {"name": "Valentine", "path": os.path.join(PHOTO_BASE_PATH, "93.jpg")},
    94: {"name": "Kadita", "path": os.path.join(PHOTO_BASE_PATH, "94.jpg")},
    95: {"name": "Cyclops", "collection": "STAR WARS", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "95.jpg")},
    96: {"name": "Alucard", "collection": "STAR WARS", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "96.jpg")},
    97: {"name": "Argus", "collection": "STAR WARS", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "97.jpg")},
    98: {"name": "Kimmy", "collection": "STAR WARS", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "98.jpg")},
    99: {"name": "Obsidia", "path": os.path.join(PHOTO_BASE_PATH, "99.jpg")},
    100: {"name": "Fanny", "collection": "LIGHTBORN", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "100.jpg")},
    101: {"name": "Harith", "collection": "LIGHTBORN", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "101.jpg")},
    102: {"name": "Alucard", "collection": "LIGHTBORN", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "102.jpg")},
    103: {"name": "Granger", "collection": "LIGHTBORN", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "103.jpg")},
    104: {"name": "Tigreal", "collection": "LIGHTBORN", "points": 1500, "path": os.path.join(PHOTO_BASE_PATH, "104.jpg")},
    105: {"name": "Xavier", "collection": "JUJUTSU KAISEN", "points": 1500,  "path": os.path.join(PHOTO_BASE_PATH, "105.jpg")},
    106: {"name": "Julian", "collection": "JUJUTSU KAISEN", "points": 1500,  "path": os.path.join(PHOTO_BASE_PATH, "106.jpg")},
    107: {"name": "Yin", "collection": "JUJUTSU KAISEN", "points": 1500,  "path": os.path.join(PHOTO_BASE_PATH, "107.jpg")},
    108: {"name": "Melissa", "collection": "JUJUTSU KAISEN", "points": 1500,  "path": os.path.join(PHOTO_BASE_PATH, "108.jpg")},
    109: {"name": "Suyou", "path": os.path.join(PHOTO_BASE_PATH, "109.jpg")},
    110: {"name": "Granger", "collection": "TRANSFORMERS", "points": 1000,  "path": os.path.join(PHOTO_BASE_PATH, "110.jpg")},
    111: {"name": "Johnson", "collection": "TRANSFORMERS", "points": 1000,  "path": os.path.join(PHOTO_BASE_PATH, "111.jpg")},
    112: {"name": "X.Borg", "collection": "TRANSFORMERS", "points": 1000,  "path": os.path.join(PHOTO_BASE_PATH, "112.jpg")},
    113: {"name": "Roger", "collection": "TRANSFORMERS", "points": 1000,  "path": os.path.join(PHOTO_BASE_PATH, "113.jpg")},
    114: {"name": "Popol and Kupa", "collection": "TRANSFORMERS", "points": 1000,  "path": os.path.join(PHOTO_BASE_PATH, "114.jpg")},
    115: {"name": "Aldous", "collection": "TRANSFORMERS", "points": 1000,  "path": os.path.join(PHOTO_BASE_PATH, "115.jpg")},
    116: {"name": "Novaria", "path": os.path.join(PHOTO_BASE_PATH, "116.jpg")},
    117: {"name": "Barats", "path": os.path.join(PHOTO_BASE_PATH, "117.jpg")},
    118: {"name": "Phoveus", "path": os.path.join(PHOTO_BASE_PATH, "118.jpg")},
    119: {"name": "Aulus", "path": os.path.join(PHOTO_BASE_PATH, "119.jpg")},
    120: {"name": "Gusion", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "120.jpg")},
    121: {"name": "Franco", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "121.jpg")},
    122: {"name": "Saber", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "122.jpg")},
    123: {"name": "Miya", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "123.jpg")},
    124: {"name": "Granger", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "124.jpg")},
    125: {"name": "Gord", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "125.jpg")},
    126: {"name": "Alucard", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "126.jpg")},
    127: {"name": "Lesley", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "127.jpg")},
    128: {"name": "Valir", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "128.jpg")},
    129: {"name": "Guinevere", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "129.jpg")},
    130: {"name": "Lunox", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "130.jpg")},
    131: {"name": "Freya", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "131.jpg")},
    132: {"name": "Alpha", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "132.jpg")},
    133: {"name": "Johnson", "collection": "LEGEND", "points": 2000, "path": os.path.join(PHOTO_BASE_PATH, "133.jpg")},
    134: {"name": "Joy", "path": os.path.join(PHOTO_BASE_PATH, "134.jpg")},
    135: {"name": "Joy", "path": os.path.join(PHOTO_BASE_PATH, "135.jpg")},
    136: {"name": "Arlott", "path": os.path.join(PHOTO_BASE_PATH, "136.jpg")},
    137: {"name": "Ixia", "path": os.path.join(PHOTO_BASE_PATH, "137.jpg")},
    138: {"name": "Cici", "path": os.path.join(PHOTO_BASE_PATH, "138.jpg")},
    139: {"name": "Suyou", "path": os.path.join(PHOTO_BASE_PATH, "139.jpg")},
    140: {"name": "huxin", "path": os.path.join(PHOTO_BASE_PATH, "140.jpg")},
    141: {"name": "huxin", "path": os.path.join(PHOTO_BASE_PATH, "141.jpg")},
    142: {"name": "Kalea", "path": os.path.join(PHOTO_BASE_PATH, "142.jpg")},
    143: {"name": "Sora", "path": os.path.join(PHOTO_BASE_PATH, "143.jpg")},
    144: {"name": "Lukas", "path": os.path.join(PHOTO_BASE_PATH, "144.jpg")},
    145: {"name": "Novaria", "path": os.path.join(PHOTO_BASE_PATH, "145.jpg")},
    146: {"name": "Cici", "path": os.path.join(PHOTO_BASE_PATH, "146.jpg")},
    147: {"name": "Ixia", "path": os.path.join(PHOTO_BASE_PATH, "147.jpg")},
    148: {"name": "Melissa", "path": os.path.join(PHOTO_BASE_PATH, "148.jpg")},
    149: {"name": "Aanom", "path": os.path.join(PHOTO_BASE_PATH, "149.jpg")},
    150: {"name": "Edith", "path": os.path.join(PHOTO_BASE_PATH, "150.jpg")},
    151: {"name": "Aulus", "path": os.path.join(PHOTO_BASE_PATH, "151.jpg")},
    152: {"name": "Beatrix", "path": os.path.join(PHOTO_BASE_PATH, "152.jpg")},
    153: {"name": "Natan", "path": os.path.join(PHOTO_BASE_PATH, "153.jpg")},
    154: {"name": "Gloo", "path": os.path.join(PHOTO_BASE_PATH, "154.jpg")},
    155: {"name": "Gloo", "path": os.path.join(PHOTO_BASE_PATH, "155.jpg")},
    156: {"name": "Barats", "path": os.path.join(PHOTO_BASE_PATH, "156.jpg")},
    157: {"name": "Yu hong", "path": os.path.join(PHOTO_BASE_PATH, "157.jpg")},
    158: {"name": "Atlas", "path": os.path.join(PHOTO_BASE_PATH, "158.jpg")},
    159: {"name": "Fasha", "path": os.path.join(PHOTO_BASE_PATH, "159.jpg")},
    160: {"name": "Cecilion", "path": os.path.join(PHOTO_BASE_PATH, "160.jpg")},
    161: {"name": "Wanwan", "path": os.path.join(PHOTO_BASE_PATH, "161.jpg")},
    162: {"name": "Tigreal", "path": os.path.join(PHOTO_BASE_PATH, "162.jpg")},
    163: {"name": "Bruno", "path": os.path.join(PHOTO_BASE_PATH, "163.jpg")},
    164: {"name": "Clint", "path": os.path.join(PHOTO_BASE_PATH, "164.jpg")},
    165: {"name": "Harley", "path": os.path.join(PHOTO_BASE_PATH, "165.jpg")},
    166: {"name": "Diggie", "path": os.path.join(PHOTO_BASE_PATH, "166.jpg")},
    167: {"name": "Leomord", "path": os.path.join(PHOTO_BASE_PATH, "167.jpg")},
    168: {"name": "Hylos", "path": os.path.join(PHOTO_BASE_PATH, "168.jpg")},
    169: {"name": "Kimmy", "path": os.path.join(PHOTO_BASE_PATH, "169.jpg")},
    170: {"name": "Minsitthar", "path": os.path.join(PHOTO_BASE_PATH, "170.jpg")},
    171: {"name": "Faramis", "path": os.path.join(PHOTO_BASE_PATH, "171.jpg")},
    172: {"name": "Khufra", "path": os.path.join(PHOTO_BASE_PATH, "172.jpg")},
    173: {"name": "Terila", "path": os.path.join(PHOTO_BASE_PATH, "173.jpg")},
    174: {"name": "X.Borg", "path": os.path.join(PHOTO_BASE_PATH, "174.jpg")},
    175: {"name": "Ling", "path": os.path.join(PHOTO_BASE_PATH, "175.jpg")},
    176: {"name": "Terila", "path": os.path.join(PHOTO_BASE_PATH, "176.jpg")},
    177: {"name": "Baxia", "path": os.path.join(PHOTO_BASE_PATH, "177.jpg")},
    178: {"name": "Masha", "path": os.path.join(PHOTO_BASE_PATH, "178.jpg")},
    179: {"name": "Alice", "path": os.path.join(PHOTO_BASE_PATH, "179.jpg")},
    180: {"name": "Karina", "path": os.path.join(PHOTO_BASE_PATH, "180.jpg")},
    181: {"name": "Karina", "path": os.path.join(PHOTO_BASE_PATH, "181.jpg")},
    182: {"name": "Bane", "path": os.path.join(PHOTO_BASE_PATH, "182.jpg")},
    183: {"name": "Wanwan", "path": os.path.join(PHOTO_BASE_PATH, "183.jpg")},
    184: {"name": "ilong", "path": os.path.join(PHOTO_BASE_PATH, "184.jpg")},
    185: {"name": "Natalia", "path": os.path.join(PHOTO_BASE_PATH, "185.jpg")},
    186: {"name": "Minotaur", "path": os.path.join(PHOTO_BASE_PATH, "186.jpg")},
    187: {"name": "Freya", "path": os.path.join(PHOTO_BASE_PATH, "187.jpg")},
    188: {"name": "Kagura", "path": os.path.join(PHOTO_BASE_PATH, "188.jpg")},
    189: {"name": "Alpha", "path": os.path.join(PHOTO_BASE_PATH, "189.jpg")},
    190: {"name": "Hilda", "path": os.path.join(PHOTO_BASE_PATH, "190.jpg")},
    191: {"name": "Vexana", "path": os.path.join(PHOTO_BASE_PATH, "191.jpg")},
    192: {"name": "Karrie", "path": os.path.join(PHOTO_BASE_PATH, "192.jpg")},
    193: {"name": "Gatotkaca", "path": os.path.join(PHOTO_BASE_PATH, "193.jpg")},
    194: {"name": "Grock", "path": os.path.join(PHOTO_BASE_PATH, "194.jpg")},
    195: {"name": "Odette", "path": os.path.join(PHOTO_BASE_PATH, "195.jpg")},
    196: {"name": "Lancelot", "path": os.path.join(PHOTO_BASE_PATH, "196.jpg")},
    197: {"name": "hask", "path": os.path.join(PHOTO_BASE_PATH, "197.jpg")},
    198: {"name": "Helcurt", "path": os.path.join(PHOTO_BASE_PATH, "198.jpg")},
    199: {"name": "Jawhead", "path": os.path.join(PHOTO_BASE_PATH, "199.jpg")},
    200: {"name": "Martis", "path": os.path.join(PHOTO_BASE_PATH, "200.jpg")},
    201: {"name": "Uranus", "path": os.path.join(PHOTO_BASE_PATH, "201.jpg")},
    202: {"name": "Kaja", "path": os.path.join(PHOTO_BASE_PATH, "202.jpg")},
    203: {"name": "Claude", "path": os.path.join(PHOTO_BASE_PATH, "203.jpg")},
    204: {"name": "Valt", "path": os.path.join(PHOTO_BASE_PATH, "204.jpg")},
    205: {"name": "Kagura", "path": os.path.join(PHOTO_BASE_PATH, "205.jpg")},
    206: {"name": "Kimmy", "path": os.path.join(PHOTO_BASE_PATH, "206.jpg")},
    207: {"name": "Belerick", "path": os.path.join(PHOTO_BASE_PATH, "207.jpg")},
    208: {"name": "Minsitthar", "path": os.path.join(PHOTO_BASE_PATH, "208.jpg")},
    209: {"name": "Badang", "path": os.path.join(PHOTO_BASE_PATH, "209.jpg")},
    210: {"name": "Guinevere", "path": os.path.join(PHOTO_BASE_PATH, "210.jpg")},
    211: {"name": "Guinevere", "path": os.path.join(PHOTO_BASE_PATH, "211.jpg")},
    212: {"name": "Yve", "path": os.path.join(PHOTO_BASE_PATH, "212.jpg")},
    213: {"name": "Lylia", "path": os.path.join(PHOTO_BASE_PATH, "213.jpg")},
    214: {"name": "Sun", "path": os.path.join(PHOTO_BASE_PATH, "214.jpg")},
    215: {"name": "Kadita", "path": os.path.join(PHOTO_BASE_PATH, "215.jpg")},
    216: {"name": "Silvanna", "path": os.path.join(PHOTO_BASE_PATH, "216.jpg")},
    217: {"name": "Silvanna", "path": os.path.join(PHOTO_BASE_PATH, "217.jpg")},
    218: {"name": "Carmilla", "path": os.path.join(PHOTO_BASE_PATH, "218.jpg")},
    219: {"name": "Luo Yi", "path": os.path.join(PHOTO_BASE_PATH, "219.jpg")},
    220: {"name": "Luo Yi", "path": os.path.join(PHOTO_BASE_PATH, "220.jpg")},
    221: {"name": "Khaleed", "path": os.path.join(PHOTO_BASE_PATH, "221.jpg")},
    222: {"name": "Mathilda", "path": os.path.join(PHOTO_BASE_PATH, "222.jpg")},
    223: {"name": "Mathilda", "path": os.path.join(PHOTO_BASE_PATH, "223.jpg")},
    224: {"name": "Gusion", "path": os.path.join(PHOTO_BASE_PATH, "224.jpg")},
    225: {"name": "Xavier", "path": os.path.join(PHOTO_BASE_PATH, "225.jpg")},
    226: {"name": "Estes", "path": os.path.join(PHOTO_BASE_PATH, "226.jpg")},
    227: {"name": "Selena", "path": os.path.join(PHOTO_BASE_PATH, "227.jpg")},
    228: {"name": "Nolan", "path": os.path.join(PHOTO_BASE_PATH, "228.jpg")},
    229: {"name": "Nolan", "path": os.path.join(PHOTO_BASE_PATH, "229.jpg")},
    230: {"name": "Fanny", "path": os.path.join(PHOTO_BASE_PATH, "230.jpg")},
    231: {"name": "Lesley", "path": os.path.join(PHOTO_BASE_PATH, "231.jpg")},
    232: {"name": "Cecilion", "path": os.path.join(PHOTO_BASE_PATH, "232.jpg")},
    233: {"name": "Clint", "path": os.path.join(PHOTO_BASE_PATH, "233.jpg")},
    234: {"name": "Selena", "path": os.path.join(PHOTO_BASE_PATH, "234.jpg")},
    235: {"name": "Arlott", "path": os.path.join(PHOTO_BASE_PATH, "235.jpg")},
    236: {"name": "Moskov", "path": os.path.join(PHOTO_BASE_PATH, "236.jpg")},
    237: {"name": "Lapu-Lapu", "path": os.path.join(PHOTO_BASE_PATH, "237.jpg")},
    238: {"name": "Roger", "path": os.path.join(PHOTO_BASE_PATH, "238.jpg")},
    239: {"name": "Brody", "path": os.path.join(PHOTO_BASE_PATH, "239.jpg")},
    240: {"name": "Popol and Kupa", "path": os.path.join(PHOTO_BASE_PATH, "240.jpg")},
    241: {"name": "Beatrix", "path": os.path.join(PHOTO_BASE_PATH, "241.jpg")},
    242: {"name": "Valentina", "path": os.path.join(PHOTO_BASE_PATH, "242.jpg")},
    243: {"name": "Melissa", "path": os.path.join(PHOTO_BASE_PATH, "243.jpg")},
    244: {"name": "Natan", "path": os.path.join(PHOTO_BASE_PATH, "244.jpg")},
    245: {"name": "Edith", "path": os.path.join(PHOTO_BASE_PATH, "245.jpg")},
    246: {"name": "Ling", "path": os.path.join(PHOTO_BASE_PATH, "246.jpg")},
    247: {"name": "X.Borg", "path": os.path.join(PHOTO_BASE_PATH, "247.jpg")},
    248: {"name": "Aurora", "path": os.path.join(PHOTO_BASE_PATH, "248.jpg")},
    249: {"name": "Yi Sun-shin", "path": os.path.join(PHOTO_BASE_PATH, "249.jpg")},
    250: {"name": "Fanny", "path": os.path.join(PHOTO_BASE_PATH, "250.jpg")},
    251: {"name": "Cyclops", "path": os.path.join(PHOTO_BASE_PATH, "251.jpg")},
    252: {"name": "Floryn", "path": os.path.join(PHOTO_BASE_PATH, "252.jpg")},
    253: {"name": "Esmeralda", "path": os.path.join(PHOTO_BASE_PATH, "253.jpg")},
    254: {"name": "Khufra", "path": os.path.join(PHOTO_BASE_PATH, "254.jpg")},
    255: {"name": "Harith", "path": os.path.join(PHOTO_BASE_PATH, "255.jpg")},
    256: {"name": "Jawhead", "path": os.path.join(PHOTO_BASE_PATH, "256.jpg")},
    257: {"name": "Moskov", "path": os.path.join(PHOTO_BASE_PATH, "257.jpg")},
    258: {"name": "Lolita", "path": os.path.join(PHOTO_BASE_PATH, "258.jpg")},
    259: {"name": "Sun", "path": os.path.join(PHOTO_BASE_PATH, "259.jpg")},
    260: {"name": "Layla", "path": os.path.join(PHOTO_BASE_PATH, "260.jpg")},
    261: {"name": "Melissa", "collection": "SPARKLE", "points": 800, "path": os.path.join(PHOTO_BASE_PATH, "261.jpg")},
    262: {"name": "Fredrinn", "collection": "SPARKLE", "points": 800, "path": os.path.join(PHOTO_BASE_PATH, "262.jpg")},
    263: {"name": "Estes", "collection": "SPARKLE", "points": 800, "path": os.path.join(PHOTO_BASE_PATH, "263.jpg")},
    264: {"name": "Fasha", "path": os.path.join(PHOTO_BASE_PATH, "264.jpg")},
    265: {"name": "Karina", "path": os.path.join(PHOTO_BASE_PATH, "265.jpg")},
    266: {"name": "Fanny", "path": os.path.join(PHOTO_BASE_PATH, "266.jpg")},
    267: {"name": "Natalia", "path": os.path.join(PHOTO_BASE_PATH, "267.jpg")},
    268: {"name": "Layla", "path": os.path.join(PHOTO_BASE_PATH, "268.jpg")},
    269: {"name": "Guinevere", "path": os.path.join(PHOTO_BASE_PATH, "269.jpg")},
}

FIXED_CARD_RARITIES = {
    1: "collectible card", 2: "collectible card", 3: "collectible card", 4: "collectible card",
    5: "collectible card", 6: "collectible card", 7: "collectible card", 8: "collectible card",
    9: "regular card",
    10: "collectible card", 11: "collectible card", 12: "collectible card", 13: "collectible card",
    14: "collectible card", 15: "collectible card", 16: "collectible card", 17: "collectible card",
    18: "collectible card", 19: "collectible card", 20: "collectible card", 21: "collectible card",
    22: "collectible card", 23: "collectible card", 24: "collectible card", 25: "collectible card",
    26: "collectible card", 27: "collectible card", 28: "collectible card", 29: "collectible card",
    30: "collectible card", 31: "collectible card", 32: "collectible card", 33: "collectible card",
    34: "regular card",
    35: "LIMITED", 36: "LIMITED", 37: "LIMITED", 38: "LIMITED", 39: "LIMITED", 40: "LIMITED",
    41: "LIMITED", 42: "LIMITED", 43: "LIMITED",
    44: "collectible card", 45: "collectible card", 46: "collectible card",
    47: "regular card", 48: "regular card", 49: "regular card",
    50: "collectible card", 51: "collectible card", 52: "collectible card", 53: "collectible card",
    54: "collectible card", 55: "collectible card", 56: "collectible card", 57: "collectible card",
    58: "collectible card", 59: "collectible card", 60: "collectible card", 61: "collectible card",
    62: "collectible card",
    63: "regular card", 64: "regular card",
    65: "collectible card", 66: "collectible card", 67: "collectible card",
    68: "regular card", 69: "regular card",
    70: "collectible card", 71: "collectible card", 72: "collectible card",
    73: "regular card", 74: "regular card",
    75: "collectible card", 76: "collectible card",77: "collectible card", 78: "collectible card",
    79: "collectible card", 80: "collectible card",
    81: "LIMITED", 82: "LIMITED", 83: "LIMITED",
    84: "collectible card",
    85: "collectible card", 86: "collectible card", 87: "collectible card", 88: "collectible card",
    89: "collectible card", 90: "collectible card", 91: "collectible card",
    92: "regular card", 93: "regular card", 94: "regular card",
    95: "collectible card", 96: "collectible card",97: "collectible card", 98: "collectible card",
    99: "regular card",
    100: "collectible card", 101: "collectible card", 102: "collectible card", 103: "collectible card",
    104: "collectible card", 105: "collectible card", 106: "collectible card", 107: "collectible card",
    108: "collectible card",
    109: "regular card",
    110: "collectible card", 111: "collectible card", 112: "collectible card", 113: "collectible card",
    114: "collectible card", 115: "collectible card",
    116: "regular card", 117: "regular card", 118: "regular card", 119: "regular card",
    120: "collectible card", 121: "collectible card", 122: "collectible card", 123: "collectible card",
    124: "collectible card", 125: "collectible card", 126: "collectible card", 127: "collectible card",
    128: "collectible card", 129: "collectible card", 130: "collectible card", 131: "collectible card",
    132: "collectible card", 133: "collectible card",
    134: "regular card", 135: "regular card", 136: "regular card", 137: "regular card", 138: "regular card",
    139: "regular card", 140: "regular card", 141: "regular card", 142: "regular card", 143: "regular card",
    144: "regular card", 145: "regular card",
    146: "rare card", 147: "rare card", 148: "rare card", 149: "rare card", 150: "rare card", 151: "rare card",
    152: "rare card", 153: "rare card", 154: "rare card", 155: "rare card", 156: "rare card", 157: "rare card",
    158: "rare card", 159: "rare card", 160: "rare card", 161: "rare card", 162: "rare card", 163: "rare card",
    164: "rare card", 165: "rare card", 166: "rare card", 167: "rare card", 168: "rare card", 169: "rare card",
    170: "rare card", 171: "rare card", 172: "rare card", 173: "rare card", 174: "rare card", 175: "rare card",
    176: "rare card", 177: "rare card", 178: "rare card",
    179: "exclusive card", 180: "exclusive card", 181: "exclusive card", 182: "exclusive card", 183: "exclusive card",
    184: "exclusive card", 185: "exclusive card", 186: "exclusive card", 187: "exclusive card", 188: "exclusive card",
    189: "exclusive card", 190: "exclusive card", 191: "exclusive card", 192: "exclusive card", 193: "exclusive card",
    194: "exclusive card", 195: "exclusive card", 196: "exclusive card", 197: "exclusive card", 198: "exclusive card",
    199: "exclusive card", 200: "exclusive card", 201: "exclusive card", 202: "exclusive card", 203: "exclusive card",
    204: "exclusive card", 205: "exclusive card", 206: "exclusive card", 207: "exclusive card", 208: "exclusive card",
    209: "exclusive card", 210: "exclusive card", 211: "exclusive card", 212: "exclusive card", 213: "exclusive card",
    214: "exclusive card", 215: "exclusive card", 216: "exclusive card", 217: "exclusive card", 218: "exclusive card",
    219: "exclusive card", 220: "exclusive card", 221: "exclusive card", 222: "exclusive card", 223: "exclusive card",
    224: "exclusive card", 225: "exclusive card", 226: "exclusive card", 227: "exclusive card", 228: "exclusive card",
    229: "exclusive card",
    230: "epic card", 231: "epic card", 232: "epic card", 233: "epic card", 234: "epic card", 235: "epic card",
    236: "epic card", 237: "epic card", 238: "epic card", 239: "epic card", 240: "epic card", 241: "epic card",
    242: "epic card", 243: "epic card", 244: "epic card", 245: "epic card", 246: "epic card", 247: "epic card",
    248: "epic card", 249: "epic card", 250: "epic card", 251: "epic card", 252: "epic card", 253: "epic card",
    254: "epic card", 255: "epic card", 256: "epic card", 257: "epic card", 258: "epic card", 259: "epic card",
    260: "epic card",
    261: "collectible card", 262: "collectible card", 263: "collectible card",
    264: "rare card", 265: "rare card", 266: "rare card", 267: "rare card", 268: "rare card", 269: "rare card",}

season_data = {
    "start_date": datetime(2026, 6, 1),  # Год, Месяц, День начала сезона
    "season_number": 1
}

RANK_NAMES = ["Воин", "Эпик", "Легенда", "Мифический", "Мифическая Слава"]

WIN_PHRASES = [
    " <b>MVP!</b> Ты затащил эту катку!",
    " Бог кустов! Враги боятся заходить в игру после твоих засад!",
    " <b>Double Kill!</b> Звезда летит в твою копилку!",
    " <b>Легендарный камбек!</b> Ты вырвал победу!",
    " Savage! Вся вражеская команда в таверне!",
    "Wiped Out! Ты снес их трон, пока они спорили в чате, кто виноват!",
    "Твой скилл — легенда! Тебя уже зовут в ONIC",
    "Твой скин за 5к гемов затащил! Красиво жить не запретишь!",
    "Враги играли ногами? Другого объяснения нет!"
]

LOSE_PHRASES = [
    " Твой мозг ушел в АФК вместе с лесником!",
    " <b>Минус звезда.</b> Союзники решили пофидить",
    " <b>Трон упал!</b> Враги оказались сильнее в этот раз",
    " <b>Тебя загангали!</b> Звезда потеряна",
    " <b>Огромный пинг!</b> Купи уже наконец-то Wi-Fi ",
    " <b>Поражение.</b> Эпики в твоей команде — это приговор",
    " <b>Твой билд не сработал.</b> Попробуй в следующий раз",
    "Тормоз года!У твоего отца и то быстрее реакция!",
    "Эпик в крови! Можешь менять ник на 'Корм для врагов'!",
    "Купи телефон! Твой POCO скоро взорвется!",
    "Скрытопульный ТП от Лои на фантан врага!",
    "1% зарядки! Телефон вырубился в самый важный момент замеса!",
    "Мама забрала телефон, вы слили катку! Тебе же говорили — «сначала уроки!»"
]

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
    """
    Формирует безопасное имя таблицы сезона.
    Например: season_1, season_2, season_3.
    """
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

                UNIQUE (telegram_user_id)
            )
        """)

def save_season_snapshot(conn, season_number: int):
    """Создаёт season_N и сохраняет туда данные игроков."""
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
    context: ContextTypes.DEFAULT_TYPE,
):
    if not update.effective_user or update.effective_user.id != ADMIN_ID:
        await update.effective_message.reply_text("⛔️ Команда доступна только администратору.")
        return

    if len(context.args) != 4:
        await update.effective_message.reply_text(
            "Формат:\n"
            "/registerstar <user_id> <charge_id> <payload> <amount>\n"
            "Пример: /registerstar 123456789 CHARGE_ID diamonds_50 10"
        )
        return

    try:
        user_id = int(context.args[0])
        charge_id = context.args[1]
        payload = context.args[2]
        amount = int(context.args[3])
    except ValueError:
        await update.effective_message.reply_text(
            "user_id и amount должны быть числами."
        )
        return

    try:
        await asyncio.to_thread(
            save_star_payment,
            user_id,
            charge_id,
            payload,
            amount,
            "XTR",
        )
    except Exception:
        logger.exception("Не удалось вручную зарегистрировать Stars-платёж")
        await update.effective_message.reply_text(
            "Не удалось сохранить платёж. Проверь, что таблица star_payments создана."
        )
        return

    await update.effective_message.reply_text(
        "✅ Платёж записан. Теперь можно выполнить:\n"
        f"/refundstars {charge_id}"
    )

async def refund_stars_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id != ADMIN_ID:
        await update.effective_message.reply_text("⛔️ Команда доступна только администратору.")
        return

    if not context.args:
        await update.effective_message.reply_text(
            "Использование: /refundstars <telegram_payment_charge_id>"
        )
        return

    charge_id = context.args[0]
    payment_info = await asyncio.to_thread(get_star_payment, charge_id)

    if not payment_info:
        await update.effective_message.reply_text(
            "Платёж не найден. Проверь charge ID: он должен быть сохранён ботом после успешной оплаты."
        )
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
                    "telegram_payment_charge_id": charge_id,
                },
            )
            result = response.json()
    except Exception as exc:
        logger.error("Ошибка запроса возврата Stars: %s", type(exc).__name__)
        await update.effective_message.reply_text("Не удалось связаться с Telegram. Платёж не помечен как возвращённый.")
        return

    if not result.get("ok"):
        logger.error("Telegram отклонил возврат Stars: %s", result.get("description"))
        await update.effective_message.reply_text(
            f"Telegram не выполнил возврат: {result.get('description', 'неизвестная ошибка')}"
        )
        return

    marked = await asyncio.to_thread(mark_star_payment_refunded, charge_id)
    if not marked:
        logger.error("Stars returned, but payment status was not updated: charge_id=%s", charge_id)
        await update.effective_message.reply_text(
            "Telegram подтвердил возврат, но не удалось обновить статус в базе. Не запускай возврат повторно; проверь запись вручную."
        )
        return

    logger.info(
        "Admin %s refunded Stars payment for user %s, payload=%s",
        update.effective_user.id,
        user_id,
        payload,
    )
    await update.effective_message.reply_text(
        f"✅ Возврат Stars выполнен.\nПользователь: {user_id}\nПлатёж: {charge_id}"
    )

async def check_season_reset(context=None):
    """Сохраняет завершённый сезон и запускает следующий."""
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

            # Первый запуск: только запоминаем текущий календарный сезон.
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
                    current_season
                )
                return

            # Этот календарный сезон уже обработан.
            if last_trigger == trigger_id:
                conn.commit()
                return

            # Сначала сохраняем данные, затем сбрасываем показатели.
            save_season_snapshot(conn, current_season)

            cursor.execute("""
                UPDATE moba_users
                SET stars = 0,
                    vseregnyt = 0,
                    season_reg_success = 0
            """)

            next_season = current_season + 1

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
                DO UPDATE SET value = EXCLUDED.value
            """, (trigger_id,))

            cursor.execute("""
                INSERT INTO system_settings (key, value)
                VALUES ('current_active_display_season_id', %s)
                ON CONFLICT (key)
                DO UPDATE SET value = EXCLUDED.value
            """, (   f"{int_to_roman(next_season)} SEASON",))

        # Сохранение, создание таблицы и сброс выполняются атомарно.
        conn.commit()

        logger.info(
            "Сезон %s сохранён в %s. Начался сезон %s",
            current_season,
            season_table_name(current_season),
            next_season
        )

    except Exception:
        if conn:
            conn.rollback()

        logger.exception("Ошибка сохранения и сброса сезона")

    finally:
        if conn:
            conn.close()
def get_next_season_reset(now: datetime | None = None) -> datetime:
    """Возвращает дату ближайшего сброса по временам года (1 марта, 1 июня, 1 сентября, 1 декабря 00:00 UTC)."""
    if now is None:
        now = datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)

    m = now.month
    if m == 12:
        # Зима началась в декабре -> следующий сезон весна (1 марта следующего года)
        return datetime(now.year + 1, 3, 1, 0, 0, 0, tzinfo=timezone.utc)
    elif m in (1, 2):
        # Зима (январь-февраль) -> весна 1 марта этого года
        return datetime(now.year, 3, 1, 0, 0, 0, tzinfo=timezone.utc)
    elif m in (3, 4, 5):
        # Весна -> лето 1 июня
        return datetime(now.year, 6, 1, 0, 0, 0, tzinfo=timezone.utc)
    elif m in (6, 7, 8):
        # Лето -> осень 1 сентября
        return datetime(now.year, 9, 1, 0, 0, 0, tzinfo=timezone.utc)
    else:
        # Осень (9, 10, 11) -> зима 1 декабря
        return datetime(now.year, 12, 1, 0, 0, 0, tzinfo=timezone.utc)


def format_time_until_season_end() -> str:
    """Форматирует оставшееся время до конца сезона."""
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

# /reset_season — сохраняет завершённый сезон и запускает следующий.
async def manual_reset_season_command(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    user_id = update.effective_user.id

    if user_id != ADMIN_ID:
        await update.effective_message.reply_text(
            "❌ У вас нет прав для выполнения этой команды."
        )
        return

    if not context.args or context.args[0].lower() != "подтверждаю":
        await update.effective_message.reply_text(
            "⚠️ <b>Ручной сброс сезона</b>\n\n"
            "Бот сохранит данные участников в отдельную таблицу "
            "и сбросит сезонные звёзды, игры и победы у всех игроков.\n\n"
            "Общие звёзды, рекорды и карты останутся.\n\n"
            "Для подтверждения отправь:\n"
            "<code>/reset_season подтверждаю</code>",
            parse_mode=ParseMode.HTML,
        )
        return

    conn = None
    committed = False

    try:
        conn = get_db_connection()

        with conn.cursor() as cursor:
            # Тот же ключ использует автоматический сброс.
            cursor.execute(
                "SELECT pg_advisory_xact_lock(%s)",
                (92734125,),
            )

            cursor.execute(
                "SELECT value FROM system_settings WHERE key = 'season_number'"
            )
            row = cursor.fetchone()

            if not row or not row[0]:
                raise ValueError(
                    "В system_settings не указан season_number. "
                    "Сброс отменён."
                )

            current_season = int(row[0])
            if current_season < 1:
                raise ValueError("Некорректный номер сезона")

            table_name = f"season_{current_season}"

            # Не перезаписываем ранее созданную историю.
            cursor.execute(
                "SELECT to_regclass(%s)",
                (f"public.{table_name}",),
            )


            # Снимок сохраняется в таблицу season_N.
            # Эта функция НЕ должна вызывать conn.commit() сама.
            save_season_snapshot(conn, current_season)

            # Убеждаемся, что функция действительно создала таблицу.
            cursor.execute(
                "SELECT to_regclass(%s)",
                (f"public.{table_name}",),
            )
            if cursor.fetchone()[0] is None:
                raise RuntimeError(
                    f"Таблица {table_name} не была создана"
                )

            cursor.execute("""
                UPDATE moba_users
                SET stars = 0,
                    vseregnyt = 0,
                    season_reg_success = 0
            """)

            next_season = current_season + 1

            # Автоматическая проверка не сбросит сезон повторно
            # в том же календарном периоде.
            trigger_id = get_current_calendar_season_id(
                datetime.now(timezone.utc)
            )

            settings = (
                ("season_number", str(next_season)),
                ("current_active_display_season_id", f"{next_season} сезон"),
                ("last_monthly_trigger_season", trigger_id),
            )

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
            user_id, current_season, table_name, next_season,
        )

    except Exception:
        if conn and not committed:
            conn.rollback()

        logger.exception("Ошибка ручного сброса сезона")
        await update.effective_message.reply_text(
            "❌ Не удалось сохранить и сбросить сезон. "
            "Проверь логи бота; повторно команду пока не запускай."
        )
        return

    finally:
        if conn:
            conn.close()

    # Отправляем ответ уже после успешного сохранения в БД.
    await update.effective_message.reply_text(
        f"✅ Сезон <b>{current_season}</b> сохранён "
        f"в таблицу <code>{table_name}</code>.\n"
        f"🏆 Начался сезон <b>{next_season}</b>.\n\n"
        "Сезонные звёзды, игры и победы сброшены; "
        "карты и общие рекорды сохранены.",
        parse_mode=ParseMode.HTML,
    )
            
async def reset_all_cards_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id

    if user_id != ADMIN_ID:
        await update.message.reply_text("❌ У вас нет прав для выполнения этой команды.")
        return

    # Проверка на подтверждение
    if not context.args or context.args[0].lower() != "подтверждаю":
        await update.message.reply_text(
            "⚠️ <b>ВНИМАНИЕ! Вы собираетесь УДАЛИТЬ ВСЕ КАРТЫ у абсолютно ВСЕХ пользователей.</b>\n\n"
            "Это действие полностью очистит инвентарь каждого игрока в базе данных. "
            "Его нельзя будет отменить!\n\n"
            "Если вы абсолютно уверены, отправьте команду строго в таком виде:\n"
            "<code>/reset_all_cards подтверждаю</code>",
            parse_mode=ParseMode.HTML
        )
        return

    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        # 1. Удаляем все карты из инвентаря
        cursor.execute("TRUNCATE TABLE moba_inventory CASCADE;")

        # 2. Обнуляем очки points у пользователей, так как карт больше нет
        cursor.execute("UPDATE moba_users SET points = 0;")

        conn.commit()

        await update.message.reply_text(
            "✅ <b>База данных успешно очищена!</b>\n\n"
            "• Все карты всех пользователей стерты.\n"
            "• Рейтинговые очки (points) сброшены в 0.\n"
            "• Игроки могут начать собирать новые, чистые карты!",
            parse_mode=ParseMode.HTML
        )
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
        # обновим время, чтобы многократные нажатия продолжали отклоняться в этом окне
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
        ("Элита", 3, 4),  # 10-21 звезды
        ("Мастер", 4, 4),  # 22-37 звезды
        ("Грандмастер", 5, 5),  # 38-62 звезды
        ("Эпик", 5, 5),  # 63-87 звезды
        ("Легенда", 5, 5)  # 88-112 звезды
    ]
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
        return "Мифический", f"{mythic_stars}⭐️"
    elif mythic_stars < 50:
        return "Мифическая Честь", f"{mythic_stars}⭐️"
    elif mythic_stars < 100:
        return "Мифическая Слава", f"{mythic_stars}⭐️"
    else:
        return "Мифический Бессмертный", f"{mythic_stars}⭐️"


async def grant_premium_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    # Проверяем, что команду вызывает именно админ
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
    # Загружаем/создаем профиль целевого пользователя в БД
    target_user = await asyncio.to_thread(get_moba_user, target_id)
    if not target_user:
        await update.message.reply_text("❌ Не удалось найти или создать профиль для этого ID.")
        return
    now = datetime.now(timezone.utc)
    if days_arg in ("lifetime", "вечный", "вечно"):
        # Устанавливаем дату окончания в далеком будущем (например, 2099 год)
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
        # Если у пользователя уже есть активный премиум, продлеваем его. Если нет — считаем от текущего момента.
        current_prem = target_user.get("premium_until")
        if current_prem and current_prem > now:
            premium_until = current_prem + timedelta(days=days)
        else:
            premium_until = now + timedelta(days=days)
        display_duration = f"{days} дней (до {premium_until.strftime('%d.%m.%Y %H:%M')} UTC)"
    # Записываем изменения в БД
    target_user["premium_until"] = premium_until
    await asyncio.to_thread(save_moba_user, target_user)


    # Отвечаем админу в чате
    target_nickname = html.escape(target_user.get('nickname', 'моблер'))
    await update.message.reply_text(
        f"✅ <b>Премиум успешно выдан!</b>\n\n"
        f"• Пользователь: <code>{target_id}</code> (Ник: <i>{target_nickname}</i>)\n"
        f"• Срок действия: <b>{display_duration}</b>",
        parse_mode=ParseMode.HTML
    )

    # Пробуем отправить личное сообщение пользователю
    try:
        await context.bot.send_message(
            chat_id=target_id,
            text=f"🚀 <b>Вам выдан Premium статус!</b>\n\n"
                 f"Срок действия: <b>{display_duration}</b>.\n"
                 f"Проверьте свой профиль в /account! Спасибо, что играете с нами! ❤️",
            parse_mode=ParseMode.HTML
        )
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
        (10000, ""),
    ]

    current_title = ""
    next_threshold = 100

    for i in range(len(levels)):
        threshold, title = levels[i]
        if reg_total >= threshold:
            current_title = title
            if i + 1 < len(levels):
                next_threshold = levels[i + 1][0]
            else:
                next_threshold = None  # Максимальный уровень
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

    win_chance = 100 if user["stars"] < 2 else (60 if user["stars"] < 38 else 50)
    win = random.randint(1, 100) <= win_chance
    coins = random.randint(42, 97)
    
    user["coins"] += coins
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
        change = "<b>⚡️ VICTORY ! </b>"
        rank_change_text = "<b>Текущий ранг повышен!</b>"
    else:
        if user.get("protection_active", 0) > 0:
            user["protection_active"] -= 1
            msg = "🛡 Защита сохранила вашу звезду!"
            change = "<b>💢 DEFEAT ! </b>"
            rank_change_text = "Ранг сохранен!"
        else:
            if user["stars"] > 0:
                user["stars"] -= 1
            msg = random.choice(LOSE_PHRASES)
            change = "<b>💢 DEFEAT ! </b>"
            rank_change_text = "<b>Текущий ранг понижен!</b>"

    rank_name, star_info = get_rank_info(user["stars"])
    save_moba_user(user)

    res = (f"<b>{change} {msg}</b>\n\n"
           f"<blockquote>{rank_change_text}</blockquote>\n"
           f"<b><i>{rank_name} ({star_info})  💰 БО + {coins}! </i></b>\n")
    await update.message.reply_text(res, parse_mode=ParseMode.HTML)

async def id_detection_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.message.text or not update.effective_user:
        return

    user_id = update.effective_user.id
    text = update.message.text.strip()
    pattern = r"^\d{8,10}\s*\(\d{4,5}\)$"

    if re.match(pattern, text):
        logger.info(f"ID обнаружен: {text} от пользователя {user_id}")
        normalized_id = re.sub(r"\s*\(", " (", text)
        context.user_data["temp_mlbb_id"] = normalized_id

        keyboard = [
            [
                InlineKeyboardButton("✅ Добавить", callback_data=f"confirm_add_id:{user_id}"),
                InlineKeyboardButton("❌ Отмена", callback_data=f"cancel_add_id:{user_id}"),
            ]
        ]
        await update.message.reply_text(
            f"<b>👾 Добавить айди {normalized_id} в профиль?</b>",
            reply_markup=InlineKeyboardMarkup(keyboard),
            parse_mode=ParseMode.HTML,
        )
    else:
        logger.debug(f"Сообщение '{text}' не подошло под паттерн ID")


async def confirm_id_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user:
        return

    user_id = query.from_user.id

    # Проверяем владельца меню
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


        await query.edit_message_text(
            "👾 <b>Твой GAME ID обновлен! Проверь профиль</b>",
            parse_mode=ParseMode.HTML,
        )
        context.user_data.pop("temp_mlbb_id", None)
    else:
        await query.edit_message_text(
            "❌ Произошла ошибка. Не удалось найти GAME ID для сохранения. Попробуйте отправить ID еще раз."
        )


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
                # Проверяем статус пользователя в целевом чате
                member = await context.bot.get_chat_member(target_chat_username, uid)
                if member.status in ('member', 'creator', 'administrator'):
                    moon_emoji = "🌙"
            except Exception:
                # Если бот не в чате или ошибка доступа, смайлик не ставим
                moon_emoji = ""

        lines.append(f"{idx}. {nickname}{moon_emoji} — {val}")

    body = "\n".join(lines) if lines else "Пока нет данных."
    message = f"🏆 {category_label}\n\n{body}"
    return message


async def send_moba_global_leaderboard(update: Update, context: ContextTypes.DEFAULT_TYPE,
                                       category_token: str = "season", page: int = 1):
    per_page = 15
    offset = (page - 1) * per_page

    # Определяем категорию для БД
    if category_token == "season":
        db_cat = "stars_season"
        label = "Моба — Топ сезона (Звезды)"
    elif category_token == "all":
        db_cat = "stars_all"
        label = "Моба — Топ всех времен (Звезды)"
    elif category_token == "points":
        db_cat = "points"
        label = "Топ по очкам"
    elif category_token == "cards":
        db_cat = "cards"
        label = "Топ по картам"
    else:
        db_cat = "stars_season"
        label = "Рейтинг"

    # Получаем 15 записей
    records = await asyncio.to_thread(get_moba_leaderboard_paged, db_cat, per_page, offset)

    # Форматируем текст
    text = await _format_moba_global_page(context, records, page, per_page, label)

    keyboard = []
    # Навигация (Назад | Стр | Вперед)
    nav_row = []
    if page > 1:
        nav_row.append(
            InlineKeyboardButton("<< Назад", callback_data=f"moba_top_global_{category_token}_page_{page - 1}"))

    nav_row.append(InlineKeyboardButton(f"стр. {page}", callback_data="moba_top_ignore"))

    # Проверяем, есть ли данные на следующей странице, чтобы показать кнопку "Вперед"
    next_check = await asyncio.to_thread(get_moba_leaderboard_paged, db_cat, 1, offset + per_page)
    if next_check:
        nav_row.append(
            InlineKeyboardButton("Вперед >>", callback_data=f"moba_top_global_{category_token}_page_{page + 1}"))

    keyboard.append(nav_row)

    # Кнопки переключения категорий
    keyboard.append([
        InlineKeyboardButton("🌟 Сезон", callback_data="moba_top_global_season_page_1"),
        InlineKeyboardButton("🌍 Весь топ", callback_data="moba_top_global_all_page_1")
    ])
    keyboard.append([
        InlineKeyboardButton("✨ Очки", callback_data="moba_top_global_points_page_1"),
        InlineKeyboardButton("🃏 Карты", callback_data="moba_top_global_cards_page_1")
    ])
    keyboard.append([InlineKeyboardButton("< Назад в меню", callback_data="moba_top_cards_main")])

    kb = InlineKeyboardMarkup(keyboard)

    if update.callback_query:
        await update.callback_query.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)
    else:
        await update.message.reply_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)


async def send_moba_chat_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    keyboard = [
        [InlineKeyboardButton("🌟 Топ сезона", callback_data="moba_top_chat_season_page_1"),
         InlineKeyboardButton("🌍 Топ за все время", callback_data="moba_top_chat_all_page_1")],
        [InlineKeyboardButton("❌ Закрыть", callback_data="delete_message")]
    ]
    text = "🏆 MOBA — рейтинг по этому чату\n\nВыберите тип рейтинга:"
    if update.callback_query:
        await update.callback_query.edit_message_text(text, reply_markup=InlineKeyboardMarkup(keyboard),
                                                      parse_mode=ParseMode.HTML)
    else:
        await update.message.reply_text(text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode=ParseMode.HTML)


async def send_moba_chat_leaderboard(update: Update, context: ContextTypes.DEFAULT_TYPE, category_token: str = "all"):
    db_cat = "stars_season" if category_token == "season" else "stars_all"
    label = "Рейтинг (сезон)" if category_token == "season" else "Рейтинг (за все время)"
    rows = await asyncio.to_thread(get_moba_leaderboard_paged, db_cat, 20, 0)  # top20 for chat view

    # Формат строк без глобальной звезды (поведение "всё остается таким же")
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
    """Обрабатывает текстовые команды топа: «моба топ вся» и «моба топ»."""
    message = update.effective_message
    if not message or not message.text:
        return

    text_lower = message.text.strip().lower()

    # 1. Глобальный рейтинг всех игроков
    if "вся" in text_lower or text_lower in ("/top", "/top@elytramlbot"):
        await moba_top_global_command(update, context)
        return

    # 2. Локальный рейтинг участников чата
    await moba_top_chat_command(update, context)



async def moba_top_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    data = query.data

    if data.startswith("moba_top_"):
        parts = data.split('_')
        # parts[2] = scope (chat/global)
        # parts[4] = page number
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
                    text="У вас нет карт в этой категории."
                )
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

    photo_path = (
        card.get("image_path")
        or CARDS.get(card_id, {}).get("path")
        or PHOTO_DETAILS.get(card_id, {}).get("path")
    )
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

    keyboard = [
        nav,
        [
            InlineKeyboardButton(f"{index + 1}/{len(cards)}", callback_data="moba_ignore"),
            InlineKeyboardButton("< В коллекцию", callback_data=back_cb),
        ],
    ]

    msg = None
    try:
        if query.message and getattr(query.message, "photo", None):
            with open(photo_path, "rb") as ph:
                await query.edit_message_media(
                    InputMediaPhoto(media=ph, caption=caption, parse_mode=ParseMode.HTML),
                    reply_markup=InlineKeyboardMarkup(keyboard),
                )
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
                    parse_mode=ParseMode.HTML,
                )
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
                    parse_mode=ParseMode.HTML,
                )
            else:
                await query.edit_message_text(
                    text=caption + "\n\n⚠️ (Фото не найдено на сервере)",
                    reply_markup=InlineKeyboardMarkup(keyboard),
                    parse_mode=ParseMode.HTML,
                )
                msg = query.message
        except Exception:
            await context.bot.send_message(
                chat_id=user_id,
                text=caption + "\n\n⚠️ (Фото не найдено на сервере)",
                reply_markup=InlineKeyboardMarkup(keyboard),
                parse_mode=ParseMode.HTML,
            )
    except Exception as e:
        logger.exception("Ошибка при отправке отфильтрованной карты MOBA: %s", e)

    if msg:
        NOTEBOOK_MENU_OWNERSHIP[(msg.chat_id, msg.message_id)] = user_id

def log_moba_chat_activity(user_id: int, chat_id: int):
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO gospel_chat_activity (user_id, chat_id, prayer_count, total_piety_score)
            VALUES (%s, %s, 0, 0)
            ON CONFLICT (user_id, chat_id) DO UPDATE SET
                prayer_count = gospel_chat_activity.prayer_count
        ''', (user_id, chat_id))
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
            user['user_id']
        )
        cursor.execute(sql, params)

        if cursor.rowcount != 1:
            raise RuntimeError(f"Профиль {user['user_id']} не найден при сохранении")
        conn.commit()

    except Exception:
        if conn:
            conn.rollback()

        logger.exception("Ошибка сохранения пользователя %s",user.get("user_id"),)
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
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """, (
        user_id, card['card_id'], card['name'], card['collection'],
        card['rarity'], card['bo'], card['points'], card['diamonds']
    ))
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
    """Смена ника сразу через команду /name <ник>."""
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
            parse_mode=ParseMode.HTML,
        )
async def ask_set_name_confirm(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Реагирует на «мой ник ...» и спрашивает подтверждение кнопками."""
    message = update.effective_message
    if not message or not message.text or not update.effective_user:
        return

    user_id = update.effective_user.id
    raw_text = message.text.strip()

    match = re.match(r"^мой\s+ник(?:\s+(.+))?$", raw_text, flags=re.IGNORECASE | re.DOTALL)
    new_name = match.group(1).strip() if match and match.group(1) else ""

    # 1. Ник не указан (написали просто «мой ник»)
    if not new_name:
        await message.reply_text(
            f"<b>👾 Придумай свой ник</b>\n"
            f"<blockquote>Длина от {MIN_NICK_LEN} до {MAX_NICK_LEN} символов\n"
            f"Пример: мой ник ПРО100пушка</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    # 3. Слишком короткий
    if len(new_name) < MIN_NICK_LEN:
        await message.reply_text(
            f"<b>👾 Ник слишком короткий</b> \n</blockquote>Минимум — {MIN_NICK_LEN} символа</blockquote>", parse_mode="HTML"
        )
        return

    # 4. Слишком длинный
    if len(new_name) > MAX_NICK_LEN:
        await message.reply_text(
            f"<b>👾 Ник слишком длинный</b> \n<blockquote>Максимум — {MAX_NICK_LEN} символов</blockquote>",parse_mode="HTML"
        )
        return

    user = await asyncio.to_thread(get_moba_user, user_id)
    if user is None:
        await message.reply_text("Произошла ошибка: не удалось найти ваш профиль.")
        logger.error(f"ask_set_name_confirm: Профиль пользователя {user_id} не найден.")
        return

    context.user_data["pending_nickname"] = new_name


    
    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("✅ Добавить", callback_data=f"nick_confirm_yes:{user_id}"),
            InlineKeyboardButton("❌ Отмена", callback_data=f"nick_confirm_no:{user_id}"),
        ]
    ])

    safe_name = html.escape(new_name)
    await message.reply_text(
        f"<b>🔖 Добавить ник «{safe_name}» в аккаунт?</b>",
        reply_markup=keyboard,
        parse_mode=ParseMode.HTML,
    )


async def set_name_confirm_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обрабатывает нажатие кнопок Да / Нет при смене ника."""
    query = update.callback_query
    action, owner_id_str = query.data.split(":", 1)
    owner_id = int(owner_id_str)

    # В групповом чате чужой человек не должен нажать кнопку за автора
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
            parse_mode=ParseMode.HTML,
        )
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
        parse_mode=ParseMode.HTML,
    )
    logger.info(f"set_name_confirm_callback: Ник пользователя {owner_id} изменен на '{new_name}'.")

async def mobba_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.message.text: return
    if update.message.text.lower().strip() != "моба": return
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


            # Перепроверяем кулдаун после бустера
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

    # ПРИМЕНЕНИЕ УДАЧИ
    if user.get("luck_active", 0) > 0:
        user["luck_active"] -= 1
        used_item_text += "🍀 <b>Использована 1 удача! Шанс повышен.</b>\n"
        # Логика повышения шанса: если удача активна, мы будем роллить карту из пуска Rare+
        # Для простоты в этом коде: если удача активна, перевыбираем карту, пока она не станет выше regular
        card_id = random.choice(list(CARDS.keys()))
        for _ in range(5):  # 5 попыток найти крутую карту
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
    # Список названий, которые НЕ являются "настоящими" коллекциями для подсчета прогресса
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
    # Параметры БО и Очков
    stats_range = RARITY_STATS.get(rarity, RARITY_STATS["regular card"])
    gained_bo = random.randint(stats_range["min_bo"], stats_range["max_bo"])
    gained_points = card_info.get("points", stats_range["points"])

    # Обновление данных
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
        "diamonds": dia_reward
    })
    display_collection_name = raw_collection_name if is_real_collection else "COMMON"
    # Формирование сообщения
    caption = (
            f"🃏<b> {card_info.get('collection', 'COMMON')} • {card_info['name']}</b>\n"
            f"<blockquote><b>+ {gained_points} ОЧКОВ !</b></blockquote>\n\n"
            f"✨ <b>Редкость • </b>{rarity}\n"
            f"💰 <b>БО •</b> {gained_bo}\n"
            f"💎 <b>Алмазы •</b> {dia_reward}" + (" [x5 🔥]" if is_repeat else "") + "\n"
                                                                                   f"\n{msg_type}"
    )

    try:
        with open(card_info["path"], 'rb') as photo:
            await update.message.reply_photo(photo, caption=caption, parse_mode=ParseMode.HTML)
    except Exception as e:
        logger.error(f"Ошибка при отправке фото карты: {e}")
        await update.message.reply_text(f"Вы получили карту: {card_info['name']}\n\n{caption}",
                                        parse_mode=ParseMode.HTML)


async def get_unique_card_count_for_user(user_id):
    conn = None  # <-- Добавлен отступ
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(DISTINCT card_id) FROM moba_inventory WHERE user_id = %s", (user_id,))
        count = cursor.fetchone()[0]
        return count or 0
    except Exception as e:
        # Убедитесь, что logger инициализирован
        if 'logger' in globals() or 'logger' in locals():
            logger.error(f"Ошибка подсчета уникальных карт для {user_id}: {e}", exc_info=True)
        else:
            print(
                f"Ошибка подсчета уникальных карт для {user_id}: {e}")  # Запасной вариант, если logger не инициализирован
        return 0
    finally:
        if conn:
            conn.close()

def int_to_roman(num: int) -> str:
    """Переводит номер сезона в римские цифры (1 -> I, 2 -> II, 4 -> IV)."""
    if not isinstance(num, int) or num <= 0:
        return str(num)
    roman_map = [
        (1000, "M"), (900, "CM"), (500, "D"), (400, "CD"),
        (100, "C"), (90, "XC"), (50, "L"), (40, "XL"),
        (10, "X"), (9, "IX"), (5, "V"), (4, "IV"), (1, "I"),
    ]
    result = []
    for arabic, roman in roman_map:
        while num >= arabic:
            result.append(roman)
            num -= arabic
    return "".join(result)



async def profile(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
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
            "SELECT key, value FROM system_settings WHERE key IN ('season_number', 'current_active_display_season_id');"
        )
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

    # Сезонные данные
    season_games = user.get("vseregnyt", 0)
    season_wins = user.get("season_reg_success", 0)
    season_winrate = (season_wins / season_games * 100) if season_games > 0 else 0.0

    # Данные за всё время (проверь названия колонок в get_moba_user, если они называются иначе)
    all_time_games = user.get("reg_total") or user.get("total_games") or season_games
    all_time_wins = user.get("reg_success") or user.get("total_wins") or season_wins
    all_time_winrate = (all_time_wins / all_time_games * 100) if all_time_games > 0 else 0.0

    # Количество собранных карт (из moba-профиля или из get_user_data)
    moba_cards = user.get("cards") or []

    moba_unique_ids = {
        int(card["card_id"])
        for card in moba_cards
        if isinstance(card, dict)
        and card.get("card_id") is not None
    }

    username = (
        update.effective_user.username
        or update.effective_user.first_name
        or str(user_id)
    )

    love_user_data = await asyncio.to_thread(
        get_user_data,
        user_id,
        username,
    )

    love_cards = (love_user_data or {}).get("cards") or {}

    love_unique_ids = {
        int(card_id)
        for card_id, quantity in love_cards.items()
        if str(card_id).isdigit() and int(quantity or 0) > 0
    }

    total_card_count = len(moba_unique_ids) + len(love_unique_ids)

    display_id = user.get('game_id') if user.get('game_id') else "Не добавлен"
    display_server = html.escape(str(user.get('server'))) if user.get('server') else "Не указан"

    text = (
        f"<blockquote><b>👾 GAME ID •</b> <i>{display_id}</i></blockquote>\n"
        f" <b>📍 SERVER •</b> <i>{display_server}</i>\n\n"
        f"<b> <i>{current_season_display_id}</i></b>\n"
        f"<b>🏆 Ранг •</b> <i>{curr_rank} ({curr_stars})</i>\n"
        f"<b>🎮 Игр в сезоне •</b> <i>{season_games}</i>\n"
        f"<b>🎗 Win rate •</b> <i>{season_winrate:.1f}%</i>\n"
        f"<b>⚜️ Макс ранг •</b> <i>{max_rank}</i>\n\n"
        f"<b>✨ Очки •</b> <i>{user['points']}</i>\n"
        f"<b>💰 БО • </b><i>{user['coins']}</i>\n"
        f"<b>💎 Алмазы • </b><i>{user['diamonds']}</i>\n\n"
        f"<blockquote>{prem_status}</blockquote>"
    )

    keyboard = [
        [InlineKeyboardButton("🃏 Мои карты", callback_data="moba_my_cards"),
         InlineKeyboardButton("👝 Сумка", callback_data="bag")],
        [InlineKeyboardButton("Подробнее о игроке", callback_data="all_season_info")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    # Скачиваем аватарку пользователя в память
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

    # Генерируем картинку карточки
    # UID: берём игровой GAME ID, а если его нет — Telegram ID
    bot_uid = user.get("bot_user_id")
    display_uid = str(bot_uid) if bot_uid is not None else "Не указан"

    # Игры и винрейт за всё время (аккуратно приводим к числам)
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
            else tg_user.first_name or str(tg_user.id)
        )

    card_buffer = await asyncio.to_thread(
        build_profile_card_image,
        avatar_bytes=avatar_bytes,
        nickname=nickname,
        uid_str=display_uid,
        all_time_games=games_val,
        all_time_winrate=winrate_val,
        cards_count=int(total_card_count),
    )


    # Кликнули на кнопку (CallbackQuery)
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
                    parse_mode=ParseMode.HTML,
                )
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
                        parse_mode=ParseMode.HTML,
                    )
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
                    parse_mode=ParseMode.HTML,
                )
                NOTEBOOK_MENU_OWNERSHIP[(msg.chat_id, msg.message_id)] = user_id
            except Exception as e:
                logger.error(f"Ошибка восстановления фото при возврате: {e}")
                await safe_edit_message_text(query, text, reply_markup)

        NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = user_id

    # Написали команду /account текстом
    else:
        try:
            msg = await context.bot.send_photo(
                chat_id=update.effective_chat.id,
                photo=card_buffer,
                caption=text,
                reply_markup=reply_markup,
                parse_mode=ParseMode.HTML,
            )
            NOTEBOOK_MENU_OWNERSHIP[(msg.chat_id, msg.message_id)] = user_id
        except Exception as e:
            logger.error(f"Ошибка при отправке профиля: {e}")
            msg = await context.bot.send_message(
                chat_id=update.effective_chat.id,
                text=text,
                reply_markup=reply_markup,
                parse_mode=ParseMode.HTML,
            )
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

    # Получаем текущий активный ID сезона
    cursor.execute("SELECT value FROM system_settings WHERE key = 'current_active_display_season_id';")
    active_season_row = cursor.fetchone()
    current_active_display_season_id = active_season_row['value'] if active_season_row else "—"

    # История сезонов
    cursor.execute("SELECT * FROM moba_season_history WHERE user_id = %s ORDER BY id DESC", (user_id,))
    history = cursor.fetchall()
    conn.close()

    # Общая игровая статистика
    total_all_games = user.get("reg_total", 0) if user else 0
    total_all_wins = user.get("reg_success", 0) if user else 0
    all_winrate = (total_all_wins / total_all_games * 100) if total_all_games > 0 else 0.0
    max_rank, _ = get_rank_info(user.get("stars_all_time", 0)) if user else ("—", "")

    # --- 1. ЛОГИКА ЕДИНОЙ КОЛЛЕКЦИИ «МОБЛА» (269 карт) ---
    TOTAL_MOBA_CARDS = 269
    user_inventory = user.get("cards", [])
    # Считаем только уникальные card_id, которые входят в диапазон Моблы (1-269)
    user_unique_moba_ids = set(r['card_id'] for r in user_inventory if r.get('card_id') and 1 <= r['card_id'] <= TOTAL_MOBA_CARDS)
    moba_owned_count = len(user_unique_moba_ids)

    # --- 2. ЛОГИКА КОЛЛЕКЦИИ «Love is…» (74 вкладыша) ---
    TOTAL_LOVE_CARDS = 74
    love_user_data = await asyncio.to_thread(get_user_data, user_id, user.get('nickname', 'моблер'))
    love_cards = love_user_data.get("cards", {}) if love_user_data else {}
    # Ключи в love_cards - это ID вкладышей ("1", "2" и т.д.). Считаем уникальные в диапазоне 1..74
    user_unique_love_ids = set(int(cid) for cid, qty in love_cards.items() if qty > 0 and cid.isdigit() and 1 <= int(cid) <= TOTAL_LOVE_CARDS)
    love_owned_count = len(user_unique_love_ids)

    # Распределение по спискам
    completed_list = []
    in_progress_list = []

    # Проверка "Мобла"
    if moba_owned_count >= TOTAL_MOBA_CARDS:
        completed_list.append(f" <b>Mobile Legends</b> (Все {TOTAL_MOBA_CARDS} карт собраны!)")
    elif moba_owned_count > 0:
        in_progress_list.append(f" <b>Mobile Legends</b> — {moba_owned_count}/{TOTAL_MOBA_CARDS}")

    # Проверка "Love is..."
    if love_owned_count >= TOTAL_LOVE_CARDS:
        completed_list.append(f"<b>Love is…</b> (Все {TOTAL_LOVE_CARDS} вкладышей собраны!)")
    elif love_owned_count > 0:
        in_progress_list.append(f" <b>Love is…</b> — {love_owned_count}/{TOTAL_LOVE_CARDS}")

    # --- ФОРМИРОВАНИЕ ТЕКСТА СООБЩЕНИЯ ---
    display_id = user.get('game_id') if user.get('game_id') else "Не добавлен"
    text = (        f"Ценитель <b>MOBILE LEGENDS\n\n«{html.escape(user['nickname'])}»</b>\n"
        f"<blockquote><b>👾 GAME ID •</b> <i>{display_id}</i></blockquote>\n\n")

    text += "🎗️ <b>Собранные коллекции:</b>\n"
    if completed_list:
        text += "\n".join(completed_list) + "\n\n"
    else:
        text += "<i><blockquote>Пока нет полностью собранных коллекций</blockquote></i>\n\n"

    # 2. Текущие коллекции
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


    text += (
        f" \n<b>Игровая статистика:</b>\n"
        f"👾 Игры: {total_all_games}\n"
        f"🎗️ Винрейт: {all_winrate:.1f}%\n"
        f"⚜️ Макс ранг: {max_rank}\n"
    )

    
    text += f"\n<b>История сезонов:</b> \n"
    text += f"<b>{current_active_display_season_id}</b>)\n"
    text += f"<blockquote>"

    
    if not history:
        text += "<i>История прошлых сезонов пока пуста.</i>\n\n"
    else:
        for row in history:
            s_games = row['total_games'] or 0
            rank_val = row['final_rank']
            # Безопасно обрабатываем ранг, если он записан числом или текстом
            if isinstance(rank_val, int) or (isinstance(rank_val, str) and rank_val.isdigit()):
                rank_result = get_rank_info(int(rank_val))
                r_name = rank_result[0] if isinstance(rank_result, tuple) and len(rank_result) > 0 else str(rank_result)
            else:
                r_name = str(rank_val or "—")
            text += f"• <b>{row['season_id']}</b>: {s_games} игр (Ранг: {r_name})\n"
        text += "\n"
    text += f"</blockquote>"



    # 1. Собранные коллекции

    keyboard = [[InlineKeyboardButton("< Назад", callback_data="back_to_moba_profile")]]
    reply_markup = InlineKeyboardMarkup(keyboard)

    # Метод вывода на экран (удаление фото и отправка текста)
    if query.message.photo:
    # Второе нажатие не отправит копию, если сообщение уже удалили.
        if not await safe_delete_message(query, context):
            return

        msg = await context.bot.send_message(
            chat_id=query.message.chat_id,
            text=text,
            reply_markup=reply_markup,
            parse_mode=ParseMode.HTML,
        )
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
        "• 💰 Выпадение БО увеличено на 20 %\n"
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

#6.возвращает текущее время сервера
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
            # Текущее значение карт у пользователя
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
            # DictCursor: ключ - имя колонки
            current_val = user_stat.get(db_field)
        if current_val is None:
            current_val = 0

        if current_val == 0:
            return "1000+"

        if chat_id is None:
            # Глобальный ранг: учитываем tie-breaker по user_id для стабильности
            cursor.execute(f"""
                SELECT COUNT(u.user_id) AS cnt
                FROM moba_users u
                WHERE (u.{db_field} > %s OR (u.{db_field} = %s AND u.user_id < %s))
            """, (current_val, current_val, user_id))
            res = cursor.fetchone()
            cnt = res['cnt'] if res and res['cnt'] is not None else 0
            return cnt + 1
        else:
            # Локальный ранг: присоединяем moba_chat_activity и корректно ставим скобки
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
        logger.error(f"Error in get_moba_user_rank(user_id={user_id}, field={field}, chat_id={chat_id}): {e}",
                     exc_info=True)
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
    """Возвращает общее количество активных игроков для подсчёта страниц."""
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
            sql = (
                f"SELECT COUNT(DISTINCT u.user_id) FROM moba_users u "
                f"INNER JOIN moba_inventory i ON u.user_id = i.user_id {join_clause} {cond}"
            )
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
    """Ищет имя или юзернейм пользователя в таблицах базы."""
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            try:
                cur.execute(
                    "SELECT first_name, username FROM gospel_users WHERE user_id = %s",
                    (uid,),
                )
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
                    (uid,),
                )
                row = cur.fetchone()
                if row and row[0] and str(row[0]).strip():
                    return str(row[0]).strip().lstrip("@")
            except Exception:
                pass

            try:
                cur.execute(
                    "SELECT title FROM broadcast_chats WHERE chat_id = %s",
                    (uid,),
                )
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
    """Получает отображаемое имя: кэш -> БД -> Telegram API -> моблер XXXX."""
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
    """Разрешает вызов топа не чаще одного раза в минуту на пользователя."""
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
            parse_mode=ParseMode.HTML,
        )
        return False

    _MOBA_TOP_COOLDOWN_TS[user.id] = now
    return True


async def _build_moba_leaderboard_message(
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int | None,
    view: str,
    scope: str,
    page: int = 1,
    current_user_id: int | None = None,
    owner_id: int | None = None,
) -> tuple[str, InlineKeyboardMarkup]:
    """Строит текст и инлайн-клавиатуру топа MOBA (по 20 человек на страницу)."""
    filter_chat = chat_id if scope == "chat" else None
    menu_owner_id = owner_id if owner_id is not None else current_user_id
    owner_suffix = f"_u:{menu_owner_id}" if menu_owner_id else ""

    metric_map = {
        "season": "stars_season",
        "all": "stars_all",
        "cards": "cards",
    }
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
        chat_id=filter_chat,
    )

    user_rank = None
    if current_user_id:
        rank_metric = "stars" if view == "season" else ("stars_all_time" if view == "all" else "cards")
        user_rank = await asyncio.to_thread(
            get_moba_user_rank, current_user_id, rank_metric, chat_id=filter_chat
        )

    view_titles = {
        "season": "👾 MOBA.GAMES Текущий сезон",
        "all": "👾 MOBA.GAMES За все время",
        "cards": "🃏 MOBA.CARDS",
    }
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
                    else ""
                )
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
            InlineKeyboardButton("⚡️ Сезон", callback_data=f"mobatop_v:season_s:{scope}_p:1{owner_suffix}")
        )
    if view != "all":
        mode_row.append(
            InlineKeyboardButton("🪐 За всё время", callback_data=f"mobatop_v:all_s:{scope}_p:1{owner_suffix}")
        )
    if view != "cards":
        mode_row.append(
            InlineKeyboardButton("🃏 По картам", callback_data=f"mobatop_v:cards_s:{scope}_p:1{owner_suffix}")
        )

    if mode_row:
        keyboard_buttons.append(mode_row)

    if total_pages > 1:
        nav_row = []
        if page > 1:
            nav_row.append(
                InlineKeyboardButton("< Назад", callback_data=f"mobatop_v:{view}_s:{scope}_p:{page - 1}{owner_suffix}")
            )
        nav_row.append(
            InlineKeyboardButton(f"{page}/{total_pages}", callback_data=f"mobatop_ignore{owner_suffix}")
        )
        if page < total_pages:
            nav_row.append(
                InlineKeyboardButton("Вперед >", callback_data=f"mobatop_v:{view}_s:{scope}_p:{page + 1}{owner_suffix}")
            )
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
        owner_id=owner_id or query.from_user.id,
    )

    try:
        await query.edit_message_text(text=msg_text, reply_markup=markup, parse_mode=ParseMode.HTML)
        if query.message:
            NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = owner_id or query.from_user.id
    except BadRequest as e:
        if "Message is not modified" not in str(e):
            logger.warning("mobatop_callback_handler edit error: %s", e)



async def moba_top_global_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Глобальный рейтинг всех игроков («моба топ вся» и /top)."""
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
        owner_id=user_id,
    )
    if update.callback_query:
        await update.callback_query.answer()
        await update.callback_query.edit_message_text(
            text=msg_text,
            reply_markup=markup,
            parse_mode=ParseMode.HTML,
        )
        if update.callback_query.message:
            NOTEBOOK_MENU_OWNERSHIP[(update.callback_query.message.chat_id, update.callback_query.message.message_id)] = user_id
    else:
        sent = await update.effective_message.reply_text(
            text=msg_text,
            reply_markup=markup,
            parse_mode=ParseMode.HTML,
        )
        NOTEBOOK_MENU_OWNERSHIP[(sent.chat_id, sent.message_id)] = user_id


async def moba_top_chat_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Рейтинг участников текущего чата («моба топ»)."""
    chat = update.effective_chat
    user_id = update.effective_user.id

    if not chat or chat.type == "private":
        text = (
            "❗️ <b>Эта команда работает только в беседах и группах.</b>\n\n"
            "<blockquote>Чтобы посмотреть общий рейтинг всех игроков, "
            "используйте команду <code>/top</code> или напишите <b>«моба топ вся»</b>.</blockquote>"
        )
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
        owner_id=user_id,
    )
    if update.callback_query:
        await update.callback_query.answer()
        await update.callback_query.edit_message_text(
            text=msg_text,
            reply_markup=markup,
            parse_mode=ParseMode.HTML,
        )
        if update.callback_query.message:
            NOTEBOOK_MENU_OWNERSHIP[(update.callback_query.message.chat_id, update.callback_query.message.message_id)] = user_id
    else:
        sent = await update.effective_message.reply_text(
            text=msg_text,
            reply_markup=markup,
            parse_mode=ParseMode.HTML,
        )
        NOTEBOOK_MENU_OWNERSHIP[(sent.chat_id, sent.message_id)] = user_id


async def handle_moba_top_display(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    scope: str = "chat",
    page: int = 1,
):
    """Мост для старых вызовов handle_moba_top_display."""
    if scope == "global":
        await moba_top_global_command(update, context)
    else:
        await moba_top_chat_command(update, context)


async def moba_top_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Псевдоним для совместимости с /top."""
    await moba_top_global_command(update, context)


async def get_cards_for_pack(rarity):
    card_names = {
        "1": ["Обычная карта 1", "Обычная карта 2", "Обычная карта 3"],
        "2": ["Редкая карта 1", "Редкая карта 2", "Редкая карта 3"],
        "3": ["Эпическая карта 1", "Эпическая карта 2", "Эпическая карта 3"],
        "4": ["Легендарная карта 1", "Легендарная карта 2", "Легендарная карта 3"],
        "5": ["Мифическая карта 1", "Мифическая карта 2", "Мифическая карта 3"],
        "ltd": ["Эксклюзивная карта 1", "Эксклюзивная карта 2", "Эксклюзивная карта 3"]
    }
    return card_names.get(rarity, [])


def as_utc(value):
    """Приводит datetime к UTC; старые даты без зоны считаются UTC."""
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


async def check_shop_reset(user):
    if user is None:
        raise ValueError("Профиль пользователя не загружен")

    now = datetime.now(timezone.utc)

    # Сбрасываем дневной лимит, если дата последнего сброса не сегодняшняя.
    last_daily = user.get("last_daily_reset")
    if last_daily and last_daily.tzinfo is None:
        last_daily = last_daily.replace(tzinfo=timezone.utc)

    today_utc = now.date()
    if last_daily is None or last_daily.astimezone(timezone.utc).date() < today_utc:
        user["bought_booster_today"] = 0
        user["last_daily_reset"] = now

    # Сбрасываем недельные лимиты, если последняя запись была до понедельника этой недели.
    last_weekly = user.get("last_weekly_reset")
    if last_weekly and last_weekly.tzinfo is None:
        last_weekly = last_weekly.replace(tzinfo=timezone.utc)

    monday_utc = (now - timedelta(days=now.weekday())).date()
    if (
        last_weekly is None
        or last_weekly.astimezone(timezone.utc).date() < monday_utc
    ):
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
    keyboard = [
        [InlineKeyboardButton(f"⚡️ Бустер {user.get('bought_booster_today', 0)}/{SHOP_BOOSTER_DAILY_LIMIT}", callback_data="booster_item"),
        InlineKeyboardButton("💎 Алмазы", callback_data="diamond_item")],
        [InlineKeyboardButton(f"🍀 Удача {user.get('bought_luck_week', 0)}/{SHOP_LUCK_WEEKLY_LIMIT}", callback_data="luck_item"), 
        InlineKeyboardButton("💰 БО", callback_data="coins_item")], 
        [InlineKeyboardButton(f"🛡 Защита {user.get('bought_protection_week', 0)}/{SHOP_PROTECT_WEEKLY_LIMIT}", callback_data="protect_item"),
        InlineKeyboardButton("🔖 Наборы", callback_data="shop_packs")],

        [premium_btn]]
    return keyboard


from datetime import datetime, timedelta, timezone


def _next_midnight_utc(now: datetime) -> datetime:
    if now.tzinfo is None or now.tzinfo.utcoffset(now) is None:
        now = now.replace(tzinfo=timezone.utc)

    tomorrow = now.date() + timedelta(days=1)
    return datetime.combine(tomorrow, datetime.min.time(), tzinfo=timezone.utc)


def _next_monday_utc(now: datetime) -> datetime:
    """Возвращает datetime следующего понедельника (00:00:00) UTC."""
    if now.tzinfo is None or now.tzinfo.utcoffset(now) is None:
        now = now.replace(tzinfo=timezone.utc)

    days_until_monday = (7 - now.weekday()) % 7
    if days_until_monday == 0:
        days_until_monday = 7
    next_monday = now.date() + timedelta(days=days_until_monday)
    return datetime.combine(next_monday, datetime.min.time(), tzinfo=timezone.utc)


def _format_timedelta_short(td: timedelta) -> str:
    """Показывает оставшееся время, включая секунды."""
    total = max(0, int(td.total_seconds()))
    days, remainder = divmod(total, 86400)
    hours, remainder = divmod(remainder, 3600)
    minutes, seconds = divmod(remainder, 60)

    parts = []
    for value, suffix in (
        (days, "д"),
        (hours, "ч"),
        (minutes, "м"),
        (seconds, "с"),
    ):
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
        user.get("last_weekly_reset"),
    )

    keyboard_rows = await create_shop_keyboard(user, context.bot)
    rich_html = _build_shop_rich_html(user, now, keyboard_rows)

    if update.callback_query:
        query = update.callback_query
        if query.message:
            await edit_rich_message(
                bot_token=context.bot.token,
                chat_id=query.message.chat_id,
                message_id=query.message.message_id,
                html_content=rich_html,
            )
            NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = user_id
    else:
        chat_id = update.effective_chat.id
        sent = await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat_id,
            html_content=rich_html,
            reply_to_message_id=update.message.message_id if update.message else None,
        )
        if sent and "message_id" in sent:
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, sent["message_id"])] = user_id




async def handle_pack_purchase(query: CallbackQuery, context: ContextTypes.DEFAULT_TYPE, user, pack_type: str):
    user_id = user['user_id']
    is_admin = (user_id == ADMIN_ID)  # Проверка на админа
    
    price = PACK_PRICES.get(pack_type)
    if not price:
        return "💢 <b>Неизвестный тип набора</b>" # Удалил "style", он не нужен здесь
    if not is_admin and user["diamonds"] < price:
        return f"<b>💢 Покупка не совершена</b>\n<blockquote>💎 Не хватает алмазов!</blockquote>"
    if not is_admin:
        user["diamonds"] -= price
    await asyncio.to_thread(save_moba_user, user)


    gained_cards_info = []
    
    # Получаем инвентарь пользователя ОДИН РАЗ до цикла
    inventory = await asyncio.to_thread(get_user_inventory, user_id)
    # Создаем сет из ID карт, которые УЖЕ БЫЛИ у пользователя до открытия этого пака
    initial_owned_card_ids = {c['card_id'] for c in inventory}
    # Создаем копию, которую будем обновлять внутри цикла для учета карт, выпавших в текущем паке
    current_pack_owned_card_ids = initial_owned_card_ids.copy()

    for _ in range(CARDS_PER_PACK):
        possible_card_ids = [
            card_id for card_id, rarity_name in FIXED_CARD_RARITIES.items()
            if rarity_name in PACK_RARITIES_MAP.get(pack_type, [])
        ]

        if not possible_card_ids:
            chosen_card_id = random.choice(list(CARDS.keys()))
        else:
            chosen_card_id = random.choice(possible_card_ids) # Первая попытка выбора
            
            # Флаг, который покажет, была ли карта изначально повторкой
            was_initially_repeat = chosen_card_id in current_pack_owned_card_ids
            
            # --- ЛОГИКА СНИЖЕНИЯ ШАНСА ПОВТОРКИ (40% реролл) ---
            if was_initially_repeat:
                if random.random() < 0.40:  # 40% шанс на замену повторки
                    # Ищем карты этой же редкости, которых у игрока еще НЕТ (с учетом выпавших в этом же паке)
                    unowned_of_this_rarity = [
                        cid for cid in possible_card_ids 
                        if cid not in current_pack_owned_card_ids
                    ]
                    if unowned_of_this_rarity:
                        # Успешный реролл! Заменяем повторку на уникальную карту
                        chosen_card_id = random.choice(unowned_of_this_rarity)
                        was_initially_repeat = False # Теперь эта карта не повторка
            # --------------------------------------------------

        # Определяем, является ли карта повторкой ПОСЛЕ всех рероллов
        # Это важно для финального сообщения и начисления алмазов
        is_repeat = chosen_card_id in current_pack_owned_card_ids # Проверка с учетом уже выпавших в этом паке

        # Добавляем выбранную (возможно, реролленную) карту в сет для следующих проверок в этом паке
        current_pack_owned_card_ids.add(chosen_card_id) 

        chosen_rarity = FIXED_CARD_RARITIES.get(chosen_card_id, "regular card")
        card_info = CARDS[chosen_card_id]
        card_stats = generate_card_stats(chosen_rarity, card_info, is_repeat=is_repeat)

        await asyncio.to_thread(add_card_to_inventory, user_id, {
            "card_id": chosen_card_id,
            "name": card_info["name"],
            "collection": card_info.get("collection", " "),
            "rarity": chosen_rarity,
            "bo": card_stats["bo"],
            "points": card_stats["points"],
            "diamonds": card_stats["diamonds"]
        })
        
        gained_cards_info.append({
            "name": card_info["name"],
            "rarity": chosen_rarity,
            "diamonds_gained": card_stats["diamonds"],
            "is_repeat": is_repeat # Добавляем флаг, чтобы использовать его в выводе
        })
        
        # Начисление алмазов за повторку, если это ДЕЙСТВИТЕЛЬНО повторка
        if is_repeat:
            user["diamonds"] += card_stats["diamonds"]
            await asyncio.to_thread(save_moba_user, user)



    result_message = f"<b>🧧 Набор приобретен!</b>\n\n"
    result_message += "Вы получили:\n"
    for card_data in gained_cards_info:
        # Теперь используем флаг is_repeat из card_data
        repeat_text = f" <i>Повторка +{card_data['diamonds_gained']} 💎</i>" if card_data['is_repeat'] else ""
        result_message += f"<blockquote>• <b>{card_data['name']}</b> ({card_data['rarity']}){repeat_text}</blockquote>\n"
        
    price_text = "0 💎 (Бесплатно для Создателя 🎁)" if is_admin else f"{price} 💎"
    result_message += f"\n<b>Списано: {price_text}</b>"
    return result_message


async def _edit_or_send_rich(query, context, text_html: str, rows) -> None:
    buttons_html = inline_rows_to_rich_html(rows)
    rich_html = f"{text_html}{buttons_html}"
    if query.message:
        await edit_rich_message(
            context.bot.token,
            query.message.chat_id,
            query.message.message_id,
            rich_html,
        )
    else:
        await send_rich_message(
            context.bot.token,
            query.from_user.id,
            rich_html,
        )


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

        # 1. Бесплатные алмазы
        if payload.startswith("diamonds_"):
            try:
                amount = int(payload.split("_")[1])
                user["diamonds"] += amount
                await asyncio.to_thread(save_moba_user, user)

                text = (
                    f"🎁 <b>Успешно зачислено!</b>\n\n"
                    f"Вы получили <b>{amount} 💎</b> за 0 ⭐️ (Привилегия Создателя).\n"
                    f"Ваш баланс: <b>{user['diamonds']} 💎</b>"
                )
                await _edit_or_send_rich(query, context, text, back_kb)
            except Exception:
                await query.answer("Ошибка начисления", show_alert=True)

        # 2. Бесплатное БО
        elif payload.startswith("coins_"):
            try:
                amount = int(payload.split("_")[1])
                user["coins"] += amount
                await asyncio.to_thread(save_moba_user, user)
                text = (
                    f"🎁 <b>Успешно зачислено!</b>\n\n"
                    f"Вы получили <b>{amount} 💰 БО</b> за 0 ⭐️ (Привилегия Создателя).\n"
                    f"Ваш баланс: <b>{user['coins']} БО</b>"
                )
                await _edit_or_send_rich(query, context, text, back_kb)
            except Exception:
                await query.answer("Ошибка начисления", show_alert=True)

        # 3. Бесплатный премиум
        elif payload == "premium_30":
            current_time_utc = datetime.now(timezone.utc)
            if (
                user.get("premium_until")
                and user["premium_until"] > current_time_utc
            ):
                user["premium_until"] += timedelta(days=30)
            else:
                user["premium_until"] = current_time_utc + timedelta(days=30)
            await asyncio.to_thread(save_moba_user, user)


            success_text = (
                "🚀 <b>Premium активирован бесплатно!</b>\n\n"
                "Срок вашего Premium статуса успешно продлен на 30 дней за 0 ⭐️."
            )
            await _edit_or_send_rich(query, context, success_text, back_kb)
        return

    # --- КОНЕЦ БЛОКА АДМИНИСТРАТОРА ---

    # --- БЛОК ПОДТВЕРЖДЕНИЯ ПОКУПКИ НАБОРОВ ---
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
        price_display = "0 💎 (Бесплатно для Создателя 🎁)" if is_admin else f"{info['price']} 💎"
        confirm_text = (
            f"<b>🛍 Подтверждение покупки набора</b>\n"
            f"<blockquote>• Набор: <b>{info['name']}</b></blockquote>\n"
            f"<blockquote>• Стоимость: <b>{price_display}</b></blockquote>\n"
            f"<i>Карты будут мгновенно добавлены в ваш инвентарь!</i>"
        )

        kb = [[
            InlineKeyboardButton("Купить", callback_data=f"do_buy_pack_{pack_type}", api_kwargs={"style": "success"}),
            InlineKeyboardButton("Отмена", callback_data="shop_packs"),
        ]]
        await _edit_or_send_rich(query, context, confirm_text, kb)
        return

    # --- КОНЕЦ БЛОКА ПОДТВЕРЖДЕНИЯ НАБОРОВ ---

    # --- ОБРАБОТКА ФАКТИЧЕСКОЙ ПОКУПКИ НАБОРА ---
    if data and data.startswith("do_buy_pack_"):
        await query.answer()
        pack_type = data.split("_")[-1]
        result_message = await handle_pack_purchase(query, context, user, pack_type)

        keyboard_on_success = [[InlineKeyboardButton("🛍 В МАГАЗИН", callback_data="back_to_shop")]]
        await _edit_or_send_rich(query, context, result_message, keyboard_on_success)
        return
    # --------------------------------------------

    user = await asyncio.to_thread(get_moba_user, user_id)
    user = await check_shop_reset(user)  # Обновляем лимиты магазина
    await asyncio.to_thread(save_moba_user, user)

# Сохраняем обновленные лимиты
    await query.answer()
    item_type = None

    if data == "booster_item":
        item_type = "booster"
        booster_limit = SHOP_BOOSTER_DAILY_LIMIT
        bought_booster_today = user.get("bought_booster_today", 0)

        text = (
            f"<b>⚡️Бустер [2500 бО ]</b>\n"
            f"<blockquote><b>MOBA.</b>Сокращает время ожидания карты на 2 часа. Суммируется с Premium</blockquote>\n"
            f"<b>Куплено сегодня {bought_booster_today}/{booster_limit}</b>"
        )
        keyboard = [
            [InlineKeyboardButton("Купить", callback_data=f"do_buy_{item_type}", api_kwargs={"style": "success"})],
            [InlineKeyboardButton("< Назад", callback_data="back_to_shop")],
        ]
        await _edit_or_send_rich(query, context, text, keyboard)
        return

    if data == "luck_item":
        item_type = "luck"
        luck_limit = SHOP_LUCK_WEEKLY_LIMIT
        bought_luck_week = user.get("bought_luck_week", 0)

        text = (
            f"<b>🍀 Удача [5000 бО ]</b>\n"
            f"<blockquote><b>MOBA.</b> Повышает шанс выпадения карты редкости epic и выше на 10 %  </blockquote>\n"
            f"<b>Куплено на этой неделе {bought_luck_week}/{luck_limit}</b>"
        )
        keyboard = [
            [InlineKeyboardButton("Купить", callback_data=f"do_buy_{item_type}", api_kwargs={"style": "success"})],
            [InlineKeyboardButton("< Назад", callback_data="back_to_shop")],
        ]
        await _edit_or_send_rich(query, context, text, keyboard)
        return

    if data == "protect_item":
        item_type = "protect"
        protect_limit = SHOP_PROTECT_WEEKLY_LIMIT
        bought_protection_week = user.get("bought_protection_week", 0)

        text = (
            f"<b>🛡 Защита [5000 бО ]</b>\n"
            f"<blockquote><b>MOBA.</b> При проигрыше вы не потеряете звезду!</blockquote>\n"
            f"<b>Куплено на этой неделе {bought_protection_week}/{protect_limit}</b>"
        )
        keyboard = [
            [InlineKeyboardButton("Купить", callback_data=f"do_buy_{item_type}", api_kwargs={"style": "success"})],
            [InlineKeyboardButton("< Назад", callback_data="back_to_shop")],
        ]
        await _edit_or_send_rich(query, context, text, keyboard)
        return

    if data == "coins_item":
        try:
            await buy_coins_menu(query, context, user)
        except BadRequest as e:
            logger.warning(f"Failed to edit coins_item menu for user {user_id}: {e}")
            text = (
                "💰 <b>Покупка БО за Звезды Telegram</b>\n"
                f"<b>Время сервера: {datetime.now(timezone.utc).strftime('%H:%M:%S')}</b>\n\n"
                "Нажмите на кнопку ниже, чтобы перейти к оплате:\n"
            )
            coins_pack_1_link = await context.bot.create_invoice_link(
                title="100 БО", description="Игровые боевые очки", payload="coins_100",
                provider_token="", currency="XTR", prices=[LabeledPrice("Цена", 1)]
            )
            coins_pack_2_link = await context.bot.create_invoice_link(
                title="500 БО", description="Игровые боевые очки", payload="coins_500",
                provider_token="", currency="XTR", prices=[LabeledPrice("Цена", 4)]
            )
            kb = [
                [InlineKeyboardButton("100 БО (1 ⭐️)", url=coins_pack_1_link)],
                [InlineKeyboardButton("500 БО (4 ⭐️)", url=coins_pack_2_link)],
                [InlineKeyboardButton("< Назад", callback_data="back_to_shop")],
            ]
            target_chat_id = query.message.chat_id if query.message else user_id
            await send_rich_message(
                context.bot.token,
                target_chat_id,
                f"{text}{inline_rows_to_rich_html(kb)}",
            )
        return

    if data == "shop_packs":
        try:
            await shop_packs_diamonds(query, user)
        except BadRequest as e:
            logger.warning(f"Failed to edit shop_packs menu for user {user_id}: {e}")
            text = (
                "📦 <b>Магазин наборов карт</b>\n"
                "Карты выпадают случайным образом из соответствующей редкости и добавляются в инвентарь!\n\n"
                f"💎 Ваш баланс: {user['diamonds']}\n\n"
                "<b>Наборы за Алмазы:</b>\n"
                "1★ (3 шт) — 1800 💎\n"
                "2★ (3 шт) — 2300 💎\n"
                "3★ (3 шт) — 3400 💎\n"
                "4★ (3 шт) — 5700 💎\n"
                "5★ (3 шт) — 7500 💎\n"
                "LTD (3 шт) — 15000 💎 (Эксклюзивные карты)"
            )
            kb = [
                [InlineKeyboardButton("Regular\n1800💎", callback_data="buy_pack_1"),
                 InlineKeyboardButton("RARE", callback_data="buy_pack_2")],
                [InlineKeyboardButton("EXCLUSIVE", callback_data="buy_pack_3"),
                 InlineKeyboardButton("EPIC", callback_data="buy_pack_4")],
                [InlineKeyboardButton("COLLECTIBLE", callback_data="buy_pack_5"),
                 InlineKeyboardButton("LIMITED", callback_data="buy_pack_ltd")],
                [InlineKeyboardButton("< Назад", callback_data="back_to_shop")],
            ]
            target_chat_id = query.message.chat_id if query.message else user_id
            await send_rich_message(
                context.bot.token,
                target_chat_id,
                f"{text}{inline_rows_to_rich_html(kb)}",
            )
        return

    if data == "diamond_item":
        try:
            await buy_diamonds_menu(query, context, user)
        except BadRequest as e:
            logger.warning(f"Failed to edit diamond_item menu for user {user_id}: {e}")
            text = (
                "💎 <b>Покупка Алмазов за Звезды Telegram</b>\n"
                f"<b>Время сервера: {datetime.now(timezone.utc).strftime('%H:%M:%S')}</b>\n\n"
                "Нажмите на кнопку ниже, чтобы перейти к оплате:\n"
            )
            diamond_pack_1_link = await context.bot.create_invoice_link(
                title="1000 Алмазов", description="Игровые алмазы", payload="diamonds_1000",
                provider_token="", currency="XTR", prices=[LabeledPrice("Цена", 5)]
            )
            diamond_pack_2_link = await context.bot.create_invoice_link(
                title="5000 Алмазов", description="Игровые алмазы", payload="diamonds_5000",
                provider_token="", currency="XTR", prices=[LabeledPrice("Цена", 20)]
            )
            kb = [
                [InlineKeyboardButton("1000 Алмазов (5 ⭐️)", url=diamond_pack_1_link)],
                [InlineKeyboardButton("5000 Алмазов (20 ⭐️)", url=diamond_pack_2_link)],
                [InlineKeyboardButton("< Назад", callback_data="back_to_shop")],
            ]
            target_chat_id = query.message.chat_id if query.message else user_id
            await send_rich_message(
                context.bot.token,
                target_chat_id,
                f"{text}{inline_rows_to_rich_html(kb)}",
            )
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
            name = "Алмазы 💎"
        else:
            await query.answer(f"❌ Ошибка: предмет {item_type} не найден в списке магазина.", show_alert=True)
            return

        price_safe = html.escape(str(price))
        currency_safe = html.escape(currency)
        name_safe = html.escape(name)
        confirm_text = f"🛍 Подтверждение покупки\n {name_safe} • Цена [💰{price_safe} {currency_safe}]"
        keyboard = [
            [InlineKeyboardButton("Купить", callback_data=f"do_buy_{item_type}", api_kwargs={"style": "success"})],
            [InlineKeyboardButton("< Назад", callback_data=f"{item_type}_item")],
        ]
        await _edit_or_send_rich(query, context, confirm_text, keyboard)
        return

    if data.startswith("do_buy_"):
        item_type = data.split("_")[2]
        result_message = await handle_shop_purchase(query, user, item_type)
        final_text = f"{result_message}\n"
        keyboard_on_success = [[InlineKeyboardButton("🛍 В МАГАЗИН", callback_data="back_to_shop")]]
        await _edit_or_send_rich(query, context, final_text, keyboard_on_success)
        return

    if data == "back_to_shop":
        await shop(update, context)
        return

    if data.startswith("buy_pack_"):
        pack_type = data.split("_")[-1]
        result_message = await handle_pack_purchase(query, context, user, pack_type)
        keyboard_on_success = [[InlineKeyboardButton("🛍 В МАГАЗИН", callback_data="back_to_shop")]]
        await _edit_or_send_rich(query, context, result_message, keyboard_on_success)
        return

    await query.answer("Неизвестное действие.", show_alert=True)


async def buy_coins_menu(query, context: ContextTypes.DEFAULT_TYPE, user):
    user_id = query.from_user.id
    is_admin = (user_id == ADMIN_ID)  # Проверка на админа
    text = (
        "<b>💰 Магазин БО </b>\n"
        "<blockquote>Используются для полезных покупок. Защита, Удача, Бустер — приятные бонусы за БО!</blockquote>"
        f"<b>Баланс: 💰 {user.get('coins', 0)} БО</b>\n")
    packages = [
        (1000, 7),
        (5000, 34),
        (10000, 66),
        (15000, 98),
        (25000, 160),
        (50000, 300)]
    keyboard = []
    row = []
    for count, stars in packages:
        if is_admin:
            row.append(InlineKeyboardButton(f"{count} 💰 ", callback_data=f"admin_free_coins_{count}"))
        else:
            link = await context.bot.create_invoice_link(
                title=f"{count} БО",
                description=f"Игровая валюта для MOBA бота",
                payload=f"coins_{count}",
                provider_token="",
                currency="XTR",
                prices=[LabeledPrice(f"{count} БО", stars)])
            row.append(InlineKeyboardButton(f"{count} 💰 [{stars} ⭐️]", url=link))
        if len(row) == 1:
            keyboard.append(row)
            row = []
    if row:
        keyboard.append(row)
    keyboard.append([InlineKeyboardButton(" 🛍 В МАГАЗИН", callback_data="back_to_shop")])
    await edit_rich_message( context.bot.token, query.message.chat_id,
    query.message.message_id, f"{text}{inline_rows_to_rich_html(keyboard)}", )

def inline_rows_to_rich_html(rows) -> str:
    """Преобразует ряды inline-кнопок в ряды Rich-кнопок."""
    parts = []
    allowed_styles = {"success", "danger", "primary", "link"}

    for row in rows:
        buttons_html = []

        for btn in row:
            label = html.escape(btn.text, quote=True)
            extra = getattr(btn, "api_kwargs", None) or {}
            btn_style = extra.get("style")
            style_attr = f' style="{btn_style}"' if btn_style in allowed_styles else ""

            if btn.callback_data:
                data = html.escape(btn.callback_data, quote=True)
                button_html = (
                    f'<tg-button type="callback_data" data="{data}"{style_attr}>'
                    f'{label}</tg-button>'
                )
            elif btn.url:
                url = html.escape(btn.url, quote=True)
                button_html = (
                    f'<tg-button type="url" url="{url}"{style_attr}>'
                    f'{label}</tg-button>'
                )
            else:
                continue

            buttons_html.append(button_html)

        if buttons_html:
            parts.append(
                f'<tg-button-row>{"".join(buttons_html)}</tg-button-row>'
            )

    return "".join(parts)

async def edit_rich_message(
    bot_token: str,
    chat_id: int | str,
    message_id: int,
    html_content: str,
) -> dict | bool | None:
    """Редактирует сообщение в формат Rich Message через Telegram Bot API (editMessageText)."""
    url = f"https://api.telegram.org/bot{bot_token}/editMessageText"
    payload = {
        "chat_id": chat_id,
        "message_id": message_id,
        "rich_message": {"html": html_content},
    }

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
    buttons_html = inline_rows_to_rich_html(keyboard_rows)

    return (
        f"<b>🛍 Магазин</b>"
        f"<table>"
        f"<tr><th>💰 БО •  {coins}</th><th>💎 Алмазы •  {diamonds}</th></tr>"
        f"</table>"
        f" <b>Время сервера: {time_str} </b>\n"

        f"{buttons_html}"
    )


async def edit_shop_message(query: CallbackQuery, context: ContextTypes.DEFAULT_TYPE, user, now: datetime,
                            premium_invoice_link, bo_invoice_link):
    now = datetime.now(timezone.utc)
    keyboard_rows = await create_shop_keyboard(user, context.bot)
    rich_html = _build_shop_rich_html(user, now, keyboard_rows)

    try:
        await edit_rich_message(
            bot_token=context.bot.token,
            chat_id=query.message.chat_id,
            message_id=query.message.message_id,
            html_content=rich_html,
        )
        NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = user['user_id']
    except Exception as e:
        logger.error(f"Error editing rich shop message: {e}", exc_info=True)


async def buy_diamonds_menu(query, context: ContextTypes.DEFAULT_TYPE, user):
    user_id = query.from_user.id
    is_admin = (user_id == ADMIN_ID)  # Проверка на админа
    text = "<b>💎 Магазин алмазов </b>\n"
    packages = [
        (50, 10),
        (100, 18),
        (200, 35),
        (400, 68),
        (600, 100),
        (1000, 165)]
    keyboard = []
    row = []
    for count, stars in packages:
        if is_admin:
            row.append(InlineKeyboardButton(f"{count} 💎 ", callback_data=f"admin_free_diamonds_{count}"))
        else:
            link = await context.bot.create_invoice_link(
                title=f"{count} Алмазов",
                description=f"Игровая валюта для MOBA бота",
                payload=f"diamonds_{count}",
                provider_token="",
                currency="XTR",
                prices=[LabeledPrice(f"{count} 💎", stars)])
            row.append(InlineKeyboardButton(f"{count} 💎 [ {stars} ⭐️]", url=link))
        if len(row) == 1:
            keyboard.append(row)
            row = []
    if row:
        keyboard.append(row)
    keyboard.append([InlineKeyboardButton("🛍 В МАГАЗИН", callback_data="back_to_shop")])
    await edit_rich_message( context.bot.token,  query.message.chat_id, query.message.message_id, f"{text}{inline_rows_to_rich_html(keyboard)}", )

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


        return f"<b>🛍️ Покупка успешна!</b>\n<blockquote>⚡️Бустер • [{user['pending_boosters']} шт] в сумке</blockquote><b>Списано : 💰 2500 БО</b>"
    elif item_type == "luck":
        price = 5000
        if user["coins"] < price: return "💢 Недостаточно БО"
        if user.get("bought_luck_week",
                    0) >= SHOP_LUCK_WEEKLY_LIMIT: return "<b>💢 Покупка не совершена</b>\n<blockquote>Лимит на неделю исчерпан</blockquote>"
        user["coins"] -= price
        user["bought_luck_week"] += 1
        user["luck_active"] = user.get("luck_active", 0) + 1
        await asyncio.to_thread(save_moba_user, user)

        return f"<b>🛍️ Покупка успешна!</b>\n<blockquote>🍀 Удача • [{user['luck_active']} шт] в сумке</blockquote><b>Списано : 💰 5000 БО</b>"
    elif item_type == "protect":
        price = 5000
        if user["coins"] < price: return "💢 Недостаточно БО"
        if user.get("bought_protection_week",
                    0) >= SHOP_PROTECT_WEEKLY_LIMIT: return "<b>💢 Покупка не совершена</b>\n<blockquote>Лимит на неделю исчерпан</blockquote>"
        user["coins"] -= price
        user["bought_protection_week"] += 1
        user["protection_active"] = user.get("protection_active", 0) + 1
        await asyncio.to_thread(save_moba_user, user)


        return f"<b>🛍️ Покупка успешна!</b>\n<blockquote>🛡️Защита • [{user['protection_active']} шт ]  в сумке</blockquote><b>Списано : 💰 5000 БО</b>"
    return "❌ Ошибка: предмет не найден."


async def shop_packs_diamonds(query, user):
    chat_id = query.message.chat_id
    message_id = query.message.message_id
    user_id = user["user_id"]
    diamonds = user.get("diamonds", 0)

    text = (
        "<b>🧧 Наборы</b>\n"
        "<blockquote><i>Каждый набор содержит 3 карточки определенной редкости. Шанс на повторки снижен на 40%</i></blockquote>\n\n"
        f"<b>Текущий баланс • {user['diamonds']}💎</b>"
    )
    keyboard_rows = [
        [InlineKeyboardButton("Regular pack • [1100💎]", callback_data="confirm_pack_1")],
         [InlineKeyboardButton("Rare pack • [1300💎]", callback_data="confirm_pack_2")],
         [InlineKeyboardButton("Exclusive pack • [1600💎]", callback_data="confirm_pack_3")],
        [InlineKeyboardButton("Epic pack • [2100💎]", callback_data="confirm_pack_4")],
        [ InlineKeyboardButton("Collectible pack •[3000💎]", callback_data="confirm_pack_5")],
        [ InlineKeyboardButton("LIMITED pack • [5000💎]", callback_data="confirm_pack_ltd")],
        [InlineKeyboardButton("< Назад", callback_data="back_to_shop")]
    ]

    buttons_html = inline_rows_to_rich_html(keyboard_rows)
    rich_html = f"{text}{buttons_html}"

    try:
        # Если открыто Rich- или текстовое сообщение — редактируем на месте
        if not getattr(query.message, "photo", None):
            result = await edit_rich_message(
                bot_token=query.get_bot().token,
                chat_id=chat_id,
                message_id=message_id,
                html_content=rich_html,
            )
            if result is not None and result is not False:
                NOTEBOOK_MENU_OWNERSHIP[(chat_id, message_id)] = user_id
                return

        # Если сообщение было с фото или editMessageText не сработал
        sent = await send_rich_message(
            bot_token=query.get_bot().token,
            chat_id=chat_id,
            html_content=rich_html,
            message_thread_id=getattr(query.message, "message_thread_id", None),
        )
        if sent and sent.get("message_id"):
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, sent["message_id"])] = user_id
            try:
                await query.message.delete()
            except Exception:
                pass

    except Exception as e:
        logger.exception("Ошибка обновления меню shop_packs_diamonds: %s", e)

# --- ОБРАБОТКА ПЛАТЕЖЕЙ (STARS) ---
async def start_payment(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    # Параметры платежа (те же, что были)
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

    # 1. Генерируем прямую ссылку на оплату (Stars)
    invoice_link = await context.bot.create_invoice_link(
        title=title,
        description=description,
        payload=payload,
        provider_token="",  # Для Stars пусто
        currency="XTR",
        prices=[LabeledPrice("Цена", price)])
    keyboard = [
        [InlineKeyboardButton(f"💳 Подтвердить оплату ({price} ⭐️)", url=invoice_link)],
        [InlineKeyboardButton("< Отмена", callback_data="back_to_shop")] ]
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
        items.append(
            f"<blockquote>⚡️ Бустер: [ {boosters} шт ]</blockquote>"
        )

    if lucks > 0:
        items.append(
            f"<blockquote>🍀 Удача: [ {lucks} шт ]</blockquote>"
        )

    if protects > 0:
        items.append(
            f"<blockquote>🛡 Защита: [ {protects} шт ]</blockquote>"
        )

    if not items:
        msg_text = (
            "<b>👝 Сумка</b>"
            "<blockquote>Ваша сумка пока пуста</blockquote>"
        )
    else:
        msg_text = "<b>👝 Сумка</b>" + "".join(items)

    keyboard_rows = [
        [InlineKeyboardButton("🛍 Магазин",callback_data="back_to_shop",)],
        [InlineKeyboardButton("< Назад",callback_data="back_to_moba_profile", )]]

    rich_html = msg_text + inline_rows_to_rich_html(keyboard_rows)

    if query.message.photo:
        # Из обычного фото нельзя сделать Rich-сообщение через
        # editMessageText. Сначала отправляем новое сообщение.
        sent = await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat_id,
            html_content=rich_html,
        )

        if sent and sent.get("message_id"):
            NOTEBOOK_MENU_OWNERSHIP[
                (chat_id, sent["message_id"])
            ] = user_id

            # Удаляем старое фото только после успешной отправки сумки.
            try:
                await query.message.delete()
            except Exception:
                logger.exception(
                    "handle_bag: не удалось удалить старое сообщение с фото"
                )
    else:
        # Текстовое или Rich-сообщение обновляем на месте.
        result = await edit_rich_message(
            bot_token=context.bot.token,
            chat_id=chat_id,
            message_id=message_id,
            html_content=rich_html,
        )

        if result is not None and result is not False:
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, message_id)] = user_id



async def precheckout_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.pre_checkout_query
    # Всегда отвечаем True для Stars
    await query.answer(ok=True)

STARS_LOG_CHAT_ID = 2123680656


async def notify_admin_star_payment(
    context: ContextTypes.DEFAULT_TYPE,
    tg_user,
    payment,
    status_text: str,
) -> None:
    """Отправляет уведомление о покупке за Telegram Stars в указанный чат."""
    if getattr(payment, "currency", None) != "XTR":
        return

    full_name = html.escape((tg_user.full_name if tg_user else None) or "Без имени")
    username = f"@{html.escape(tg_user.username)}" if (tg_user and tg_user.username) else "нет"
    tg_user_id = tg_user.id if tg_user else "неизвестен"
    payload_safe = html.escape(str(payment.invoice_payload))
    charge_id_safe = html.escape(str(payment.telegram_payment_charge_id))
    status_safe = html.escape(status_text)

    text = (
        f"⭐️ <b>Покупка за Звёзды</b>\n"
        f"• Статус: <b>{status_safe}</b>\n"
        f"• Пользователь: {full_name} ({username})\n"
        f"• ID: <code>{tg_user_id}</code>\n"
        f"• Товар: <code>{payload_safe}</code>\n"
        f"• Сумма: <b>{payment.total_amount} ⭐️</b>\n"
        f"• ID платежа: <code>{charge_id_safe}</code>"
    )

    try:
        await context.bot.send_message(
            chat_id=STARS_LOG_CHAT_ID,
            text=text,
            parse_mode=ParseMode.HTML,
        )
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
            "❌ Ошибка: профиль не найден (товар не выдан)",
        )
        await update.message.reply_text(
            "❌ Произошла ошибка при начислении средств. Ваш профиль не найден. "
            "Пожалуйста, свяжитесь с администратором."
        )
        return

    # Обработка покупки алмазов (универсальная для любого количества)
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
    payment.currency,
)

            await notify_admin_star_payment(
                context,
                tg_user,
                payment,
                f"✅ Начислено: {amount} 💎",
            )
            await update.message.reply_text(
                f"✅ <b> Успешная оплата!</b> \n<blockquote>Вы получили {amount} 💎</blockquote>\n"
                f"Ваш текущий баланс: <b>{user['diamonds']} 💎</b>",
                parse_mode=ParseMode.HTML,
            )
        except (IndexError, ValueError) as e:
            logger.error(f"Error parsing diamond amount from payload '{payload}': {e}", exc_info=True)
            await notify_admin_star_payment(
                context,
                tg_user,
                payment,
                "❌ Ошибка начисления алмазов",
            )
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
    payment.currency,
)

        await notify_admin_star_payment(
            context,
            tg_user,
            payment,
            "✅ Активирован Premium на 30 дней",
        )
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
    payment.currency,
)

            await notify_admin_star_payment(
                context,
                tg_user,
                payment,
                f"✅ Начислено: {amount} 💰 БО",
            )
            await update.message.reply_text(
                f"✅ <b> Успешная оплата!</b> \n<blockquote>Вы получили {amount} 💰 БО</blockquote>\n"
                f"Ваш текущий баланс: <b>{user['coins']} 💰 БО</b>",
                parse_mode=ParseMode.HTML,
            )
        except (IndexError, ValueError) as e:
            logger.error(f"Error parsing coin amount from payload '{payload}': {e}", exc_info=True)
            await notify_admin_star_payment(
                context,
                tg_user,
                payment,
                "❌ Ошибка начисления БО",
            )
            await update.message.reply_text("❌ Ошибка при начислении БО. Пожалуйста, свяжитесь с администратором.")
    else:
        logger.warning(f"Unhandled successful payment payload: {payload} for user {user_id}")
        await notify_admin_star_payment(
            context,
            tg_user,
            payment,
            "⚠️ Неизвестный товар (товар не выдан)",
        )
        await update.message.reply_text(
            "✅ Оплата прошла успешно, но не удалось определить, что именно было куплено. "
            "Пожалуйста, свяжитесь с администратором, предоставив скриншот чека."
        )

async def show_specific_top(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    data = query.data
    cat = "season"
    if data == "top_points":
        cat = "points"
    elif data == "top_cards":
        cat = "cards"
    elif data == "top_stars_season":
        cat = "season"
    elif data == "top_stars_all":
        cat = "all"
    await send_moba_global_leaderboard(update, context, category_token=cat, page=1)

@check_menu_owner
async def handle_moba_my_cards(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    user_id = update.effective_user.id
    chat_id = update.effective_chat.id
    username = (
        update.effective_user.username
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
                api_kwargs={"style": "danger"},)]]

    if moba_count > 0:
        keyboard_layout.append([InlineKeyboardButton(f"⚔️ Mobile Legends ({moba_count}/269)",
                callback_data="cards_col_moba",)])

    if love_count > 0:
        keyboard_layout.append([
            InlineKeyboardButton(
                f"❤️‍🔥 Love is... ({love_count}/{NUM_PHOTOS})",
                callback_data="cards_col_loveis_0_from_cards",
            )
        ])

    if moba_count == 0 and love_count == 0:
        msg_text = ("🃏 <b>У тебя пока нет карт</b>"
            "<blockquote>Получи карту командой «моба» или «лав иска»</blockquote>"        )
    else:
        msg_text = ("🗂 <b>Ваши коллекции</b>"
            "<blockquote>Выберите коллекцию, чтобы посмотреть карты</blockquote>"        )
    rich_html = msg_text + inline_rows_to_rich_html(keyboard_layout)
    if query:
        if not query.message:
            logger.warning("handle_moba_my_cards: сообщение кнопки недоступно")
            return

        if query.message.photo:
            sent = await send_rich_message(
                bot_token=context.bot.token,
                chat_id=chat_id,
                html_content=rich_html,)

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
                html_content=rich_html,)

            if result is not None:
                NOTEBOOK_MENU_OWNERSHIP[(chat_id, query.message.message_id)] = user_id
    else:
        sent = await send_rich_message(
            bot_token=context.bot.token,
            chat_id=chat_id,
            html_content=rich_html,)
        if sent and sent.get("message_id"):
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, sent["message_id"])] = user_id

@check_menu_owner
async def toggle_favorite_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Переключает 🤍 <-> ❤️ прямо под карточкой без переотправки фото."""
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
    """Показывает карты из раздела «Избранное» (Mobile Legends + Love is...)."""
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
        empty_text = (
            "❤️ <b>Избранное пусто</b>\n"
            "<blockquote>Нажимай 🤍 под любой картой, чтобы добавить её сюда.</blockquote>"
        )
        back_kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("< К коллекциям", callback_data="moba_my_cards")]
        ])
        if query.message.photo:
            try:
                await query.message.delete()
            except Exception:
                pass
            msg = await context.bot.send_message(
                chat_id=chat_id,
                text=empty_text,
                reply_markup=back_kb,
                parse_mode=ParseMode.HTML,
            )
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, msg.message_id)] = user_id
        else:
            await query.edit_message_text(
                text=empty_text,
                reply_markup=back_kb,
                parse_mode=ParseMode.HTML,
            )
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, query.message.message_id)] = user_id
        return

    index = max(0, min(index, len(items) - 1))
    col_type, card_id, payload = items[index]

    if col_type == "moba":
        card = payload
        photo_path = (
            card.get("image_path")
            or CARDS.get(card_id, {}).get("path")
            or PHOTO_DETAILS.get(card_id, {}).get("path")
        )
        caption = _moba_card_caption(card, index, len(items))
    else:
        photo_path = PHOTO_DETAILS[card_id]["path"]
        raw_caption = html.escape(PHOTO_DETAILS[card_id]["caption"])
        caption = (
            f"❤️‍🔥 <b>Love is...</b>\n"
            f"{raw_caption}\n"
            f"<blockquote>Таких карт у вас — {payload}\n"
            f"Карта {index + 1} из {len(items)}</blockquote>"
        )

    nav = []
    if index > 0:
        nav.append(InlineKeyboardButton("<", callback_data=f"cards_favorites_{index - 1}"))
    nav.append(InlineKeyboardButton("❤️", callback_data=f"fav_t:{col_type}:{card_id}"))
    if index < len(items) - 1:
        nav.append(InlineKeyboardButton(">", callback_data=f"cards_favorites_{index + 1}"))

    keyboard = InlineKeyboardMarkup([
        nav,
        [
            InlineKeyboardButton(f"{index + 1}/{len(items)}", callback_data="moba_ignore"),
            InlineKeyboardButton("< К коллекциям", callback_data="moba_my_cards"),
        ],
    ])

    msg = None
    try:
        if query.message.photo:
            with open(photo_path, "rb") as ph:
                await query.edit_message_media(
                    InputMediaPhoto(media=ph, caption=caption, parse_mode=ParseMode.HTML),
                    reply_markup=keyboard,
                )
            msg = query.message
        else:
            try:
                await query.message.delete()
            except Exception:
                pass
            with open(photo_path, "rb") as ph:
                msg = await context.bot.send_photo(
                    chat_id=chat_id,
                    photo=ph,
                    caption=caption,
                    reply_markup=keyboard,
                    parse_mode=ParseMode.HTML,
                )
    except FileNotFoundError:
        logger.error(f"Photo not found for favorite card: {photo_path}")
        msg = await context.bot.send_message(
            chat_id=chat_id,
            text=caption + "\n\n(Фото не найдено)",
            reply_markup=keyboard,
            parse_mode=ParseMode.HTML,
        )
    except BadRequest as e:
        logger.warning(f"BadRequest in handle_cards_favorites: {e}", exc_info=True)
        with open(photo_path, "rb") as ph:
            msg = await context.bot.send_photo(
                chat_id=chat_id,
                photo=ph,
                caption=caption,
                reply_markup=keyboard,
                parse_mode=ParseMode.HTML,
            )

    if msg:
        NOTEBOOK_MENU_OWNERSHIP[(chat_id, msg.message_id)] = user_id
@check_menu_owner
async def handle_cards_col_moba(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Открывает меню карт Mobile Legends из списка коллекций с Rich-кнопками."""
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
        msg_text = (
            "🃏 <b>У тебя нет карт Mobile Legends</b>\n"
            "<blockquote>Получи карту командой «моба»</blockquote>"
        )
        keyboard_rows = [
            [InlineKeyboardButton("< К коллекциям", callback_data="moba_my_cards")]
        ]
    else:
        msg_text = (
            f"⚔️ <b>Mobile Legends</b>\n"
            f"<blockquote>Всего {total_cards_count}/269 карт</blockquote>"
        )
        keyboard_rows = [
            [InlineKeyboardButton("❤️‍🔥 Коллекции", callback_data="moba_show_collections")],
            [InlineKeyboardButton("🪬 LIMITED", callback_data="moba_show_cards_rarity_LIMITED_0")],
            [InlineKeyboardButton("🃏 Все карты", callback_data="moba_show_cards_all_0")],
            [InlineKeyboardButton("< Назад", callback_data="moba_my_cards")],
        ]

    rich_html = f"{msg_text}{inline_rows_to_rich_html(keyboard_rows)}"

    result = await edit_rich_message(
        bot_token=context.bot.token,
        chat_id=chat_id,
        message_id=message_id,
        html_content=rich_html,
    )

    if result is not None:
        NOTEBOOK_MENU_OWNERSHIP[(chat_id, message_id)] = user_id
    else:
        logger.warning(
            "handle_cards_col_moba: не удалось обновить Rich Message для чата %s сообщения %s",
            chat_id,
            message_id,
        )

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
               f"💰<b> БО </b>•  <i>{bo}</i>\n\n"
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
                "У вас пока нет карт, полученных командой 'моба'. Попробуйте написать 'моба'."
            )
        except BadRequest:
            await query.bot.send_message(
                chat_id=user_id,
                text="У вас пока нет карт, полученных командой 'моба'. Попробуйте написать 'моба'.",
            )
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
        or PHOTO_DETAILS.get(card_id, {}).get("path")
    )
    caption = _moba_card_caption(card, index, len(cards))

    is_fav = await asyncio.to_thread(is_card_favorite, user_id, "moba", card_id)
    heart_icon = "❤️" if is_fav else "🤍"

    nav = []
    if index > 0:
        nav.append(InlineKeyboardButton("<", callback_data=f"moba_show_cards_all_{index - 1}"))
    nav.append(InlineKeyboardButton(heart_icon, callback_data=f"fav_t:moba:{card_id}"))
    if index < len(cards) - 1:
        nav.append(InlineKeyboardButton(">", callback_data=f"moba_show_cards_all_{index + 1}"))

    keyboard = [
        nav,
        [
            InlineKeyboardButton(f"{index + 1}/{len(cards)}", callback_data="moba_ignore"),
            InlineKeyboardButton("< В коллекцию", callback_data="moba_show_collections"),
        ],
    ]

    msg = None
    try:
        if query.message.photo:
            with open(photo_path, "rb") as ph:
                await query.edit_message_media(
                    InputMediaPhoto(media=ph, caption=caption, parse_mode=ParseMode.HTML),
                    reply_markup=InlineKeyboardMarkup(keyboard),
                )
            msg = query.message
        else:
            await query.message.delete()
            with open(photo_path, "rb") as ph:
                msg = await context.bot.send_photo(
                    chat_id=query.message.chat_id,
                    photo=ph,
                    caption=caption,
                    reply_markup=InlineKeyboardMarkup(keyboard),
                    parse_mode=ParseMode.HTML,
                )
    except FileNotFoundError:
        logger.error(f"Photo not found for moba card: {photo_path}")
        try:
            await query.edit_message_text(
                caption + "\n\n(Фото не найдено)",
                reply_markup=InlineKeyboardMarkup(keyboard),
                parse_mode=ParseMode.HTML,
            )
        except Exception:
            msg = await query.bot.send_message(
                chat_id=query.message.chat_id,
                text=caption + "\n\n(Фото не найдено)",
                reply_markup=InlineKeyboardMarkup(keyboard),
                parse_mode=ParseMode.HTML,
            )
    except BadRequest as e:
        logger.warning(f"BadRequest in moba_show_cards_all: {e}", exc_info=True)
        try:
            with open(photo_path, "rb") as ph:
                msg = await context.bot.send_photo(
                    chat_id=query.message.chat_id,
                    photo=ph,
                    caption=caption,
                    reply_markup=InlineKeyboardMarkup(keyboard),
                    parse_mode=ParseMode.HTML,
                )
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

    if query.data == "ignore_me":
        return

    cb_base = (query.data or "moba_my_cards").rsplit("_", 1)[0]
    if is_recent_callback(user_id, cb_base):
        return

    current_page = 0

    if query.data and query.data.startswith("moba_collections_page_"):
        try:
            current_page = int(query.data.split("_")[-1])
        except ValueError:
            current_page = 0

    rows = await asyncio.to_thread(get_user_inventory, user_id)

    if not rows:
        text = (
            "<b>🃏 У тебя нет карт</b>"
            "<blockquote>Получи карту командой «моба»</blockquote>"
        )
        keyboard = [
            [
                InlineKeyboardButton(
                    "< Назад к картам",
                    callback_data="moba_my_cards",
                )
            ]
        ]

        rich_html = text + inline_rows_to_rich_html(keyboard)

        result = await edit_rich_message(
            bot_token=context.bot.token,
            chat_id=chat_id,
            message_id=message_id,
            html_content=rich_html,
        )

        if result is not None:
            NOTEBOOK_MENU_OWNERSHIP[(chat_id, message_id)] = user_id

        return

    excluded_names = {
        "",
        " ",
        "z",
        "common",
        "обычная",
        "none",
        "common card",
        "regular card",
    }

    collections_data = {}

    for r in rows:
        col = r.get("collection")
        if not col:
            continue

        col_stripped = col.strip()
        col_lower = col_stripped.lower()

        # Игнорируем технические заглушки.
        if not col_stripped or col_lower in excluded_names:
            continue

        total_in_col = sum(
            1
            for cid, cdata in CARDS.items()
            if (cdata.get("collection") or "").strip() == col_stripped
        )

        # Если такой коллекции нет в каталоге, пропускаем её.
        if total_in_col == 0:
            continue

        collections_data.setdefault(col_stripped, set()).add(r.get("card_id"))

    sorted_collection_names = sorted(collections_data.keys())

    if not sorted_collection_names:
        text = (
            "<b>❤️‍🔥 Ваши коллекции</b>"
            "<blockquote>"
            "У вас пока нет карт, принадлежащих к тематическим коллекциям.\n\n"
            "Все имеющиеся у вас обычные карты можно посмотреть "
            "в разделе <b>«Все карты»</b>!"
            "</blockquote>"
        )
        keyboard = [
            [
                InlineKeyboardButton(
                    "< Назад к картам",
                    callback_data="moba_my_cards",
                )
            ]
        ]
    else:
        total_collections = len(sorted_collection_names)
        total_pages = (
            total_collections + COLLECTIONS_PER_PAGE - 1
        ) // COLLECTIONS_PER_PAGE

        # Не выходим за границы списка страниц.
        current_page = max(0, min(current_page, total_pages - 1))

        start_index = current_page * COLLECTIONS_PER_PAGE
        end_index = min(
            start_index + COLLECTIONS_PER_PAGE,
            total_collections,
        )
        collections_on_page = sorted_collection_names[start_index:end_index]

        keyboard = []

        for col_name in collections_on_page:
            ids = collections_data[col_name]
            total_in_col = sum(
                1
                for cid, cdata in CARDS.items()
                if (cdata.get("collection") or "").strip() == col_name
            )
            owned_unique = len(ids)
            btn_text = f"{col_name} ({owned_unique}/{total_in_col})"
            short_token = COLLECTION_SHORT_MAP.get(col_name, col_name)
            callback_data_for_button = f"moba_view_col_{short_token}_0"

            keyboard.append([
                InlineKeyboardButton(
                    btn_text,
                    callback_data=callback_data_for_button,
                )
            ])

        pagination_buttons = []

        if current_page > 0:
            pagination_buttons.append(
                InlineKeyboardButton(
                    "< Назад",
                    callback_data=f"moba_collections_page_{current_page - 1}",
                )
            )

        if total_pages > 1:
            pagination_buttons.append(
                InlineKeyboardButton(
                    f"{current_page + 1}/{total_pages}",
                    callback_data="ignore_me",
                )
            )

        if current_page < total_pages - 1:
            pagination_buttons.append(
                InlineKeyboardButton(
                    "Вперед >",
                    callback_data=f"moba_collections_page_{current_page + 1}",
                )
            )

        if pagination_buttons:
            keyboard.append(pagination_buttons)

        keyboard.append([
            InlineKeyboardButton(
                "< Назад к картам",
                callback_data="moba_my_cards",
            )
        ])

        text = (
            "❤️‍🔥 <b>Ваши коллекции</b>"
            "<blockquote>Выберите коллекцию для просмотра</blockquote>"
        )

        if total_pages > 1:
            text += f"<i>Страница {current_page + 1} из {total_pages}</i>"

    rich_html = text + inline_rows_to_rich_html(keyboard)

    result = await edit_rich_message(
        bot_token=context.bot.token,
        chat_id=chat_id,
        message_id=message_id,
        html_content=rich_html,
    )

    if result is not None:
        NOTEBOOK_MENU_OWNERSHIP[(chat_id, message_id)] = user_id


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
        keyboard_buttons = [
            [InlineKeyboardButton("✨ По очкам", callback_data="top_points"),
             InlineKeyboardButton("🃏 По количеству карт", callback_data="top_cards")],
            [InlineKeyboardButton("< Назад", callback_data="top_main")]]
    elif query.data == "top_category_game":
        text = "🏆 <b>Рейтинг игроков (Ранг)</b>"
        keyboard_buttons = [
            [InlineKeyboardButton("🌟 Топ сезона", callback_data="top_stars_season"),
             InlineKeyboardButton("🌍 За все время", callback_data="top_stars_all")],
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
            await context.bot.send_message(chat_id=query.from_user.id, text=text, reply_markup=reply_markup,
                                           parse_mode=ParseMode.HTML)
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
        text = (
            f"🪬 <b>Карты редкости {rarity}</b>\n\n"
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
            await context.bot.send_message(
                chat_id=query.message.chat_id,
                text=text,
                reply_markup=InlineKeyboardMarkup(keyboard),
                parse_mode=ParseMode.HTML)
        return
    await _moba_send_filtered_card(query, context, filtered, index, back_cb="moba_my_cards")



def access_required(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        return await func(update, context, *args, **kwargs)

    return wrapper

#7.красиво форматирует время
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
    max_attempts = 6
    for attempt in range(1, max_attempts + 1):
        try:
            return psycopg2.connect(DATABASE_URL)
        except psycopg2.OperationalError as e:
            err_text = str(e).lower()
            is_waking_up = "starting up" in err_text or "connection refused" in err_text
            if is_waking_up and attempt < max_attempts:
                logger.warning(
                    "БД просыпается/перезапускается (попытка %s/%s), жду 1 сек...",
                    attempt,
                    max_attempts,
                )
                time.sleep(1)
                continue
            logger.error(f"Ошибка подключения к базе данных PostgreSQL: {e}", exc_info=True)
            raise
        except Error as e:
            logger.error(f"Ошибка подключения к базе данных PostgreSQL: {e}", exc_info=True)
            raise
def swap_my_bot_user_id():
    """Разовая миграция: назначает Создателю bot_user_id = 1 (с рокировкой, если занят)."""
    target_admin_tg_id = 2123680656
    desired_id = 1
    my_fallback_old_id = 30

    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            # 1. Узнаем текущий bot_user_id админа
            cur.execute(
                "SELECT bot_user_id FROM moba_users WHERE user_id = %s;",
                (target_admin_tg_id,)
            )
            row = cur.fetchone()
            if not row:
                logger.warning("swap_my_bot_user_id: Профиль создателя не найден в moba_users.")
                return

            current_admin_bot_id = row[0]
            if current_admin_bot_id == desired_id:
                logger.info("swap_my_bot_user_id: У создателя уже установлен bot_user_id = 1.")
                return

            # Если у админа в базе было пусто или другое число, берем его или fallback 30
            old_id_to_give = current_admin_bot_id if current_admin_bot_id is not None else my_fallback_old_id

            # 2. Проверяем, кто сейчас занимает bot_user_id = 1
            cur.execute(
                "SELECT user_id FROM moba_users WHERE bot_user_id = %s;",
                (desired_id,)
            )
            occupant = cur.fetchone()

            if occupant:
                occupant_tg_id = occupant[0]
                if occupant_tg_id != target_admin_tg_id:
                    logger.info(
                        "swap_my_bot_user_id: ID 1 занят пользователем %s. Выполняем обмен на %s.",
                        occupant_tg_id, old_id_to_give
                    )
                    # Временный сдвиг во избежание UNIQUE конфликта
                    cur.execute(
                        "UPDATE moba_users SET bot_user_id = -999 WHERE user_id = %s;",
                        (occupant_tg_id,)
                    )
                    # Ставим админу 1
                    cur.execute(
                        "UPDATE moba_users SET bot_user_id = %s WHERE user_id = %s;",
                        (desired_id, target_admin_tg_id)
                    )
                    # Отдаем освобожденный ID предыдущему владельцу
                    cur.execute(
                        "UPDATE moba_users SET bot_user_id = %s WHERE user_id = %s;",
                        (old_id_to_give, occupant_tg_id)
                    )
            else:
                # Номер 1 свободен — просто забираем его
                logger.info("swap_my_bot_user_id: ID 1 свободен. Назначаем создателю.")
                cur.execute(
                    "UPDATE moba_users SET bot_user_id = %s WHERE user_id = %s;",
                    (desired_id, target_admin_tg_id)
                )

        conn.commit()
        logger.info("swap_my_bot_user_id: Успешно применен bot_user_id = 1 для создателя.")
    except Exception as e:
        conn.rollback()
        logger.error(f"swap_my_bot_user_id: Ошибка при смене bot_user_id: {e}", exc_info=True)
    finally:
        conn.close()

def init_db():
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        # 1. Создаем базовые таблицы пользователей

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS moba_users (
                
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
                last_weekly_reset TIMESTAMP WITH TIME ZONE
            );
        """)
        cursor.execute("""ALTER TABLE moba_users   ADD COLUMN IF NOT EXISTS server TEXT;  """)
        cursor.execute("ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS vseregnyt INTEGER DEFAULT 0;")
        cursor.execute("ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS season_reg_success INTEGER DEFAULT 0;")

        
        cursor.execute("""
        ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS vseregnyt INTEGER DEFAULT 0;
        ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS season_reg_success INTEGER DEFAULT 0;
        
            CREATE TABLE IF NOT EXISTS moba_season_history (
                id SERIAL PRIMARY KEY,
                user_id BIGINT,
                season_id TEXT,
                total_games INTEGER,
                wins INTEGER,
                final_rank TEXT
            );
        """)


        # Добавляем поля для отслеживания римских сезонов
        cursor.execute("""
            INSERT INTO system_settings (key, value) 
            VALUES ('roman_season_counter', '0')
            ON CONFLICT (key) DO NOTHING;
        """)
        cursor.execute("""
            INSERT INTO system_settings (key, value) 
            VALUES ('current_active_display_season_id', '1/2 SEASON')
            ON CONFLICT (key) DO NOTHING;
        """)
        cursor.execute("""
            INSERT INTO system_settings (key, value) 
            VALUES ('last_monthly_trigger_season', '')
            ON CONFLICT (key) DO NOTHING;
        """)

        conn.commit()
        logger.info("База данных успешно проинициализирована без дубликатов.")

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS moba_season_history (
                id SERIAL PRIMARY KEY,
                user_id BIGINT,
                season_id TEXT,
                total_games INTEGER,
                wins INTEGER,
                final_rank TEXT
            );
        """)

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
                diamonds INTEGER
            );
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS user_favorite_cards (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                collection_type TEXT NOT NULL,
                card_id INTEGER NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE (user_id, collection_type, card_id)
            );
        """)


        
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS system_settings (
                key TEXT PRIMARY KEY,
                value TEXT
            );
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS global_banned_users (
                user_id BIGINT PRIMARY KEY,
                reason TEXT,
                banned_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
            );
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS moba_chat_activity (
                chat_id BIGINT,
                user_id BIGINT,
                last_activity TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (chat_id, user_id)
            );
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS star_payments (
                charge_id TEXT PRIMARY KEY,
                user_id BIGINT NOT NULL,
                payload TEXT NOT NULL,
                total_amount INTEGER NOT NULL,
                currency TEXT NOT NULL,
                refunded BOOLEAN NOT NULL DEFAULT FALSE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                refunded_at TIMESTAMPTZ
            )
        """)


        
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS pref_permissions (
                chat_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                PRIMARY KEY (chat_id, user_id)
            );
        """)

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
                obtained_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
            );
        """)

        # 2. Таблицы для Евангелие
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
                username_cached TEXT
            );
        """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_gospel_users_piety ON gospel_users (total_piety_score DESC);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_gospel_users_prayers ON gospel_users (prayer_count DESC);")

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS gospel_chat_activity (
                user_id BIGINT NOT NULL,
                chat_id BIGINT NOT NULL,
                prayer_count INTEGER DEFAULT 0,
                total_piety_score REAL DEFAULT 0,
                PRIMARY KEY (user_id, chat_id)
            );
        """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_gospel_chat_activity_chat_id ON gospel_chat_activity (chat_id);")

        # 3. Дополнительные таблицы (Браки, Лависки, Муты)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS laviska_users (
                user_id BIGINT PRIMARY KEY,
                username TEXT,
                data JSONB NOT NULL DEFAULT '{}'::jsonb,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
                updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
            );
        """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_laviska_users_username ON laviska_users (username);")

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS marriage_users (
                user_id BIGINT PRIMARY KEY,
                username TEXT,
                first_name TEXT,
                last_name TEXT,
                updated_at TIMESTAMP WITH TIME ZONE,
                last_message_in_group_at TIMESTAMP WITH TIME ZONE NULL
            );
        """)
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
                UNIQUE(initiator_id, target_id)
            );
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS muted_users (
                user_id BIGINT NOT NULL,
                chat_id BIGINT NOT NULL,
                mute_until TIMESTAMP WITH TIME ZONE,
                PRIMARY KEY (user_id, chat_id)
            );
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS banned_users (
                user_id BIGINT NOT NULL,
                chat_id BIGINT NOT NULL,
                PRIMARY KEY (user_id, chat_id)
            );
        """)

        # 4. Проверяем и добавляем новые колонки в moba_users, если их нет
        cursor.execute("""
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS luck_active INTEGER DEFAULT 0;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS protection_active INTEGER DEFAULT 0;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS last_daily_reset TIMESTAMP WITH TIME ZONE;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS last_weekly_reset TIMESTAMP WITH TIME ZONE;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS shop_last_reset TIMESTAMP WITH TIME ZONE DEFAULT NOW();
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS bought_booster_today INTEGER DEFAULT 0;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS bought_luck_week INTEGER DEFAULT 0;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS bought_protection_week INTEGER DEFAULT 0;
            ALTER TABLE moba_users ADD COLUMN IF NOT EXISTS pending_boosters INTEGER DEFAULT 0;
        """)

        # 5. Перенос старых данных (корректировка звезд)
        cursor.execute("""
            UPDATE moba_users 
            SET stars_all_time = stars 
            WHERE stars_all_time = 0 OR stars_all_time IS NULL;
        """)

        # 6. Триггер для обновления времени активности
        cursor.execute("""
            CREATE OR REPLACE FUNCTION update_last_activity_timestamp()
            RETURNS TRIGGER AS $$
            BEGIN
               NEW.last_activity = CURRENT_TIMESTAMP;
               RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;
        """)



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
                UNIQUE (season_id, user_id)
            );
        """)



        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_moba_season_history_user
            ON moba_season_history (user_id, id DESC)
        """)




        
        cursor.execute("""
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'update_moba_chat_activity_timestamp') THEN
                    CREATE TRIGGER update_moba_chat_activity_timestamp
                    BEFORE UPDATE ON moba_chat_activity
                    FOR EACH ROW
                    EXECUTE FUNCTION update_last_activity_timestamp();
                END IF;
            END
            $$;
        """)

        conn.commit()
        swap_my_bot_user_id()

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
    if not chat_id or chat_id > 0:  # Не регистрируем в личке (chat_id > 0 для лички обычно)
        return

    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            sql = """
                INSERT INTO moba_chat_activity (chat_id, user_id, last_activity)
                VALUES (%s, %s, CURRENT_TIMESTAMP)
                ON CONFLICT (chat_id, user_id) DO UPDATE
                SET last_activity = CURRENT_TIMESTAMP;
            """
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

        # Обновляем или вставляем запись для чата
        cursor.execute('''
            INSERT INTO gospel_chat_activity (user_id, chat_id, prayer_count, total_piety_score)
            VALUES (%s, %s, 1, %s)
            ON CONFLICT (user_id, chat_id) DO UPDATE SET
                prayer_count = gospel_chat_activity.prayer_count + 1,
                total_piety_score = gospel_chat_activity.total_piety_score + %s
        ''', (user_id, chat_id, gained_piety, gained_piety))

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
                  AND gca.chat_id = %s
            )
            AND gu.gospel_found = TRUE -- Только те, кто нашел Евангелие
            ORDER BY {order_clause}
            LIMIT %s
        """, (chat_id, limit))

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
                (user_id, collection_type, card_id),
            )
            return cur.fetchone() is not None
    finally:
        if conn:
            conn.close()


def toggle_favorite_card(user_id: int, collection_type: str, card_id: int) -> bool:
    """Переключает избранное: возвращает True, если карта добавлена, False если удалена."""
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute(
                """
                DELETE FROM user_favorite_cards
                WHERE user_id = %s AND collection_type = %s AND card_id = %s
                """,
                (user_id, collection_type, card_id),
            )
            if cur.rowcount > 0:
                conn.commit()
                return False

            cur.execute(
                """
                INSERT INTO user_favorite_cards (user_id, collection_type, card_id)
                VALUES (%s, %s, %s)
                ON CONFLICT (user_id, collection_type, card_id) DO NOTHING
                """,
                (user_id, collection_type, card_id),
            )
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
            cur.execute(
                """
                SELECT collection_type, card_id
                FROM user_favorite_cards
                WHERE user_id = %s
                ORDER BY created_at ASC, id ASC
                """,
                (user_id,),
            )
            return [dict(r) for r in cur.fetchall()]
    finally:
        if conn:
            conn.close()


def get_user_favorites_count(user_id: int) -> int:
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM user_favorite_cards WHERE user_id = %s",
                (user_id,),
            )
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
            WHERE user_id = %s
        ''', (gained_piety, last_prayer_time, user_id))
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
            WHERE user_id = %s
        ''', (cursed_until, user_id))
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
            ON CONFLICT (user_id) DO NOTHING
        ''', (user_id, False, False, first_name, username))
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
        cursor.execute('''
            UPDATE gospel_users SET first_name_cached = %s, username_cached = %s WHERE user_id = %s
        ''', (first_name, username, user_id))
        conn.commit()
    except psycopg2.Error as e:
        logger.error(f"Ошибка при обновлении кэшированных данных пользователя {user_id} в gospel_game.db: {e}",
                     exc_info=True)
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
            # Убедимся, что числовые поля всегда возвращаются как числа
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


def update_gospel_game_user_data(user_id: int, prayer_count: int, total_piety_score: float, last_prayer_time: datetime,
                                 cursed_until: Optional[datetime], gospel_found: bool, first_name_cached: str,
                                 username_cached: Optional[str]):
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute(
            '''UPDATE gospel_users SET prayer_count = %s, total_piety_score = %s, last_prayer_time = %s, cursed_until = %s, gospel_found = %s, first_name_cached = %s, username_cached = %s WHERE user_id = %s''',
            (prayer_count, total_piety_score, last_prayer_time, cursed_until, gospel_found, first_name_cached,
             username_cached, user_id))
        conn.commit()
    except psycopg2.Error as e:
        logger.error(f"Ошибка при обновлении данных пользователя {user_id} в gospel_game.db: {e}", exc_info=True)
    finally:
        if conn:
            conn.close()


async def find_gospel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.message.from_user
    user_id = user.id
    await asyncio.to_thread(update_gospel_game_user_cached_data, user.id, user.first_name, user.username)
    user_data = await asyncio.to_thread(get_gospel_game_user_data, user_id)
    if user_data and user_data['gospel_found']:
        await update.message.reply_text("Вы уже нашли Евангелие. Отправляйтесь на службу!")
        return
    if not user_data:
        await asyncio.to_thread(add_gospel_game_user, user_id, user.first_name, user.username)
        user_data = await asyncio.to_thread(get_gospel_game_user_data, user_id)
        if not user_data:
            await update.message.reply_text("Ошибка инициализации данных. Попробуйте позже.")
            return
    last_prayer_time_obj = user_data['last_prayer_time'] if user_data.get('last_prayer_time') else None
    cursed_until_obj = user_data['cursed_until'] if user_data.get('cursed_until') else None
    await asyncio.to_thread(update_gospel_game_user_data, user_id,
                            user_data['prayer_count'],
                            user_data['total_piety_score'],
                            last_prayer_time_obj,
                            cursed_until_obj,
                            True,  # Gospel found
                            user.first_name, user.username)
    await update.message.reply_text(
        "Успех! ✨\nВаши реликвии у вас в руках!\n\nВам открылась возможность:\n⛩️ «мольба» — ходить на службу\n📜«Евангелие» — смотреть свои Евангелие\n📃 «Топ Евангелий» — и следить за вашими успехами!\nЖелаем удачи! 🍀")


async def prayer_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.message.from_user
    user_id = user.id
    chat_id = update.effective_chat.id
    await asyncio.to_thread(update_gospel_game_user_cached_data, user.id, user.first_name, user.username)
    user_data = await asyncio.to_thread(get_gospel_game_user_data, user_id)
    if not user_data or not user_data['gospel_found']:
        await update.message.reply_text(
            "⛩️ Для того чтоб ходить на службу вам нужно найти важные реликвии — книги Евангелие \n\n"
            "Возможно если вы взовете к помощи, вы обязательно ее получите \n\n"
            "📜 «Найти Евангелие» — кто знает, может так у вас получится…🤫")
        return
    current_time = datetime.now(timezone.utc)
    cursed_until = user_data['cursed_until']
    if cursed_until and current_time < cursed_until:
        remaining_time = cursed_until - current_time
        hours = int(remaining_time.total_seconds() // 3600)
        minutes = int((remaining_time.total_seconds() % 3600) // 60)
        await update.message.reply_text(
            f'У вас бесноватость 👹\n<blockquote>📿 Вы не сможете молиться еще {hours} часа(ов), {minutes} минут(ы). </blockquote> ',
            parse_mode=ParseMode.HTML)
        return
    is_friday = current_time.weekday() == 4
# Ночной промежуток пересекает полночь.
    is_early_morning = current_time.hour >= 21 or current_time.hour < 1
    if (is_friday or is_early_morning) and random.random() < 0.08:
        cursed_until_new = current_time + timedelta(hours=8)
        await asyncio.to_thread(update_curse_db, user_id, cursed_until_new)
        await update.message.reply_text(
            "У вас бесноватость 👹. Похоже вашу мольбу услышал кое-кто….другой\n<blockquote>📿 Вы пока не можете молиться.</blockquote>",
            parse_mode=ParseMode.HTML)
        return
    last_prayer_time = user_data['last_prayer_time']
    if last_prayer_time and current_time < last_prayer_time + timedelta(hours=1):
        remaining_time = (last_prayer_time + timedelta(hours=1)) - current_time
        minutes = int(remaining_time.total_seconds() // 60)
        seconds = int(remaining_time.total_seconds() % 60)
        await update.message.reply_text(
            f'...Похоже никто не слышит вашей мольбы\n<blockquote>📿 Попробуйте прийти на службу через {minutes} минут(ы) и {seconds} секунд(ы).</blockquote>',
            parse_mode=ParseMode.HTML)
        return
    gained_piety = round(random.uniform(1, 20) / 2, 1)
    await asyncio.to_thread(update_piety_and_prayer_db, user_id, gained_piety, current_time)
    if update.effective_chat.type in ['group', 'supergroup']:
        await asyncio.to_thread(update_piety_and_prayer_db_chat, user_id, chat_id, gained_piety)
    await update.message.reply_text(
        f'⛩️ Ваши мольбы были услышаны! \n<blockquote>✨ Набожность +{gained_piety}</blockquote>',
        parse_mode=ParseMode.HTML)


async def _get_leaderboard_message(context: ContextTypes.DEFAULT_TYPE, chat_id: int, view: str, scope: str,
                                   page: int = 1) -> Tuple[
    str, InlineKeyboardMarkup]:
    limit = PAGE_SIZE  # Для глобального топа
    if scope == 'chat':
        # Для чата показываем только топ-10 или топ-20, чтобы не загромождать
        limit = 20
        leaderboard_data = await asyncio.to_thread(get_gospel_leaderboard_by_chat, chat_id, view, limit)
        # ИЗМЕНЕННЫЙ ТЕКСТ ДЛЯ ЧАТ-ТОПА:
        title = (f"⛩️ Топ {'услышанных молитв:' if view == 'prayers' else 'самых набожных:'}\n"
                 f"<i>\n*Чтобы ваше имя высветилось в «топ чата», вам нужно совершить хотя бы одну молитву в этом чате</i>")
    elif scope == 'global':
        leaderboard_data = await asyncio.to_thread(get_gospel_leaderboard_global, view)
        title = f"🪐 Общий топ {'услышанных молитв:' if view == 'prayers' else 'самых набожных:'}"
    else:
        return "Неверная область топа.", InlineKeyboardMarkup([])
    total_users = len(leaderboard_data)
    # Логика пагинации только для глобального топа (если нужно)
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
    # --- Кнопки переключения ---

    # 1. Кнопки переключения вида (Молитвы/Набожность)
    switch_view_button = InlineKeyboardButton(
        "✨ Набожность" if view == 'prayers' else "📿 Молитвы",
        callback_data=f"gospel_top_{'piety' if view == 'prayers' else 'prayers'}_scope_{scope}_page_1"
    )
    # 2. Кнопка переключения области (Чат/Глобальный)
    if scope == 'chat':
        # Если мы в чате, предлагаем перейти в глобальный топ
        scope_button = InlineKeyboardButton("🪐 Общий Топ", callback_data=f"gospel_top_{view}_scope_global_page_1")
        keyboard_buttons.append([scope_button, switch_view_button])
    else:  # scope == 'global'
        # Если мы в глобальном топе, предлагаем вернуться к чату (если чат-ID известен)
        scope_button = InlineKeyboardButton("🏠 Топ чата", callback_data=f"gospel_top_{view}_scope_chat_page_1")
        keyboard_buttons.append([scope_button, switch_view_button])

        # 3. Кнопки пагинации (только для глобального топа)
        if total_pages > 1:
            nav_row = []
            if page > 1:
                nav_row.append(
                    InlineKeyboardButton("< Назад", callback_data=f"gospel_top_{view}_scope_global_page_{page - 1}"))
            nav_row.append(InlineKeyboardButton(f"{page}/{total_pages}", callback_data="ignore_page_num"))
            if page < total_pages:
                nav_row.append(
                    InlineKeyboardButton("Вперед >>", callback_data=f"gospel_top_{view}_scope_global_page_{page + 1}"))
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
        await update.message.reply_text(
            "⛩️ Для того чтоб просмотреть топ, вам нужно найти важные реликвии — книги Евангелие \n\n"
            "Возможно если вы взовете к помощи, вы обязательно ее получите \n\n"
            "📜 «Найти Евангелие» — кто знает, может так у вас получится…🤫"
        )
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

    # Получаем список уже собранных карточек
    owned_card_ids_set = set(user_data["cards"].keys())
    all_card_ids_set = set(str(i) for i in range(1, NUM_PHOTOS + 1))
    new_card_ids_available = list(all_card_ids_set - owned_card_ids_set)

    # Решаем кто выпадет: если у пользователя есть крутки -> потребляем 1 и даём гарантированно новую (если есть новые)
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
            await update.message.reply_text(
                "<b>Вы потратили жетон и получили уникальную карточку!</b>\n"
                "<blockquote>Ожидание следующей карты снижено до 10 минут!</blockquote>\n"
                f"<b>{old_spins} 🧧 &gt;&gt; {new_spins} 🧧</b>",
                parse_mode=ParseMode.HTML,
            )
        else:
            chosen_card_id = int(random.choice(list(owned_card_ids_set))) if owned_card_ids_set else random.choice(
                range(1, NUM_PHOTOS + 1))
            await update.message.reply_text(
                "<b>У вас уже есть все карточки!</b>\n"
                f"<blockquote>Вы потратили жетон, вам начислены {REPEAT_CRYSTALS_BONUS} 🧩 фрагментов.\n"
                "Ожидание следующей карты снижено до 10 минут!</blockquote>\n"
                f"<b>{old_spins} 🧧 &gt;&gt; {new_spins} 🧧</b>",
                parse_mode=ParseMode.HTML,
            )

    else:
        user_data["last_spin_time"] = current_time
        user_data["last_spin_cooldown"] = COOLDOWN_SECONDS  # 3 часа

        if new_card_ids_available and owned_card_ids_set:
            if random.random() < 0.8:  # 80% шанс на новую, если есть новые и старые
                chosen_card_id = int(random.choice(new_card_ids_available))
                is_new_card = True
            else:
                chosen_card_id = int(random.choice(list(owned_card_ids_set)))
        elif new_card_ids_available:  # только новые
            chosen_card_id = int(random.choice(new_card_ids_available))
            is_new_card = True
        elif owned_card_ids_set:  # всё собрано
            chosen_card_id = int(random.choice(list(owned_card_ids_set)))
        else:  # совсем пусто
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
        caption_suffix_actual = (
            "\n<blockquote>Вкладыши Love is… появились в конце 1960-х из личных "
            "зарисовок Ким Гроув, которые она рисовала для своего возлюбленного Роберта</blockquote>"
        )
    else:
        user_data["cards"][card_id_str] = user_data["cards"].get(card_id_str, 0) + 1
        user_data["crystals"] += REPEAT_CRYSTALS_BONUS
        caption_suffix_actual = ( 
            "\n<blockquote>Вкладыши Love is… появились в конце 1960-х из личных "
            "зарисовок Ким Гроув, которые она рисовала для своего возлюбленного Роберта</blockquote>"
            f"\n<b>Вы получили {REPEAT_CRYSTALS_BONUS} 🧩 фрагментов за повторку!</b>")
        
    photo_path = PHOTO_DETAILS[chosen_card_id]["path"]
    base_caption = html.escape(PHOTO_DETAILS[chosen_card_id]["caption"])
    caption = base_caption + caption_suffix_actual

    try:
        with open(photo_path, "rb") as photo_file:
            await update.message.reply_photo(
                photo=photo_file,
                caption=caption,
                parse_mode=ParseMode.HTML,
            )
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
        # Получаем текущие данные
        cursor.execute("SELECT data FROM laviska_users WHERE user_id = %s", (user_id,))
        row = cursor.fetchone()
        if not row:
            initial_data = {
                "username": new_data.get("username", "unknown"),
                "cards": {}, "crystals": 0, "spins": 0, "last_spin_time": 0,
                "last_spin_cooldown": COOLDOWN_SECONDS, "current_collection_view_index": 0,
                "achievements": []
            }
            initial_data.update(new_data)  # Добавляем новые данные
            cursor.execute(
                """INSERT INTO laviska_users (user_id, username, data, updated_at) VALUES (%s, %s, %s, NOW())
                   ON CONFLICT (user_id) DO UPDATE SET username = EXCLUDED.username, data = EXCLUDED.data, updated_at = NOW()""",
                (user_id, initial_data.get("username"), json.dumps(initial_data))
            )
        else:
            existing_data = row['data']
            existing_data.update(new_data)
            cursor.execute(
                """UPDATE laviska_users SET data = %s, username = %s, updated_at = NOW() WHERE user_id = %s""",
                (json.dumps(existing_data), existing_data.get("username", "unknown"), user_id)
            )
        conn.commit()
    except psycopg2.Error as e:
        logger.error(f"Ошибка при обновлении данных пользователя Лависки {user_id}: {e}", exc_info=True)
    finally:
        if conn:
            conn.close()

async def handle_cards_col_loveis(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    """Открывает просмотр вкладышей Love is с динамической кнопкой возврата."""
    query = update.callback_query
    if not query or not query.from_user:
        return

    user_id = query.from_user.id
    chat_id = query.message.chat_id
    message_id = query.message.message_id

    # Проверка владельца меню
    owner_id = NOTEBOOK_MENU_OWNERSHIP.get((chat_id, message_id))
    if owner_id is not None and owner_id != user_id:
        await query.answer("Это меню другого игрока.", show_alert=True)
        return

    await query.answer()

    # Разбираем callback вида: cards_col_loveis_0_from_notebook или cards_col_loveis_0_from_cards
    data = query.data or ""
    index = 0
    source = "cards"  # по умолчанию возврат в карты

    if "_from_" in data:
        base_part, src = data.rsplit("_from_", 1)
        source = src  # 'notebook' или 'cards'
        if "_" in base_part and base_part.rsplit("_", 1)[-1].isdigit():
            index = int(base_part.rsplit("_", 1)[-1])
    elif "_" in data and data.rsplit("_", 1)[-1].isdigit():
        index = int(data.rsplit("_", 1)[-1])

    username = query.from_user.username or query.from_user.first_name or str(user_id)
    user_data = await asyncio.to_thread(get_user_data, user_id, username)
    cards_dict = (user_data or {}).get("cards", {})

    owned_ids = sorted([
        int(cid) for cid, qty in cards_dict.items()
        if qty > 0 and str(cid).isdigit() and int(cid) in PHOTO_DETAILS
    ])

    if not owned_ids:
        await query.answer("У вас пока нет вкладышей Love is…", show_alert=True)
        return

    index = max(0, min(index, len(owned_ids) - 1))
    card_id = owned_ids[index]
    count = cards_dict.get(str(card_id), 1)

    photo_path = PHOTO_DETAILS[card_id]["path"]
    raw_caption = PHOTO_DETAILS[card_id].get("caption", "❤️‍🔥 LOVE IS…")

    caption = (
        f"{html.escape(raw_caption)}\n\n"
        f"<blockquote>Таких вкладышей: <b>{count} шт.</b>\n"
        f"Вкладыш {index + 1} из {len(owned_ids)}</blockquote>"
    )

    # Статус избранного
    is_fav = await asyncio.to_thread(is_card_favorite, user_id, "love", card_id)
    heart_icon = "❤️" if is_fav else "🤍"

    # Стрелочки листания с сохранением источника перехода (_from_{source})
    nav = []
    if index > 0:
        nav.append(
            InlineKeyboardButton("<", callback_data=f"cards_col_loveis_{index - 1}_from_{source}")
        )
    nav.append(InlineKeyboardButton(heart_icon, callback_data=f"fav_t:love:{card_id}"))
    if index < len(owned_ids) - 1:
        nav.append(
            InlineKeyboardButton(">", callback_data=f"cards_col_loveis_{index + 1}_from_{source}")
        )

    # Динамическая кнопка «Назад»:
    if source == "notebook":
        back_button = InlineKeyboardButton("« Блокнот", callback_data="back_to_main_collection")
    else:
        back_button = InlineKeyboardButton("⬅️ К коллекциям", callback_data="moba_my_cards")

    keyboard = [
        nav,
        [
            InlineKeyboardButton(f"{index + 1}/{len(owned_ids)}", callback_data="moba_ignore"),
            back_button,
        ],
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    try:
        if query.message and query.message.photo:
            with open(photo_path, "rb") as ph:
                await query.edit_message_media(
                    media=InputMediaPhoto(media=ph, caption=caption, parse_mode=ParseMode.HTML),
                    reply_markup=reply_markup,
                )
        else:
            try:
                await query.message.delete()
            except Exception:
                pass

            thread_id = getattr(query.message, "message_thread_id", None)
            with open(photo_path, "rb") as ph:
                new_msg = await context.bot.send_photo(
                    chat_id=chat_id,
                    message_thread_id=thread_id,
                    photo=ph,
                    caption=caption,
                    reply_markup=reply_markup,
                    parse_mode=ParseMode.HTML,
                )
            NOTEBOOK_MENU_OWNERSHIP[(new_msg.chat_id, new_msg.message_id)] = user_id

    except FileNotFoundError:
        logger.error(f"Файл фото Love is не найден: {photo_path}")
        await query.answer("Фото карточки не найдено на сервере.", show_alert=True)
    except Exception as e:
        logger.exception("Ошибка при отображении карточки Love is: %s", e)

async def _open_love_is_menu(
    user_id: int,
    username: str,
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    message_thread_id: int | None = None,
    query: CallbackQuery | None = None,
):
    """Генерирует фотокарточку блокнота Love is (1280x720) и отправляет её с кнопками."""
    user_data = await asyncio.to_thread(get_user_data, user_id, username)
    moba_user = await asyncio.to_thread(get_moba_user, user_id)

    cards_count = len((user_data or {}).get("cards", {}))
    spins = (user_data or {}).get("spins", 0) or 0
    crystals = (user_data or {}).get("crystals", 0) or 0

    # UID пользователя
    bot_uid = (moba_user or {}).get("bot_user_id")
    uid_str = str(bot_uid).zfill(4) if bot_uid is not None else str(user_id)[-4:]

    # Никнейм
    nickname = (moba_user or {}).get("nickname") or username or "Игрок"

    # Высшее звание из достижений
    user_achs = set((user_data or {}).get("achievements", []))
    title = "Без звания"
    for ach in reversed(ACHIEVEMENTS):
        if ach["id"] in user_achs:
            raw_title = ach.get("name", "").split("\n")[0]
            if "«" in raw_title and "»" in raw_title:
                title = raw_title[raw_title.find("«") : raw_title.rfind("»") + 1]
            else:
                title = raw_title
            break

    # Загружаем аватар пользователя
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

    # Генерируем картинку 1280x720 через Pillow
    card_buf = await asyncio.to_thread(
        build_loveis_card_image,
        avatar_bytes=avatar_bytes,
        nickname=nickname,
        uid_str=uid_str,
        title=title,
        cards_count=cards_count,
        total_cards=NUM_PHOTOS,
        spins=spins,
        crystals=crystals,
    )

    caption = (
        f"📙 <b>Блокнот Love is…</b>\n"
        f"<blockquote>🔖 Собрано вкладышей: <b>{cards_count}/{NUM_PHOTOS}</b>\n"
        f"🧧 Жетоны: <b>{spins}</b>\n 🧩 Фрагменты: <b>{crystals}</b></blockquote>"
    )

    keyboard = [[ InlineKeyboardButton(callback_data="cards_col_loveis_0_from_notebook",)],
        [InlineKeyboardButton("🌙 Достижения", callback_data="show_achievements"),
            InlineKeyboardButton("🧧 Жетоны", callback_data="buy_spins"),],]

    reply_markup = InlineKeyboardMarkup(keyboard)

    # 1. Если сообщение уже было с фото — бесшовно обновляем картинку
    if query and query.message and query.message.photo:
        card_buf.seek(0)
        await query.edit_message_media(
            media=InputMediaPhoto(media=card_buf, caption=caption, parse_mode=ParseMode.HTML),
            reply_markup=reply_markup,
        )
        NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = user_id

    # 2. Если пришли из текста или вызвали команду словом «блокнот»
    else:
        if query and query.message:
            try:
                await query.message.delete()
            except Exception:
                pass

        card_buf.seek(0)
        new_msg = await context.bot.send_photo(
            chat_id=chat_id,
            message_thread_id=message_thread_id,
            photo=card_buf,
            caption=caption,
            reply_markup=reply_markup,
            parse_mode=ParseMode.HTML,
        )
        NOTEBOOK_MENU_OWNERSHIP[(new_msg.chat_id, new_msg.message_id)] = user_id

async def show_love_is_menu(update_or_query, context: ContextTypes.DEFAULT_TYPE):
    """Вызывается при вводе команды «блокнот» или нажатии show_love_is_menu."""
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

    await _open_love_is_menu(
        user_id=user_id,
        username=username,
        context=context,
        chat_id=chat_id,
        message_thread_id=thread_id,
        query=query,
    )


async def edit_to_love_is_menu(
    update_or_query,
    context: ContextTypes.DEFAULT_TYPE,
):
    """Возвращает пользователя в меню блокнота Love is."""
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

    await _open_love_is_menu(
        user_id=user_id,
        username=username,
        context=context,
        chat_id=chat_id,
        message_thread_id=query.message.message_thread_id,
        query=query,
    )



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
        f" Таких карт у вас - {card_count}"
    )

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
            await query.edit_message_media(
                media=InputMediaPhoto(media=ph, caption=caption_text),
                reply_markup=reply_markup,
            )
        NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = user_id
    except BadRequest as e:
        logger.warning(f"Failed to edit message media for card view: {e}. Sending new message.", exc_info=True)
        try:
            with open(photo_path, "rb") as ph:
                msg = await query.bot.send_photo(
                    chat_id=query.message.chat_id,
                    photo=ph,
                    caption=caption_text,
                    reply_markup=reply_markup,
                )
            NOTEBOOK_MENU_OWNERSHIP[(msg.chat_id, msg.message_id)] = user_id
        except Exception as new_send_e:
            logger.error(f"Failed to send new photo for card view after edit failure: {new_send_e}", exc_info=True)
            await query.bot.send_message(
                chat_id=query.from_user.id,
                text="Произошла ошибка при отображении карточки. Пожалуйста, попробуйте еще раз.",
            )
    except Exception as e:
        logger.error(f"Failed to edit message media for card view with unexpected error: {e}", exc_info=True)
        await query.bot.send_message(
            chat_id=query.from_user.id,
            text="Произошла ошибка при отображении карточки. Пожалуйста, попробуйте еще раз.",
        )


async def unified_start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    chat = update.effective_chat
    if chat:
        await asyncio.to_thread(
            remember_broadcast_chat,
            chat.id,
            chat.type,
            chat.title or chat.username or chat.first_name,
        )
    
    if user:
        await asyncio.to_thread(add_gospel_game_user, user.id, user.first_name, user.username)
        await asyncio.to_thread(update_gospel_game_user_cached_data, user.id, user.first_name, user.username)
    chat_url = GROUP_CHAT_INVITE_LINK if GROUP_CHAT_INVITE_LINK else f'https://t.me/{GROUP_USERNAME_PLAIN}'
    keyboard = [[InlineKeyboardButton(f'Чат 💬', url='https://t.me/MobileLegends_chat_mobla'),
                 InlineKeyboardButton('Добавить в группу', url='https://t.me/@ElytraMLbot?startgroup=join')],
                [InlineKeyboardButton('Обновления', url='https://teletype.in/@meonimaw/3Qzuw4zfbwL'),
                 InlineKeyboardButton('Команды ⚙️', callback_data='show_commands')], ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    user_name = user.username or user.first_name or 'друг'
    message_text = (
        f'<b>Привет {user_name}!</b>\n''<blockquote>Это развлекательный бот\nФункционал постоянно пополняется, следи за обновлениями!</blockquote>')
    try:
        if os.path.exists(NOTEBOOK_MENU_IMAGE_PATH):
            data = await asyncio.to_thread(lambda: open(privetstvie, "rb").read())
            bio = io.BytesIO(data)
            bio.name = os.path.basename(privetstvie)
            bio.seek(0)
            await update.effective_message.reply_photo(
                photo=bio,
                caption=message_text,
                parse_mode=ParseMode.HTML,
                reply_markup=reply_markup)
        else:
            logger.error(f"Collection menu image not found: {privetstvie}")
            await update.effective_message.reply_text(
                message_text + "\n\n(Ошибка: фоновая картинка коллекции не найдена)",
                parse_mode=ParseMode.HTML,
                reply_markup=reply_markup)
    except Exception as e:
        logger.exception(f"Error sending collection menu photo: {e}")
        await update.effective_message.reply_text(
            message_text + f"\n\n(Ошибка при отправке фоновой картинки: {e})",
            parse_mode=ParseMode.HTML,
            reply_markup=reply_markup)


async def gospel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.message.from_user
    user_id = user.id

    await asyncio.to_thread(update_gospel_game_user_cached_data, user.id, user.first_name, user.username)
    user_data = await asyncio.to_thread(get_gospel_game_user_data, user_id)

    if not user_data or not user_data['gospel_found']:
        await update.message.reply_text(
            "⛩️ Для того чтоб ходить на службу вам нужно найти важные реликвии — книги Евангелие \n\n"
            "Возможно если вы взовете к помощи, вы обязательно ее получите \n\n"
            "📜 «Найти Евангелие» — кто знает, может так у вас получится…🤫"
        )
        return

    prayer_count = user_data['prayer_count']
    total_piety_score = user_data['total_piety_score']

    await update.message.reply_text(
        f'📜 Ваше евангелие:\n\nМолитвы — {prayer_count}📿\nНабожность — {total_piety_score:.1f} ✨'
    )


async def unified_text_message_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):    
    message = update.effective_message
    if not message or not message.text:
        return

    user = update.effective_user
    chat = update.effective_chat

    # Логируем каждый входящий текст для диагностики групповых тем

    if chat:
        await asyncio.to_thread(
            remember_broadcast_chat,
            chat.id,
            chat.type,
            chat.title or chat.username or chat.first_name,
        )

    if update.message:
        message = update.message
    elif update.edited_message:
        message = update.edited_message
    if not message or not message.text:  # Обрабатываем только текстовые сообщения
        return
    user = message.from_user
    chat_id = message.chat_id
    full_message_text = message.text
    message_text_lower = full_message_text.lower().strip()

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

        elif message_text_lower == "найти евангелие":
            await find_gospel_command(update, context)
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
            await update.effective_message.reply_text(
                COMMAND_LIST_TEXT,
                parse_mode=ParseMode.HTML,)
        return
 # Эта функция отвечает за answer() для кнопки show_commands.
    await query.answer()
    if not isinstance(query.message, Message):
        return
    try:
        if query.message.photo:
            await query.edit_message_caption(
                caption=COMMAND_LIST_TEXT,
                parse_mode=ParseMode.HTML,
                reply_markup=None, )
        else:
            await safe_edit_message_text(query, COMMAND_LIST_TEXT)
    except BadRequest as exc:
        error = str(exc).lower()
        if (
            "message is not modified" in error
            or "message to edit not found" in error):
            return
        raise
def exchange_laviska_spins(user_id: int, spins_to_buy: int):
    """Атомарно обменивает фрагменты на жетоны."""
    conn = None

    try:
        if spins_to_buy not in (1, 5):
            raise ValueError("Некорректное количество жетонов")

        total_cost = SPIN_COST * spins_to_buy
        conn = get_db_connection()

        with conn.cursor(cursor_factory=DictCursor) as cursor:
            cursor.execute(
                "SELECT data FROM laviska_users WHERE user_id = %s FOR UPDATE",
                (user_id,),
            )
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
                return "not_enough", {
                    "crystals": crystals,
                    "cost": total_cost,
                }

            user_data["crystals"] = crystals - total_cost
            user_data["spins"] = spins + spins_to_buy

            cursor.execute(
                """
                UPDATE laviska_users
                SET data = %s, updated_at = NOW()
                WHERE user_id = %s
                """,
                (json.dumps(user_data, ensure_ascii=False), user_id),
            )

        conn.commit()

        return "success", {
            "crystals": user_data["crystals"],
            "spins": user_data["spins"],
        }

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

    # --- БЛОК БЕСПЛАТНЫХ ПОКУПОК ДЛЯ АДМИНИСТРАТОРА ---
    if data and data.startswith("admin_free_"):
        if current_user_id != ADMIN_ID:
            await query.answer("❌ Эта функция доступна только Создателю бота!", show_alert=True)
            return

        payload = data.replace("admin_free_", "")
        user = await asyncio.to_thread(get_moba_user, current_user_id)

        # 1. Бесплатные алмазы
        if payload.startswith("diamonds_"):
            try:
                amount = int(payload.split("_")[1])
                user["diamonds"] += amount
                await asyncio.to_thread(save_moba_user, user)

                await query.edit_message_text(
                    f"🎁 <b>Успешно зачислено!</b>\n\n"
                    f"Вы получили <b>{amount} 💎</b> за 0 ⭐️ (Привилегия Создателя).\n"
                    f"Ваш баланс: <b>{user['diamonds']} 💎</b>",
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🛍 В магазин", callback_data="back_to_shop")]]),
                    parse_mode=ParseMode.HTML
                )
            except Exception as e:
                await query.answer("Ошибка начисления", show_alert=True)

        # 2. Бесплатное БО
        elif payload.startswith("coins_"):
            try:
                amount = int(payload.split("_")[1])
                user["coins"] += amount
                await asyncio.to_thread(save_moba_user, user)

                await query.edit_message_text(
                    f"🎁 <b>Успешно зачислено!</b>\n\n"
                    f"Вы получили <b>{amount} 💰 БО</b> за 0 ⭐️ (Привилегия Создателя).\n"
                    f"Ваш баланс: <b>{user['coins']} БО</b>",
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🛍 В магазин", callback_data="back_to_shop")]]),
                    parse_mode=ParseMode.HTML
                )
            except Exception as e:
                await query.answer("Ошибка начисления", show_alert=True)

        # 3. Бесплатный премиум
        elif payload == "premium_30":
            current_time_utc = datetime.now(timezone.utc)
            if user.get("premium_until") and user["premium_until"] > current_time_utc:
                user["premium_until"] += timedelta(days=30)
            else:
                user["premium_until"] = current_time_utc + timedelta(days=30)

            await asyncio.to_thread(save_moba_user, user)
            await query.edit_message_text(
                "🚀 <b>Premium активирован бесплатно!</b>\n\n"
                "Срок вашего Premium статуса успешно продлен на 30 дней за 0 ⭐️.",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🛍 В магазин", callback_data="back_to_shop")]]),
                parse_mode=ParseMode.HTML
            )
        return
    # --- КОНЕЦ БЛОКА АДМИНИСТРАТОРА ---


    await asyncio.to_thread(update_gospel_game_user_cached_data, current_user_id, current_user_first_name,
                            current_user_username)
    if data and (
            data.startswith("buy_shop_") or data.startswith("do_buy_") or data == "back_to_shop" or data.startswith(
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
            # Разделяем заголовок звания и текст условия по переносу строки
            if "\n" in raw_name:
                title, desc = raw_name.split("\n", 1)
            else:
                title, desc = raw_name, ""

            title = title.strip()
            desc = desc.strip()

            if ach["id"] in achieved_ids:
                # Достижение выполнено: иконка 🌙 и статус "Собрано"
                clean_desc = desc.replace("Собрал ", "Собрано ").replace("Собрать ", "Собрано ")
                block = f"🌙  ▎ <b>{title}</b>\n<blockquote>{clean_desc}</blockquote>"
            else:
                # Достижение не выполнено: иконка 🃏, статус "Собрать" и прогресс X/Y
                clean_desc = desc.replace("Собрал ", "Собрать ").replace("Собрано ", "Собрать ")
                block = f"🃏  ▎ <b>{title}</b>\n<blockquote>{clean_desc} — {unique_count}/{ach['threshold']}</blockquote>"

            achievement_blocks.append(block)

        final_text = (
            "🏆 <b>Доступные достижения:</b>\n\n"
            + "\n\n".join(achievement_blocks)
            + "\n\n✨ Так держать! Не останавливайся! Кто знает, может в будущем это пригодится…"
        )

        reply_markup = InlineKeyboardMarkup([
            [InlineKeyboardButton("< Назад", callback_data="back_to_main_collection")]
        ])

        # Если предыдущее меню было с фотографией, удаляем его и отправляем текстовое сообщение
        if query.message and query.message.photo:
            try:
                await query.message.delete()
            except Exception:
                pass

            new_msg = await context.bot.send_message(
                chat_id=query.message.chat_id,
                message_thread_id=getattr(query.message, "message_thread_id", None),
                text=final_text,
                reply_markup=reply_markup,
                parse_mode=ParseMode.HTML,
            )
            NOTEBOOK_MENU_OWNERSHIP[(new_msg.chat_id, new_msg.message_id)] = current_user_id
        else:
            await query.edit_message_text(
                text=final_text,
                reply_markup=reply_markup,
                parse_mode=ParseMode.HTML,
            )
            if query.message:
                NOTEBOOK_MENU_OWNERSHIP[(query.message.chat_id, query.message.message_id)] = current_user_id

    elif data == "buy_spins":
        user_data = await asyncio.to_thread(
            get_user_data,
            current_user_id,
            current_user_username,
        )

        if not user_data:
            await query.answer(
                "Не удалось загрузить данные профиля.",
                show_alert=True,
            )
            return

        await query.answer()

        crystals = user_data.get("crystals", 0) or 0
        spins = user_data.get("spins", 0) or 0

        message_text = (
            "<b>🧧 Обмен на жетоны</b><br>"
            f"<blockquote>В наличии: {crystals} 🧩 фрагментов<br>"
            f"Ваши жетоны: {spins} 🧧</blockquote>"
        )

        keyboard_rows = [
            [
                InlineKeyboardButton(
                    f"🧧 1 жетон [{SPIN_COST} 🧩]",
                    callback_data="exchange_crystals_for_spin",
                ),
                InlineKeyboardButton(
                    f"🧧 5 жетонов [{SPIN_COST * 5} 🧩]",
                    callback_data="exchange_crystals_for_5_spins",
                ),
            ],
            [
                InlineKeyboardButton(
                    "< Назад",
                    callback_data="back_to_main_collection",
                )
            ],
        ]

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
                    message_thread_id=thread_id,
                )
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
                result = await edit_rich_message(
                    bot_token=context.bot.token,
                    chat_id=chat_id,
                    message_id=message_id,
                    html_content=rich_html,
                )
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

        status, result = await asyncio.to_thread(
            exchange_laviska_spins,
            current_user_id,
            spins_to_buy,
        )

        if status == "not_found":
            await query.answer(
                "Не удалось найти профиль Love is.",
                show_alert=True,
            )
            return

        if status == "not_enough":
            await query.answer(
                f"❌ Недостаточно фрагментов!\n"
                f"Нужно: {result['cost']} 🧩 "
                f"(у вас: {result['crystals']} 🧩)",
                show_alert=True,
            )
            return

        if status != "success":
            await query.answer(
                "Не удалось выполнить обмен. Попробуй позже.",
                show_alert=True,
            )
            return

        await query.answer(
            f"✅ Куплено жетонов: {spins_to_buy}!",
        )

        keyboard_rows = [
            [
                InlineKeyboardButton(
                    f"🧧 1 жетон [{SPIN_COST} 🧩]",
                    callback_data="exchange_crystals_for_spin",
                )
            ],
            [
                InlineKeyboardButton(
                    f"🧧 5 жетонов [{SPIN_COST * 5} 🧩]",
                    callback_data="exchange_crystals_for_5_spins",
                )
            ],
            [
                InlineKeyboardButton(
                    "< Назад",
                    callback_data="back_to_main_collection",
                )
            ],
        ]

        spins_word = "жетон" if spins_to_buy == 1 else "жетонов"

        message_text = (
            f"🧧 <b>Вы успешно купили {spins_to_buy} {spins_word}!</b>"
            f"<blockquote>Теперь у вас {result['spins']} жетонов "
            f"и {result['crystals']} фрагментов!</blockquote>"
        )

        rich_html = message_text + inline_rows_to_rich_html(keyboard_rows)

        try:
            if query.message.photo:
                sent = await send_rich_message(
                    bot_token=context.bot.token,
                    chat_id=chat_id,
                    message_thread_id=query.message.message_thread_id,
                    html_content=rich_html,
                )

                if sent and sent.get("message_id"):
                    NOTEBOOK_MENU_OWNERSHIP[
                        (chat_id, sent["message_id"])
                    ] = current_user_id

                    try:
                        await query.message.delete()
                    except Exception:
                        logger.exception(
                            "Не удалось удалить старое сообщение обмена"
                        )
                else:
                    logger.warning(
                        "Обмен выполнен, но новое меню не отправлено: user_id=%s",
                        current_user_id,
                    )
            else:
                edited = await edit_rich_message(
                    bot_token=context.bot.token,
                    chat_id=chat_id,
                    message_id=message_id,
                    html_content=rich_html,
                )

                if edited is not None and edited is not False:
                    NOTEBOOK_MENU_OWNERSHIP[
                        (chat_id, message_id)
                    ] = current_user_id
                else:
                    logger.warning(
                        "Обмен выполнен, но меню не обновлено: user_id=%s",
                        current_user_id,
                    )

        except Exception:
            logger.exception(
                "Обмен выполнен, но возникла ошибка обновления меню: user_id=%s",
                current_user_id,
            )

    elif data == 'send_papa':
        try:
            await query.message.reply_text(
                'Добро пожаловать в мир "Евангелия" — интерактивной игры бота ISSUE! 🪐\n\n'
                '▎Что вас ждет в "Евангелии"? \n\n'
                '1. ⛩️ Хождение на службу — Молитвы...\n\n'
                '📜 «Найти Евангелие» — кто знает, может так у вас получится…🤫',
                parse_mode=ParseMode.HTML)
        except Exception as e:
            logger.error(f"Ошибка 'send_papa': {e}")

    elif data.startswith('gospel_top_'):
        await query.answer()
        parts = data.split('_')
        view = parts[2]
        scope = parts[4]
        page = int(parts[6]) if len(parts) > 6 else 1

        if scope == 'chat':
            target_chat_id = query.message.chat.id if query.message.chat.type in ['group',
                                                                                  'supergroup'] else GROUP_CHAT_ID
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

        # Проверка на Луну
        moon_emoji = ""
        if uid and CHAT_ISSUE_USERNAME:
            is_in_issue_chat = await get_user_chat_membership_status(uid, CHAT_ISSUE_USERNAME, context)
            if is_in_issue_chat:
                moon_emoji = " 🌙"

        lines.append(f"<code>{idx}.</code> <b>{nickname}</b>{moon_emoji} — <b>{val}</b>")

    body = "\n".join(lines) if lines else "<i>Данные отсутствуют</i>"
    return f"🏆 <b>{category_label}</b>\n\n{body}\n\n{position_message}"


async def send_moba_top_data(update: Update, context: ContextTypes.DEFAULT_TYPE,
                             top_sections_data: Dict[str, Tuple[List[dict], str, str]],
                             additional_buttons: List[List[InlineKeyboardButton]] = None,
                             current_scope: str = "chat"):

    message_parts = []
    keyboard_rows = []

    for category_token, (rows, label, pos_message) in top_sections_data.items():
        message_parts.append(await _format_moba_top_section(context, rows, label, pos_message))
    full_message_text = "\n\n".join(message_parts)
    if "reg_leaderboard" in top_sections_data:
        keyboard_rows.append(
            [InlineKeyboardButton("📈 Топ по регнуть", callback_data="moba_top_reg_leaderboard_page_1")])

    if len(top_sections_data) > 1:
        cat_buttons = []
        if "cards" in top_sections_data and "points" in top_sections_data:
            cat_buttons.append(InlineKeyboardButton("🃏 Карты", callback_data="moba_top_chat_page_1"))
            cat_buttons.append(InlineKeyboardButton("💰 Очки", callback_data="moba_top_points_chat_page_1"))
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
        await update.callback_query.edit_message_text(full_message_text, reply_markup=reply_markup,
                                                      parse_mode=ParseMode.HTML)
    else:
        await update.message.reply_text(full_message_text, reply_markup=reply_markup, parse_mode=ParseMode.HTML)


async def _get_moba_top_data_for_message(context, chat_id: int, scope: str, category: str, page: int = 1) -> Tuple[
    List[dict], str, str]:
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
        # Этот случай будет обрабатываться отдельно, т.к. он имеет под-разделы
        pass  # Просто возвращаем пустые данные
    else:
        # По умолчанию, если ничего не указано, показываем топ по картам
        db_category = "cards"
        label = "Топ по картам"

    if db_category:
        rows = await asyncio.to_thread(get_moba_leaderboard_paged, db_category, per_page, offset)
        position_message = "Вы на {rank} месте."
        return rows, label, position_message
    return [], "", ""


async def handle_moba_top_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.message.text:
        return
    txt = update.message.text.lower().strip()
    scope = 'chat'
    if txt in ("моба топ вся", "моба топвся"):
        scope = 'global'
    await handle_moba_top_display(update, context, scope=scope, page=1)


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
    chat_id = query.message.chat_id if query.message and query.message.chat else GROUP_CHAT_ID  # Получаем chat_id

    # Получаем данные для двух секций
    season_stars_data = await _get_moba_top_data_for_message(context, chat_id, "chat", "season_stars")
    all_stars_data = await _get_moba_top_data_for_message(context, chat_id, "chat", "all_stars")

    sections_to_display = {
        "season_stars": season_stars_data,
        "all_stars": all_stars_data
    }

    # Кнопка "Назад"
    additional_buttons = [[InlineKeyboardButton("< Назад", callback_data="moba_top_chat_page_1")]]

    await send_moba_top_data(update, context, sections_to_display, additional_buttons=additional_buttons,
                             current_scope="chat")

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
            cursor.execute("""
                SELECT season_id, total_games, wins, final_rank
                FROM moba_season_history
                WHERE user_id = %s
                ORDER BY id DESC
            """, (user_id,))
            history = cursor.fetchall()
        finally:
            conn.close()

        total_games = int(user.get("reg_total") or 0)
        total_wins = int(user.get("reg_success") or 0)
        winrate = total_wins / total_games * 100 if total_games else 0

        text = (
            "📊 <b>Вся информация</b>\n\n"
            "📈 <b>За всё время:</b>\n"
            f"• Игр: {total_games}\n"
            f"• Побед: {total_wins}\n"
            f"• Winrate: {winrate:.1f}%\n\n"
            "📜 <b>История сезонов:</b>\n"
        )

        if history:
            for row in history:
                games = int(row["total_games"] or 0)
                wins = int(row["wins"] or 0)
                wr = wins / games * 100 if games else 0
                text += (
                    f"• {row['season_id']}: "
                    f"{games} игр, побед {wins}, "
                    f"Winrate {wr:.1f}%, "
                    f"Ранг: {row['final_rank'] or '—'}\n"
                )
        else:
            text += "История прошлых сезонов пока пуста.\n"

        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton(
                "< Назад в профиль",
                callback_data="back_to_moba_profile"
            )]
        ])

        # Для сообщения с фотографией нельзя использовать edit_message_text
        if query.message and query.message.photo:
            await query.message.delete()
            new_message = await context.bot.send_message(
                chat_id=query.message.chat_id,
                text=text,
                reply_markup=keyboard,
                parse_mode=ParseMode.HTML
            )
        else:
            new_message = await query.edit_message_text(
                text=text,
                reply_markup=keyboard,
                parse_mode=ParseMode.HTML
            )

        NOTEBOOK_MENU_OWNERSHIP[
            (new_message.chat_id, new_message.message_id)
        ] = user_id

    except Exception as e:
        logger.exception("Ошибка кнопки all_season_info")

        try:
            await context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"❌ Ошибка открытия статистики:\n<code>{html.escape(str(e))}</code>",
                parse_mode=ParseMode.HTML
            )
        except Exception:
            pass

async def error_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    logger.error(f'Update "{update}" вызвал ошибку "{context.error}"', exc_info=True)
    if update and update.effective_message:
        try:
            await update.effective_message.reply_text(
                "Упс, произошла ошибка. Возможно бот сейчас на тех обслуживании, если проблема не устраняется спустя время сообщи об этом админу чата",
                parse_mode=ParseMode.HTML)
        except Exception as e:
            logger.error(f"Не удалось отправить сообщение об ошибке пользователю: {e}", exc_info=True)


def main():
    init_db()
    ensure_broadcast_tables()
    application = ApplicationBuilder().token(TOKEN).build()
    application.add_handler(CommandHandler("sendd", send_broadcast_command))
    application.add_handler(CommandHandler("offsendd", stop_broadcast_command))
    application.add_handler(CommandHandler("delbroadcast", delete_broadcast_command))
   

    application.add_handler(MessageHandler(filters.ALL & ~filters.COMMAND, collect_broadcast_message,),group=-1,)

    application.add_handler(CommandHandler("refundstars", refund_stars_command))

    application.add_handler(CommandHandler("start", unified_start_command))
    application.add_handler(CommandHandler("name", set_name))
    application.add_handler(CommandHandler("shop", shop))
    application.add_handler(CommandHandler("premium", premium_info))
    application.add_handler(CommandHandler("reset_all_cards", reset_all_cards_command))
    application.add_handler(CommandHandler("account", profile))
    application.add_handler(CommandHandler("top", moba_top_command))

    application.add_handler(CommandHandler("reset_season", manual_reset_season_command))
    application.add_handler(CommandHandler("grant_prem", grant_premium_command))  # <-- ВСТАВИТЬ ЭТУ СТРОКУ
    # Привязываем команду "блокнот" к show_love_is_menu
   
    if application.job_queue is None:
        raise RuntimeError("JobQueue недоступен. Установи python-telegram-bot[job-queue]")
    application.job_queue.run_once(check_season_reset, when=5,name="season_reset_startup",)
    application.job_queue.run_repeating(check_season_reset,interval=3600,first=3600,name="season_reset_hourly",)
    application.add_handler(CallbackQueryHandler(set_name_confirm_callback, pattern=r"^nick_confirm_(yes|no):\d+$"))
    application.add_handler(CallbackQueryHandler(handle_all_season_info, pattern=r"^all_season_info$"), group=0)
    application.add_handler(CallbackQueryHandler(shop_callback_handler, pattern="^(buy_shop_|do_buy_|back_to_shop|booster_item|luck_item|protect_item|diamond_item|coins_item|shop_packs|confirm_buy_|buy_pack_|confirm_pack_|do_buy_pack_)"))
    application.add_handler(CallbackQueryHandler(show_love_is_menu, pattern="^show_love_is_menu$"))
    application.add_handler(CallbackQueryHandler(delete_message_callback, pattern="^delete_message$"))
    application.add_handler(CallbackQueryHandler(moba_top_callback, pattern=r"^moba_top_(chat|global)_page_\d+$"))
    application.add_handler(CallbackQueryHandler(profile, pattern="^back_to_moba_profile$"))
    application.add_handler(CallbackQueryHandler(moba_top_callback_handler, pattern="^moba_top_switch_"))
    application.add_handler(CallbackQueryHandler(moba_top_callback, pattern=r"^moba_top_"))
    application.add_handler(CallbackQueryHandler(top_category_callback, pattern="^top_category_"))
    application.add_handler(CallbackQueryHandler(show_specific_top, pattern="^top_(points|cards|stars_season|stars_all)$"))
    application.add_handler(CallbackQueryHandler(handle_moba_my_cards, pattern="^moba_my_cards$"))
    application.add_handler(CallbackQueryHandler(handle_cards_col_moba, pattern="^cards_col_moba$"))
    application.add_handler(CallbackQueryHandler(handle_cards_col_loveis, pattern=r"^cards_col_loveis(_\d+)?$"))
    application.add_handler(CallbackQueryHandler(moba_top_switch_callback, pattern="^moba_top_switch_"))
    application.add_handler(CallbackQueryHandler(moba_top_callback_handler, pattern=r"^mobatop_"))
    application.add_handler(
        CallbackQueryHandler(handle_cards_col_loveis, pattern=r"^cards_col_loveis")
    )
    application.add_handler(ChatMemberHandler(on_bot_added_to_chat, ChatMemberHandler.MY_CHAT_MEMBER))


    application.add_handler(CallbackQueryHandler(moba_show_cards_all, pattern="^moba_show_cards_all_"))
    application.add_handler(CallbackQueryHandler(handle_bag, pattern="^bag$"))
    application.add_handler(CallbackQueryHandler(handle_moba_collections, pattern="^moba_show_collections$"))
    application.add_handler(CallbackQueryHandler(moba_view_collection_cards, pattern="^moba_view_col_"))
    application.add_handler(CallbackQueryHandler(set_server_confirm_callback, pattern=r"^server_confirm_(yes|no):\d+$"))

    application.add_handler(CallbackQueryHandler(handle_moba_collections, pattern="^moba_collections_page_"))
    application.add_handler(CallbackQueryHandler(handle_moba_collections, pattern="^moba_collections$"))
    application.add_handler(CallbackQueryHandler(confirm_id_callback, pattern=r"^confirm_add_id(?::\d+)?$"))
    application.add_handler(CallbackQueryHandler(cancel_id_callback, pattern=r"^cancel_add_id(?::\d+)?$"))
    application.add_handler(CallbackQueryHandler(top_category_callback, pattern="^top_category_"))
    application.add_handler(CallbackQueryHandler(edit_to_love_is_menu, pattern="^back_to_main_collection$"))
    application.add_handler(CallbackQueryHandler(send_command_list, pattern="^show_commands$"))
    application.add_handler(CallbackQueryHandler(send_collection_card, pattern="^view_card_"))
    application.add_handler(CallbackQueryHandler(unified_button_callback_handler, pattern="^nav_card_"))  # Для навигации по картам
    application.add_handler(CallbackQueryHandler(unified_button_callback_handler, pattern="^show_achievements$"))
    application.add_handler(CallbackQueryHandler(unified_button_callback_handler, pattern="^buy_spins$"))
    application.add_handler(CallbackQueryHandler(unified_button_callback_handler, pattern="^exchange_crystals_for_spin$"))
    application.add_handler(CallbackQueryHandler(unified_button_callback_handler, pattern="^send_papa$"))
    application.add_handler(CallbackQueryHandler(unified_button_callback_handler, pattern="^gospel_top_"))
    application.add_handler(CallbackQueryHandler(unified_button_callback_handler, pattern="^ignore_page_num$"))
    application.add_handler(CallbackQueryHandler(unified_button_callback_handler, pattern="^delete_message$"))
    application.add_handler(CallbackQueryHandler(moba_show_cards_by_rarity, pattern="^moba_show_cards_rarity_"))
    application.add_handler(CallbackQueryHandler(handle_cards_favorites, pattern=r"^cards_favorites_\d+$"))
    application.add_handler(CallbackQueryHandler(toggle_favorite_callback, pattern=r"^fav_t:(moba|love):\d+$"))
    application.add_handler(    CommandHandler("registerstar", register_star_payment_command)
)

    application.add_handler(MessageHandler(filters.Regex(r"(?i)^мой\s+ник(?:\s+.+)?$"), ask_set_name_confirm))
    application.add_handler(
    MessageHandler(filters.Regex(r"(?i)^мой\s+серв(?:ер)?(?:\s+.+)?$"), ask_set_server_confirm)
)
    application.add_handler(MessageHandler(filters.FORWARDED, debug_forwarded_message),group=-2,)

    application.add_handler(MessageHandler(filters.Regex(r"(?i)^аккаунт$"), profile))
    application.add_handler(MessageHandler(filters.SuccessfulPayment(), successful_payment_callback))
    application.add_handler(MessageHandler(filters.Regex(re.compile(r"(?i)^моба топ( вся)?$")), handle_moba_top_message))
    application.add_handler(MessageHandler(filters.Regex(r"(?i)^регнуть$"), regnut_handler))
    application.add_handler(MessageHandler(filters.Regex(r"(?i)^моба$"), mobba_handler))
    application.add_handler(MessageHandler(filters.Regex(r"^\d{9}\s\(\d{4}\)$"), id_detection_handler))
    application.add_handler(MessageHandler(filters.Regex(re.compile(r"^(мои карты)$", re.IGNORECASE)), handle_moba_my_cards))
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, unified_text_message_handler))
    application.add_handler(PreCheckoutQueryHandler(precheckout_callback))
    application.add_handler(CallbackQueryHandler(unified_button_callback_handler))

    # 6. Обработчик ошибок
    application.add_error_handler(error_handler)

    application.run_polling(drop_pending_updates=True)


if __name__ == '__main__':
    main()
