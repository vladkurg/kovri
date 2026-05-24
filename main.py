"""
Стирка Ковров Донецк — Telegram-бот
====================================
aiogram 3.x · SQLite (aiosqlite) · APScheduler

Функции: расчёт стоимости, заказ вывоза, отслеживание статуса,
отзывы с фото, FAQ, контакты, подписка, рефералы, B2B, админ-панель.

Запуск:  python main.py
"""

import asyncio
import csv
import io
import logging
import os
import re
from datetime import date, datetime, timedelta

import aiosqlite
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart, CommandObject
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
    ReplyKeyboardRemove,
)
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from dotenv import load_dotenv

# ───────────────────────────── Конфигурация ─────────────────────────────
load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
)
logger = logging.getLogger("carpetbot")

BOT_TOKEN = os.getenv("BOT_TOKEN")
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "").replace(" ", "").split(",") if x}
DB_PATH   = os.getenv("DB_PATH", "carpet.db")

# Контактные данные — берутся из .env, со значениями по умолчанию
COMPANY_NAME    = os.getenv("COMPANY_NAME", "Стирка Ковров Донецк")
COMPANY_PHONE   = os.getenv("COMPANY_PHONE", "+79780505589")
COMPANY_WHATSAPP = os.getenv("COMPANY_WHATSAPP", "https://wa.me/79780505589")
COMPANY_SITE    = os.getenv("COMPANY_SITE", "")
COMPANY_ADDRESS = os.getenv("COMPANY_ADDRESS", "Донецк, ул. Примерная, 1")
COMPANY_MAP     = os.getenv("COMPANY_MAP", "https://yandex.ru/maps/")

REMINDER_HOUR   = int(os.getenv("REMINDER_HOUR", "10"))
REMINDER_MINUTE = int(os.getenv("REMINDER_MINUTE", "0"))

if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN не задан в .env")

# ───────────────────────────── Прайс ─────────────────────────────
# Цена за м² по типу ковра (берём середину диапазона из ТЗ)
CARPET_TYPES = {
    "standard": {"name": "😊 Обычный ковёр",        "price": 150},
    "longpile": {"name": "🦁 Длинный ворс",         "price": 250},
    "wool":     {"name": "🧵 Шерстяной/дорогой",    "price": 350},
    "kids":     {"name": "🎨 Детский с рисунками",   "price": 200},
}

# Доп. услуги: фиксированная надбавка (₽) либо процент
EXTRA_SERVICES = {
    "pets":    {"name": "🐱 Удаление пятен от животных", "type": "flat",    "value": 300},
    "smell":   {"name": "🦠 Удаление запаха",             "type": "flat",    "value": 250},
    "express": {"name": "⚡ Экспресс-стирка (6 часов)",   "type": "percent", "value": 30},
}

MIN_ORDER      = 2000    # минимальная сумма заказа
MIN_FREE_PICKUP = 2000   # бесплатный вывоз от этой суммы
PAID_PICKUP_FEE = 500    # стоимость доставки в обе стороны, если заказ меньше

# Этапы статуса заказа
STATUS_FLOW = [
    "new",          # создан, ждёт подтверждения
    "confirmed",    # менеджер подтвердил
    "picked_up",    # ковёр забрали
    "at_cleaning",  # в стирке
    "drying",       # сушка
    "ready",        # готов к доставке
    "delivered",    # доставлен
    "cancelled",    # отменён
]

STATUS_LABELS = {
    "new":         "🆕 Ожидает подтверждения",
    "confirmed":   "✅ Подтверждён",
    "picked_up":   "🚚 Ковёр забран",
    "at_cleaning": "✂️ В стирке",
    "drying":      "💨 Сушка",
    "ready":       "📦 Готов к доставке",
    "delivered":   "🎉 Доставлен",
    "cancelled":   "❌ Отменён",
}

# Промокоды: код -> процент скидки
PROMO_CODES = {
    "CLEAN10":  10,
    "FRIEND15": 15,
    "WINTER20": 20,
}

REFERRAL_DISCOUNT = 15  # % скидки по реферальной программе
SUBSCRIPTION_PRICE = 5999


# ═══════════════════════════ База данных (SQLite) ═══════════════════════════
SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    tg_user_id   INTEGER PRIMARY KEY,
    username     TEXT DEFAULT '',
    full_name    TEXT DEFAULT '',
    phone        TEXT DEFAULT '',
    referred_by  INTEGER DEFAULT NULL,
    bonus        INTEGER DEFAULT 0,
    is_subscriber INTEGER DEFAULT 0,
    created_at   TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS orders (
    order_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    tg_user_id   INTEGER NOT NULL,
    carpet_type  TEXT DEFAULT '',
    area         REAL DEFAULT 0,
    extras       TEXT DEFAULT '',
    price        INTEGER DEFAULT 0,
    address      TEXT DEFAULT '',
    phone        TEXT DEFAULT '',
    pickup_time  TEXT DEFAULT '',
    comment      TEXT DEFAULT '',
    status       TEXT DEFAULT 'new',
    promo        TEXT DEFAULT '',
    reminder_date TEXT DEFAULT '',
    created_at   TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS status_history (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id   INTEGER NOT NULL,
    status     TEXT NOT NULL,
    ts         TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS reviews (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    tg_user_id INTEGER NOT NULL,
    name       TEXT DEFAULT '',
    stars      INTEGER DEFAULT 5,
    text       TEXT DEFAULT '',
    photo_id   TEXT DEFAULT '',
    approved   INTEGER DEFAULT 0,
    created_at TEXT DEFAULT (datetime('now'))
);
"""


async def db_init():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.executescript(SCHEMA)
        await db.commit()
    logger.info("База данных готова: %s", DB_PATH)


# ── Пользователи ──────────────────────────────────────────────────────────
async def db_upsert_user(tg_user_id: int, username: str, full_name: str,
                         referred_by: int | None = None):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT tg_user_id FROM users WHERE tg_user_id=?", (tg_user_id,)
        ) as cur:
            exists = await cur.fetchone()
        if exists:
            await db.execute(
                "UPDATE users SET username=?, full_name=? WHERE tg_user_id=?",
                (username, full_name, tg_user_id),
            )
        else:
            await db.execute(
                "INSERT INTO users (tg_user_id, username, full_name, referred_by) "
                "VALUES (?,?,?,?)",
                (tg_user_id, username, full_name, referred_by),
            )
        await db.commit()


async def db_get_user(tg_user_id: int) -> dict | None:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM users WHERE tg_user_id=?", (tg_user_id,)
        ) as cur:
            row = await cur.fetchone()
    return dict(row) if row else None


async def db_set_user_field(tg_user_id: int, field: str, value):
    allowed = {"phone", "bonus", "is_subscriber", "referred_by"}
    if field not in allowed:
        return
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            f"UPDATE users SET {field}=? WHERE tg_user_id=?", (value, tg_user_id)
        )
        await db.commit()


async def db_add_bonus(tg_user_id: int, amount: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE users SET bonus = bonus + ? WHERE tg_user_id=?",
            (amount, tg_user_id),
        )
        await db.commit()


# ── Заказы ────────────────────────────────────────────────────────────────
async def db_create_order(order: dict) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("""
            INSERT INTO orders
              (tg_user_id, carpet_type, area, extras, price,
               address, phone, pickup_time, comment, status, promo)
            VALUES
              (:tg_user_id, :carpet_type, :area, :extras, :price,
               :address, :phone, :pickup_time, :comment, 'new', :promo)
        """, order)
        order_id = cur.lastrowid
        await db.execute(
            "INSERT INTO status_history (order_id, status) VALUES (?, 'new')",
            (order_id,),
        )
        await db.commit()
    return order_id


async def db_get_order(order_id: int) -> dict | None:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM orders WHERE order_id=?", (order_id,)
        ) as cur:
            row = await cur.fetchone()
    return dict(row) if row else None


async def db_user_orders(tg_user_id: int, active_only: bool = False) -> list[dict]:
    q = "SELECT * FROM orders WHERE tg_user_id=?"
    if active_only:
        q += " AND status NOT IN ('delivered','cancelled')"
    q += " ORDER BY order_id DESC"
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(q, (tg_user_id,)) as cur:
            rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def db_all_orders() -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM orders ORDER BY order_id DESC") as cur:
            rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def db_update_status(order_id: int, status: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE orders SET status=? WHERE order_id=?", (status, order_id)
        )
        await db.execute(
            "INSERT INTO status_history (order_id, status) VALUES (?,?)",
            (order_id, status),
        )
        await db.commit()


async def db_set_order_field(order_id: int, field: str, value):
    allowed = {"reminder_date", "phone", "address", "pickup_time"}
    if field not in allowed:
        return
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            f"UPDATE orders SET {field}=? WHERE order_id=?", (value, order_id)
        )
        await db.commit()


async def db_order_history(order_id: int) -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM status_history WHERE order_id=? ORDER BY id", (order_id,)
        ) as cur:
            rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def db_due_reminders(today_iso: str) -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM orders WHERE reminder_date=?", (today_iso,)
        ) as cur:
            rows = await cur.fetchall()
    return [dict(r) for r in rows]


# ── Отзывы ────────────────────────────────────────────────────────────────
async def db_add_review(review: dict) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("""
            INSERT INTO reviews (tg_user_id, name, stars, text, photo_id)
            VALUES (:tg_user_id, :name, :stars, :text, :photo_id)
        """, review)
        await db.commit()
        return cur.lastrowid


async def db_approved_reviews() -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM reviews WHERE approved=1 ORDER BY id DESC"
        ) as cur:
            rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def db_pending_reviews() -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM reviews WHERE approved=0 ORDER BY id"
        ) as cur:
            rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def db_approve_review(review_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE reviews SET approved=1 WHERE id=?", (review_id,)
        )
        await db.commit()


# ── Статистика ────────────────────────────────────────────────────────────
async def db_stats() -> dict:
    async with aiosqlite.connect(DB_PATH) as db:
        async def scalar(q, args=()):
            async with db.execute(q, args) as c:
                r = await c.fetchone()
                return r[0] if r else 0
        active = await scalar(
            "SELECT COUNT(*) FROM orders WHERE status NOT IN ('delivered','cancelled')"
        )
        today_new = await scalar(
            "SELECT COUNT(*) FROM orders WHERE date(created_at)=date('now')"
        )
        pending = await scalar("SELECT COUNT(*) FROM orders WHERE status='new'")
        revenue_today = await scalar(
            "SELECT COALESCE(SUM(price),0) FROM orders "
            "WHERE date(created_at)=date('now') AND status!='cancelled'"
        )
        total_users = await scalar("SELECT COUNT(*) FROM users")
        total_orders = await scalar("SELECT COUNT(*) FROM orders")
        revenue_total = await scalar(
            "SELECT COALESCE(SUM(price),0) FROM orders WHERE status='delivered'"
        )
    return {
        "active": active, "today_new": today_new, "pending": pending,
        "revenue_today": revenue_today, "total_users": total_users,
        "total_orders": total_orders, "revenue_total": revenue_total,
    }


# ═══════════════════════════ Бот и диспетчер ═══════════════════════════
bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher(storage=MemoryStorage())


# ═══════════════════════════ FSM-состояния ═══════════════════════════
class CalcStates(StatesGroup):
    carpet_type = State()
    area        = State()
    extras      = State()


class PickupStates(StatesGroup):
    address  = State()
    phone    = State()
    time     = State()
    comment  = State()


class ReviewStates(StatesGroup):
    stars = State()
    name  = State()
    text  = State()
    photo = State()


class AdminStates(StatesGroup):
    broadcast      = State()
    set_status_id  = State()


class B2BStates(StatesGroup):
    contact = State()


# ═══════════════════════════ Клавиатуры ═══════════════════════════
def main_menu_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🧺 Рассчитать стоимость", callback_data="calc")],
        [InlineKeyboardButton(text="📍 Заказать вывоз ковра", callback_data="pickup")],
        [InlineKeyboardButton(text="📦 Мои заказы",           callback_data="my_orders")],
        [InlineKeyboardButton(text="⭐ Отзывы и примеры",     callback_data="reviews")],
        [InlineKeyboardButton(text="🎁 Акции и подписка",     callback_data="promo_menu")],
        [InlineKeyboardButton(text="ℹ️ О нас / Контакты",     callback_data="about")],
        [InlineKeyboardButton(text="❓ Помощь",               callback_data="faq")],
    ])


def home_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🏠 В главное меню", callback_data="main_menu")]
    ])


def carpet_type_kb() -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text=v["name"], callback_data=f"ctype:{k}")]
        for k, v in CARPET_TYPES.items()
    ]
    rows.append([InlineKeyboardButton(text="🏠 В главное меню", callback_data="main_menu")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def extras_kb(selected: set[str]) -> InlineKeyboardMarkup:
    rows = []
    for k, v in EXTRA_SERVICES.items():
        mark = "✅ " if k in selected else ""
        rows.append([InlineKeyboardButton(
            text=f"{mark}{v['name']}", callback_data=f"extra:{k}"
        )])
    rows.append([InlineKeyboardButton(text="➡️ Готово / Рассчитать", callback_data="extra_done")])
    rows.append([InlineKeyboardButton(text="🏠 В главное меню", callback_data="main_menu")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def after_calc_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📍 Да, заказать вывоз", callback_data="pickup")],
        [InlineKeyboardButton(text="🔙 Изменить параметры", callback_data="calc")],
        [InlineKeyboardButton(text="🏠 В главное меню",      callback_data="main_menu")],
    ])


def pickup_time_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🗓 Указать удобную дату", callback_data="ptime:other")],
        [InlineKeyboardButton(text="✖️ Отменить",             callback_data="main_menu")],
    ])


def phone_request_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text="📱 Отправить мой номер", request_contact=True)]],
        resize_keyboard=True, one_time_keyboard=True,
    )


def skip_kb(callback: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🚫 Пропустить", callback_data=callback)],
    ])


def contact_kb() -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text="📞 Позвонить", url=f"tel:{COMPANY_PHONE}")],
        [InlineKeyboardButton(text="💬 WhatsApp",  url=COMPANY_WHATSAPP)],
    ]
    if COMPANY_SITE:
        rows.append([InlineKeyboardButton(text="🌐 Открыть сайт", url=COMPANY_SITE)])
    rows.append([InlineKeyboardButton(text="📍 Открыть карту", url=COMPANY_MAP)])
    rows.append([InlineKeyboardButton(text="🏠 В главное меню", callback_data="main_menu")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def stars_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⭐", callback_data="stars:1"),
         InlineKeyboardButton(text="⭐⭐", callback_data="stars:2"),
         InlineKeyboardButton(text="⭐⭐⭐", callback_data="stars:3")],
        [InlineKeyboardButton(text="⭐⭐⭐⭐", callback_data="stars:4"),
         InlineKeyboardButton(text="⭐⭐⭐⭐⭐", callback_data="stars:5")],
    ])


def admin_menu_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📊 Статистика",        callback_data="adm_stats")],
        [InlineKeyboardButton(text="📦 Все заказы",        callback_data="adm_orders")],
        [InlineKeyboardButton(text="✏️ Изменить статус",   callback_data="adm_setstatus")],
        [InlineKeyboardButton(text="⭐ Модерация отзывов", callback_data="adm_reviews")],
        [InlineKeyboardButton(text="📢 Рассылка",          callback_data="adm_broadcast")],
        [InlineKeyboardButton(text="📤 Экспорт CSV",       callback_data="adm_export")],
    ])


# ═══════════════════════════ Вспомогательные функции ═══════════════════════════
PHONE_RE = re.compile(r"^\+?\d[\d\s\-()]{8,15}\d$")


def normalise_phone(raw: str) -> str | None:
    raw = (raw or "").strip()
    if not PHONE_RE.match(raw):
        return None
    return re.sub(r"[^\d+]", "", raw)


def parse_area(raw: str) -> float | None:
    """Принимает '6', '6.5', '3x2', '3 х 2' и т.п."""
    raw = (raw or "").strip().lower().replace(",", ".")
    m = re.match(r"^([\d.]+)\s*[x×х*]\s*([\d.]+)$", raw)
    if m:
        try:
            return round(float(m.group(1)) * float(m.group(2)), 2)
        except ValueError:
            return None
    m = re.match(r"^([\d.]+)$", raw)
    if m:
        try:
            v = float(m.group(1))
            return v if 0 < v < 1000 else None
        except ValueError:
            return None
    return None


def calc_price(carpet_type: str, area: float, extras: list[str]) -> dict:
    """Возвращает детальную разбивку стоимости."""
    base_rate = CARPET_TYPES.get(carpet_type, {}).get("price", 0)
    base = base_rate * area
    flat_extra = 0
    percent_extra = 0
    for e in extras:
        svc = EXTRA_SERVICES.get(e)
        if not svc:
            continue
        if svc["type"] == "flat":
            flat_extra += svc["value"]
        else:
            percent_extra += svc["value"]
    subtotal = base + flat_extra
    percent_sum = subtotal * percent_extra / 100
    total = round(subtotal + percent_sum)
    return {
        "base": round(base), "flat_extra": flat_extra,
        "percent": percent_extra, "percent_sum": round(percent_sum),
        "total": max(total, 0),
    }


def extras_names(extras: list[str]) -> str:
    if not extras:
        return "нет"
    return ", ".join(EXTRA_SERVICES[e]["name"] for e in extras if e in EXTRA_SERVICES)


def is_admin(uid: int) -> bool:
    return uid in ADMIN_IDS


async def safe_delete(message: Message):
    """Тихо удаляет сообщение (игнорирует ошибки)."""
    try:
        await message.delete()
    except Exception:
        pass


# ═══════════════════════════ /start и главное меню ═══════════════════════════
WELCOME = (
    f"🧼 <b>Добро пожаловать в {COMPANY_NAME}!</b>\n\n"
    "✅ От 280 ₽/м²\n"
    "✅ Бесплатный вывоз\n"
    "✅ Готовность за 24 часа\n\n"
    "Выберите действие внизу 👇"
)


@dp.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext, command: CommandObject):
    await state.clear()
    # Реферальная ссылка вида /start ref_12345
    referred_by = None
    if command.args and command.args.startswith("ref_"):
        try:
            ref_id = int(command.args[4:])
            if ref_id != message.from_user.id:
                referred_by = ref_id
        except ValueError:
            pass

    existing = await db_get_user(message.from_user.id)
    await db_upsert_user(
        message.from_user.id,
        message.from_user.username or "",
        message.from_user.full_name or "",
        referred_by if not existing else None,
    )
    # Начисляем бонус пригласившему — только для нового пользователя
    if referred_by and not existing:
        await db_add_bonus(referred_by, 200)
        try:
            await bot.send_message(
                referred_by,
                "🎉 По вашей ссылке зарегистрировался новый клиент!\n"
                "Вам начислено 200 бонусных рублей.",
            )
        except Exception:
            pass

    await message.answer(WELCOME, reply_markup=main_menu_kb())


@dp.callback_query(F.data == "main_menu")
async def cb_main_menu(call: CallbackQuery, state: FSMContext):
    await state.clear()
    try:
        await call.message.edit_text(WELCOME, reply_markup=main_menu_kb())
    except Exception:
        await call.message.answer(WELCOME, reply_markup=main_menu_kb())
    await call.answer()


# ═══════════════════════════ Калькулятор стоимости ═══════════════════════════
@dp.callback_query(F.data == "calc")
async def cb_calc(call: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(CalcStates.carpet_type)
    await call.message.edit_text(
        "🧺 <b>Расчёт стоимости</b>\n\n<b>Шаг 1/3.</b> Выберите тип ковра:",
        reply_markup=carpet_type_kb(),
    )
    await call.answer()


@dp.callback_query(CalcStates.carpet_type, F.data.startswith("ctype:"))
async def cb_carpet_type(call: CallbackQuery, state: FSMContext):
    ctype = call.data.split(":")[1]
    await state.update_data(carpet_type=ctype)
    await state.set_state(CalcStates.area)
    name = CARPET_TYPES[ctype]["name"]
    await call.message.edit_text(
        f"🧺 <b>Расчёт стоимости</b>\nТип: {name}\n\n"
        "<b>Шаг 2/3.</b> Укажите площадь ковра в м².\n\n"
        "Можно ввести число (<code>6</code>) или размеры (<code>3x2</code>).\n"
        "<i>Например: 3×2 = 6 м²</i>",
    )
    await call.answer()


@dp.message(CalcStates.area)
async def msg_area(message: Message, state: FSMContext):
    area = parse_area(message.text or "")
    if not area:
        await message.answer(
            "❌ Не понял площадь. Введите число (например <code>6</code>) "
            "или размеры (<code>3x2</code>)."
        )
        return
    await state.update_data(area=area, extras=[])
    await state.set_state(CalcStates.extras)
    await message.answer(
        f"🧺 Площадь: <b>{area} м²</b>\n\n"
        "<b>Шаг 3/3.</b> Нужны дополнительные услуги?\n"
        "Отметьте нужные и нажмите «Готово».",
        reply_markup=extras_kb(set()),
    )


@dp.callback_query(CalcStates.extras, F.data.startswith("extra:"))
async def cb_extra_toggle(call: CallbackQuery, state: FSMContext):
    key = call.data.split(":")[1]
    data = await state.get_data()
    extras = set(data.get("extras", []))
    if key in extras:
        extras.discard(key)
    else:
        extras.add(key)
    await state.update_data(extras=list(extras))
    await call.message.edit_reply_markup(reply_markup=extras_kb(extras))
    await call.answer()


@dp.callback_query(CalcStates.extras, F.data == "extra_done")
async def cb_extra_done(call: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    ctype = data["carpet_type"]
    area = data["area"]
    extras = data.get("extras", [])
    breakdown = calc_price(ctype, area, extras)

    # Сохраняем расчёт для возможного перехода к заказу вывоза
    await state.update_data(last_calc=breakdown)

    lines = [
        "💰 <b>Итоговая стоимость</b>\n",
        f"Тип: {CARPET_TYPES[ctype]['name']}",
        f"Площадь: {area} м²",
        f"Базовая стоимость: {breakdown['base']} ₽",
    ]
    if breakdown["flat_extra"]:
        lines.append(f"Доп. услуги: +{breakdown['flat_extra']} ₽")
    if breakdown["percent"]:
        lines.append(f"Экспресс (+{breakdown['percent']}%): +{breakdown['percent_sum']} ₽")
    lines.append(f"\n<b>ИТОГО: {breakdown['total']} ₽</b>")
    if breakdown["total"] < MIN_ORDER:
        lines.append(f"\n⚠️ Минимальная сумма заказа — {MIN_ORDER} ₽.")
    elif breakdown["total"] < MIN_FREE_PICKUP:
        lines.append(f"\n⚠️ Доставка в обе стороны: {PAID_PICKUP_FEE} ₽ "
                     f"(бесплатно от {MIN_FREE_PICKUP} ₽).")
    else:
        lines.append("\n✅ Доставка в обе стороны бесплатно!")
    lines.append("\nЗаказать вывоз? 👇")

    await call.message.edit_text("\n".join(lines), reply_markup=after_calc_kb())
    await call.answer()


# ═══════════════════════════ Заказ вывоза ═══════════════════════════
PICKUP_TIME_LABELS = {
    "today_day":   "Сегодня до 18:00",
    "today_eve":   "Сегодня после 18:00",
    "tom_morning": "Завтра 8:00-12:00",
    "tom_day":     "Завтра 12:00-18:00",
}


@dp.callback_query(F.data == "pickup")
async def cb_pickup(call: CallbackQuery, state: FSMContext):
    # Сохраняем расчёт, если он был, прежде чем чистить state
    data = await state.get_data()
    last_calc = data.get("last_calc")
    calc_ctype = data.get("carpet_type")
    calc_area = data.get("area")
    calc_extras = data.get("extras", [])
    await state.clear()
    if last_calc:
        await state.update_data(
            calc_total=last_calc["total"], calc_ctype=calc_ctype,
            calc_area=calc_area, calc_extras=calc_extras,
        )
    await state.set_state(PickupStates.address)
    await call.message.edit_text(
        "📍 <b>Заказ вывоза ковра</b>\n\n"
        "<b>Шаг 1/4.</b> Укажите адрес забора:\n"
        "<i>Город, улица, дом, квартира, подъезд</i>",
    )
    await call.answer()


@dp.message(PickupStates.address)
async def msg_pickup_address(message: Message, state: FSMContext):
    await safe_delete(message)
    text = (message.text or "").strip()
    if len(text) < 5:
        await message.answer(
            "❌ Адрес слишком короткий. Укажите город, улицу, дом и квартиру."
        )
        return
    await state.update_data(address=text)
    await state.set_state(PickupStates.phone)
    await message.answer(
        "📞 <b>Шаг 2/4.</b> Ваш номер телефона.\n\n"
        "Введите вручную или нажмите кнопку ниже 👇",
        reply_markup=phone_request_kb(),
    )


@dp.message(PickupStates.phone, F.contact)
async def msg_pickup_contact(message: Message, state: FSMContext):
    phone = message.contact.phone_number
    await state.update_data(phone=phone)
    await db_set_user_field(message.from_user.id, "phone", phone)
    await message.answer("✅ Номер получен.", reply_markup=ReplyKeyboardRemove())
    await _ask_pickup_time(message, state)


@dp.message(PickupStates.phone)
async def msg_pickup_phone(message: Message, state: FSMContext):
    await safe_delete(message)
    phone = normalise_phone(message.text or "")
    if not phone:
        await message.answer(
            "❌ Неверный номер. Пример: <code>+7 978 050 55 89</code>"
        )
        return
    await state.update_data(phone=phone)
    await db_set_user_field(message.from_user.id, "phone", phone)
    await message.answer("✅ Номер принят.", reply_markup=ReplyKeyboardRemove())
    await _ask_pickup_time(message, state)


async def _ask_pickup_time(message: Message, state: FSMContext):
    await state.set_state(PickupStates.time)
    await message.answer(
        "🗓 <b>Шаг 3/4.</b> Укажите удобную дату забора.\n\n"
        "<i>Например: 27 мая или после 1 июня</i>\n\n"
        "После оформления заказа менеджер свяжется с вами для уточнения точного времени.",
        reply_markup=pickup_time_kb(),
    )


@dp.callback_query(PickupStates.time, F.data.startswith("ptime:"))
async def cb_pickup_time(call: CallbackQuery, state: FSMContext):
    await state.update_data(pickup_time="__await_custom__")
    await call.message.edit_text(
        "🗓 Напишите удобную дату забора.\n"
        "<i>Например: 27 мая или с 1 июня</i>"
    )
    await call.answer()


@dp.message(PickupStates.time)
async def msg_pickup_time_custom(message: Message, state: FSMContext):
    await safe_delete(message)
    data = await state.get_data()
    if data.get("pickup_time") != "__await_custom__":
        return
    await state.update_data(pickup_time=(message.text or "").strip())
    await state.set_state(PickupStates.comment)
    await message.answer(
        "📝 <b>Шаг 4/4.</b> Комментарий к заказу (необязательно).",
        reply_markup=skip_kb("pickup_skip_comment"),
    )


@dp.callback_query(PickupStates.comment, F.data == "pickup_skip_comment")
async def cb_skip_comment(call: CallbackQuery, state: FSMContext):
    await _finalize_pickup(call.message, call.from_user, state, comment="")
    await call.answer()


@dp.message(PickupStates.comment)
async def msg_pickup_comment(message: Message, state: FSMContext):
    await safe_delete(message)
    await _finalize_pickup(message, message.from_user, state,
                           comment=(message.text or "").strip())


async def _finalize_pickup(message: Message, user, state: FSMContext, comment: str):
    data = await state.get_data()
    order = {
        "tg_user_id":  user.id,
        "carpet_type": data.get("calc_ctype", ""),
        "area":        data.get("calc_area", 0) or 0,
        "extras":      ",".join(data.get("calc_extras", [])),
        "price":       data.get("calc_total", 0) or 0,
        "address":     data.get("address", ""),
        "phone":       data.get("phone", ""),
        "pickup_time": data.get("pickup_time", ""),
        "comment":     comment,
        "promo":       "",
    }
    order_id = await db_create_order(order)
    await state.clear()

    price_line = f"💰 Сумма: {order['price']} ₽\n" if order["price"] else ""
    pickup_fee_line = ""
    if order["price"] and order["price"] < MIN_FREE_PICKUP:
        pickup_fee_line = f"🚚 Доставка в обе стороны: {PAID_PICKUP_FEE} ₽\n"
    else:
        pickup_fee_line = "🚚 Доставка в обе стороны: бесплатно\n"

    await message.answer(
        f"✅ <b>Заказ на вывоз создан!</b>\n\n"
        f"📦 Номер заказа: <b>#{order_id}</b>\n"
        f"📍 Адрес: {order['address']}\n"
        f"🗓 Желаемая дата: {order['pickup_time']}\n"
        f"📞 Телефон: {order['phone']}\n"
        f"{price_line}"
        f"{pickup_fee_line}\n"
        "📲 <b>Менеджер свяжется с вами для уточнения точного времени.</b>",
        reply_markup=home_kb(),
    )

    # Уведомляем админов
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(
                admin_id,
                f"🆕 <b>Новый заказ #{order_id}</b>\n"
                f"От: @{user.username or '—'} (id {user.id})\n"
                f"📍 {order['address']}\n"
                f"⏰ {order['pickup_time']}\n"
                f"📞 {order['phone']}\n"
                f"💰 {order['price']} ₽\n"
                f"📝 {comment or '—'}",
            )
        except Exception as e:
            logger.warning("Не уведомлён админ %s: %s", admin_id, e)


# ═══════════════════════════ Мои заказы ═══════════════════════════
def order_short(o: dict) -> str:
    return f"#{o['order_id']} — {STATUS_LABELS.get(o['status'], o['status'])}"


@dp.callback_query(F.data == "my_orders")
async def cb_my_orders(call: CallbackQuery):
    orders = await db_user_orders(call.from_user.id)
    if not orders:
        await call.message.edit_text(
            "📦 У вас пока нет заказов.\n\n"
            "Хотите рассчитать стоимость или заказать вывоз? 👇",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🧺 Рассчитать стоимость", callback_data="calc")],
                [InlineKeyboardButton(text="📍 Заказать вывоз",       callback_data="pickup")],
                [InlineKeyboardButton(text="🏠 В главное меню",       callback_data="main_menu")],
            ]),
        )
        await call.answer()
        return

    active = [o for o in orders if o["status"] not in ("delivered", "cancelled")]
    rows = [
        [InlineKeyboardButton(text=order_short(o), callback_data=f"order:{o['order_id']}")]
        for o in (active or orders)
    ]
    archive = [o for o in orders if o["status"] in ("delivered", "cancelled")]
    if archive:
        rows.append([InlineKeyboardButton(
            text=f"📦 Архив ({len(archive)})", callback_data="orders_archive"
        )])
    rows.append([InlineKeyboardButton(text="🏠 В главное меню", callback_data="main_menu")])

    header = "📦 <b>Ваши активные заказы:</b>" if active else "📦 <b>Ваши заказы:</b>"
    await call.message.edit_text(header, reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))
    await call.answer()


@dp.callback_query(F.data == "orders_archive")
async def cb_orders_archive(call: CallbackQuery):
    orders = await db_user_orders(call.from_user.id)
    archive = [o for o in orders if o["status"] in ("delivered", "cancelled")]
    if not archive:
        await call.answer("Архив пуст.", show_alert=True)
        return
    rows = [
        [InlineKeyboardButton(text=order_short(o), callback_data=f"order:{o['order_id']}")]
        for o in archive
    ]
    rows.append([InlineKeyboardButton(text="🔙 К активным", callback_data="my_orders")])
    await call.message.edit_text(
        "📦 <b>Архив заказов:</b>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
    )
    await call.answer()


@dp.callback_query(F.data.startswith("order:"))
async def cb_order_detail(call: CallbackQuery):
    order_id = int(call.data.split(":")[1])
    order = await db_get_order(order_id)
    if not order or order["tg_user_id"] != call.from_user.id:
        await call.answer("Заказ не найден.", show_alert=True)
        return

    history = await db_order_history(order_id)
    hist_lines = []
    for h in history:
        ts = h["ts"][5:16].replace("-", ".")  # MM.DD HH:MM
        hist_lines.append(f"✓ {ts} — {STATUS_LABELS.get(h['status'], h['status'])}")

    extras = order["extras"].split(",") if order["extras"] else []
    text = (
        f"📦 <b>Заказ #{order_id}</b>\n\n"
        f"Статус: {STATUS_LABELS.get(order['status'], order['status'])}\n"
        f"📐 Площадь: {order['area']} м²\n"
        f"🧵 Тип: {CARPET_TYPES.get(order['carpet_type'], {}).get('name', '—')}\n"
        f"➕ Доп. услуги: {extras_names(extras)}\n"
        f"💰 Стоимость: {order['price']} ₽\n"
        f"📍 Адрес: {order['address']}\n"
        f"⏰ Забор: {order['pickup_time']}\n\n"
        f"<b>История статусов:</b>\n" + "\n".join(hist_lines)
    )
    await call.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📞 Позвонить менеджеру", url=f"tel:{COMPANY_PHONE}")],
        [InlineKeyboardButton(text="🔙 К списку заказов",    callback_data="my_orders")],
        [InlineKeyboardButton(text="🏠 В главное меню",      callback_data="main_menu")],
    ]))
    await call.answer()


# ═══════════════════════════ Отзывы и примеры ═══════════════════════════
@dp.callback_query(F.data == "reviews")
async def cb_reviews(call: CallbackQuery):
    reviews = await db_approved_reviews()
    if not reviews:
        text = (
            "⭐ <b>Отзывы и примеры работ</b>\n\n"
            "Пока нет опубликованных отзывов — станьте первым!\n"
            "За отзыв с фото до/после — скидка 10% на следующий заказ. 🎁"
        )
    else:
        text = f"⭐ <b>Отзывы клиентов ({len(reviews)})</b>\n\n"
        for r in reviews[:5]:
            stars = "★" * r["stars"]
            text += f"{stars} <b>{r['name'] or 'Аноним'}</b>\n«{r['text']}»\n\n"
    await call.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="➕ Добавить свой отзыв", callback_data="review_add")],
        [InlineKeyboardButton(text="🏠 В главное меню",      callback_data="main_menu")],
    ]))
    await call.answer()


@dp.callback_query(F.data == "review_add")
async def cb_review_add(call: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(ReviewStates.stars)
    await call.message.edit_text(
        "➕ <b>Добавить отзыв</b>\n\nОцените сервис:",
        reply_markup=stars_kb(),
    )
    await call.answer()


@dp.callback_query(ReviewStates.stars, F.data.startswith("stars:"))
async def cb_review_stars(call: CallbackQuery, state: FSMContext):
    stars = int(call.data.split(":")[1])
    await state.update_data(stars=stars)
    await state.set_state(ReviewStates.name)
    await call.message.edit_text(
        f"Оценка: {'★' * stars}\n\nВаше имя (или напишите «-» чтобы пропустить):"
    )
    await call.answer()


@dp.message(ReviewStates.name)
async def msg_review_name(message: Message, state: FSMContext):
    name = (message.text or "").strip()
    if name == "-":
        name = ""
    await state.update_data(name=name)
    await state.set_state(ReviewStates.text)
    await message.answer("Напишите текст отзыва:")


@dp.message(ReviewStates.text)
async def msg_review_text(message: Message, state: FSMContext):
    text = (message.text or "").strip()
    if len(text) < 5:
        await message.answer("Отзыв слишком короткий, напишите подробнее.")
        return
    await state.update_data(text=text)
    await state.set_state(ReviewStates.photo)
    await message.answer(
        "📎 Прикрепите фото до/после (необязательно) или пропустите.",
        reply_markup=skip_kb("review_skip_photo"),
    )


@dp.callback_query(ReviewStates.photo, F.data == "review_skip_photo")
async def cb_review_skip_photo(call: CallbackQuery, state: FSMContext):
    await _save_review(call.message, call.from_user, state, photo_id="")
    await call.answer()


@dp.message(ReviewStates.photo, F.photo)
async def msg_review_photo(message: Message, state: FSMContext):
    await _save_review(message, message.from_user, state,
                       photo_id=message.photo[-1].file_id)


@dp.message(ReviewStates.photo)
async def msg_review_photo_invalid(message: Message):
    await message.answer(
        "Пришлите фото или нажмите «Пропустить».",
        reply_markup=skip_kb("review_skip_photo"),
    )


async def _save_review(message: Message, user, state: FSMContext, photo_id: str):
    data = await state.get_data()
    review = {
        "tg_user_id": user.id,
        "name":  data.get("name", ""),
        "stars": data.get("stars", 5),
        "text":  data.get("text", ""),
        "photo_id": photo_id,
    }
    review_id = await db_add_review(review)
    await state.clear()
    await message.answer(
        "✅ <b>Спасибо за отзыв!</b>\n\n"
        "Он будет опубликован после проверки модератором.\n"
        "За отзыв вам начислено 100 бонусных рублей! 🎁",
        reply_markup=home_kb(),
    )
    await db_add_bonus(user.id, 100)
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(
                admin_id,
                f"⭐ Новый отзыв #{review_id} на модерацию "
                f"({'★' * review['stars']}). Откройте админ-панель.",
            )
        except Exception:
            pass


# ═══════════════════════════ О нас / Контакты ═══════════════════════════
@dp.callback_query(F.data == "about")
async def cb_about(call: CallbackQuery):
    text = (
        f"🧼 <b>{COMPANY_NAME}</b>\n\n"
        "✅ От 150 ₽/м²\n"
        f"✅ Доставка в обе стороны бесплатно от {MIN_FREE_PICKUP} ₽\n"
        f"✅ Минимальный заказ от {MIN_ORDER} ₽\n"
        "✅ Готовность за 24 часа (не 5 дней!)\n"
        "✅ Гарантия 100% или вернём 20%\n\n"
        f"📍 Цех: {COMPANY_ADDRESS}\n"
        f"📞 Телефон: {COMPANY_PHONE}\n\n"
        "🕒 График: Пн-Вс 8:00-21:00\n\n"
        "🚚 Зона бесплатного вывоза:\nДонецк + Макеевка (все районы)"
    )
    await call.message.edit_text(text, reply_markup=contact_kb())
    await call.answer()


# ═══════════════════════════ Помощь / FAQ ═══════════════════════════
FAQ = {
    "price": (
        "❓ <b>Сколько стоит стирка?</b>\n\n"
        "💰 Цена от 280 ₽/м² и зависит от:\n"
        "• типа ковра (ворс, материал)\n• площади\n"
        "• доп. услуг (пятна, запах)\n\n"
        "🧮 Точную цену посчитает калькулятор в главном меню."
    ),
    "speed": (
        "❓ <b>Как быстро будет готов?</b>\n\n"
        "⏱ Средний срок — <b>24 часа</b>!\n\n"
        "Этапы:\n✓ Забор: сегодня\n✓ Стирка: 2-4 часа\n"
        "✓ Сушка: 4-6 часов\n✓ Доставка: завтра\n\n"
        "⚡ Экспресс-стирка за 6 часов (+30%)."
    ),
    "free": (
        "❓ <b>Бесплатный вывоз — от какой суммы?</b>\n\n"
        f"🚚 Доставка в обе стороны бесплатно от {MIN_FREE_PICKUP} ₽.\n"
        f"При заказе меньше {MIN_FREE_PICKUP} ₽ — доставка в обе стороны {PAID_PICKUP_FEE} ₽.\n\n"
        f"⚠️ Минимальная сумма заказа: {MIN_ORDER} ₽."
    ),
    "transfer": (
        "❓ <b>Как передаётся ковёр?</b>\n\n"
        "🚚 Наш курьер приезжает по адресу в выбранное время, "
        "забирает ковёр и выдаёт квитанцию. После чистки привозит обратно."
    ),
    "guarantee": (
        "❓ <b>Что если ковёр не понравился?</b>\n\n"
        "✅ Гарантия качества 100%. Если результат не устроит — "
        "перестираем бесплатно или вернём 20% стоимости."
    ),
    "subscription": (
        "❓ <b>Как работает подписка?</b>\n\n"
        f"📦 {SUBSCRIPTION_PRICE} ₽ за 2 стирки в год (экономия 20%).\n"
        "Приоритетная очередь, бесплатный вывоз всегда, "
        "скидка 10% на доп. услуги."
    ),
}

FAQ_TITLES = {
    "price":        "❓ Сколько стоит стирка?",
    "speed":        "❓ Как быстро будет готов?",
    "free":         "❓ Бесплатный вывоз — от какой суммы?",
    "transfer":     "❓ Как передаётся ковёр?",
    "guarantee":    "❓ Если ковёр не понравился?",
    "subscription": "❓ Как работает подписка?",
}


@dp.callback_query(F.data == "faq")
async def cb_faq(call: CallbackQuery):
    rows = [
        [InlineKeyboardButton(text=title, callback_data=f"faq:{key}")]
        for key, title in FAQ_TITLES.items()
    ]
    rows.append([InlineKeyboardButton(text="📞 Задать другой вопрос", url=f"tel:{COMPANY_PHONE}")])
    rows.append([InlineKeyboardButton(text="🏠 В главное меню", callback_data="main_menu")])
    await call.message.edit_text(
        "❓ <b>Частые вопросы</b>\n\nВыберите вопрос 👇",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
    )
    await call.answer()


@dp.callback_query(F.data.startswith("faq:"))
async def cb_faq_answer(call: CallbackQuery):
    key = call.data.split(":")[1]
    text = FAQ.get(key, "Вопрос не найден.")
    await call.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔙 К вопросам",     callback_data="faq")],
        [InlineKeyboardButton(text="🏠 В главное меню", callback_data="main_menu")],
    ]))
    await call.answer()


# ═══════════════════════════ Акции, подписка, рефералы, B2B ═══════════════════════════
@dp.callback_query(F.data == "promo_menu")
async def cb_promo_menu(call: CallbackQuery):
    user = await db_get_user(call.from_user.id)
    bonus = user["bonus"] if user else 0
    sub = "✅ активна" if (user and user["is_subscriber"]) else "не активна"
    text = (
        "🎁 <b>Акции и бонусы</b>\n\n"
        f"💰 Ваши бонусы: <b>{bonus} ₽</b>\n"
        f"📦 Подписка: {sub}\n\n"
        "Выберите раздел 👇"
    )
    await call.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📦 Подписка", callback_data="subscription")],
        [InlineKeyboardButton(text="👥 Привести друга (-15%)", callback_data="referral")],
        [InlineKeyboardButton(text="🏢 Партнёрам (риелторы, ЖК)", callback_data="b2b")],
        [InlineKeyboardButton(text="🏠 В главное меню", callback_data="main_menu")],
    ]))
    await call.answer()


@dp.callback_query(F.data == "subscription")
async def cb_subscription(call: CallbackQuery):
    text = (
        "📦 <b>Подписка на стирку ковров</b>\n\n"
        f"<b>{SUBSCRIPTION_PRICE} ₽</b> за 2 стирки в год (экономия 20%)\n\n"
        "✅ Приоритетная очередь\n"
        "✅ Бесплатный вывоз всегда\n"
        "✅ Скидка 10% на доп. услуги\n\n"
        "Чтобы активировать — нажмите кнопку, с вами свяжется менеджер."
    )
    await call.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Хочу подписку", callback_data="sub_request")],
        [InlineKeyboardButton(text="🔙 Назад", callback_data="promo_menu")],
    ]))
    await call.answer()


@dp.callback_query(F.data == "sub_request")
async def cb_sub_request(call: CallbackQuery):
    user = call.from_user
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(
                admin_id,
                f"📦 Запрос на подписку от @{user.username or '—'} (id {user.id})",
            )
        except Exception:
            pass
    await call.answer("Заявка отправлена! Менеджер свяжется с вами.", show_alert=True)


@dp.callback_query(F.data == "referral")
async def cb_referral(call: CallbackQuery):
    me = await bot.get_me()
    link = f"https://t.me/{me.username}?start=ref_{call.from_user.id}"
    text = (
        "👥 <b>Приведи друга!</b>\n\n"
        f"Оба получаете скидку {REFERRAL_DISCOUNT}% на следующий заказ.\n"
        "За каждого друга — 200 бонусных рублей.\n\n"
        "Ваша персональная ссылка:\n"
        f"<code>{link}</code>\n\n"
        "Отправьте её друзьям 👆"
    )
    await call.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔙 Назад", callback_data="promo_menu")],
    ]))
    await call.answer()


@dp.callback_query(F.data == "b2b")
async def cb_b2b(call: CallbackQuery, state: FSMContext):
    await state.set_state(B2BStates.contact)
    await call.message.edit_text(
        "🏢 <b>Партнёрская программа</b>\n\n"
        "Для риелторов, управляющих ЖК и клининговых компаний:\n"
        "✅ Скидка 25% для ваших клиентов\n"
        "✅ Вы получаете 10% комиссии\n"
        "✅ Персональный менеджер\n\n"
        "Напишите название компании и контактный телефон — "
        "мы свяжемся с вами.",
    )
    await call.answer()


@dp.message(B2BStates.contact)
async def msg_b2b_contact(message: Message, state: FSMContext):
    await state.clear()
    info = (message.text or "").strip()
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(
                admin_id,
                f"🏢 <b>Заявка B2B</b>\n"
                f"От @{message.from_user.username or '—'} (id {message.from_user.id})\n"
                f"{info}",
            )
        except Exception:
            pass
    await message.answer(
        "✅ Заявка отправлена! Наш менеджер свяжется с вами.",
        reply_markup=home_kb(),
    )


# ═══════════════════════════ Админ-панель ═══════════════════════════
@dp.message(Command("admin"))
async def cmd_admin(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        await message.answer("⛔ У вас нет доступа к админ-панели.")
        return
    await state.clear()
    s = await db_stats()
    text = (
        "🛠 <b>Админ-панель</b>\n\n"
        f"📦 Активных заказов: {s['active']}\n"
        f"🆕 Новых сегодня: {s['today_new']}\n"
        f"⏳ Ждут подтверждения: {s['pending']}\n"
        f"💰 Доход сегодня: {s['revenue_today']} ₽\n\n"
        "Выберите действие 👇"
    )
    await message.answer(text, reply_markup=admin_menu_kb())


@dp.callback_query(F.data == "adm_stats")
async def cb_adm_stats(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        await call.answer("Нет доступа.", show_alert=True)
        return
    s = await db_stats()
    text = (
        "📊 <b>Полная статистика</b>\n\n"
        f"👥 Всего пользователей: {s['total_users']}\n"
        f"📦 Всего заказов: {s['total_orders']}\n"
        f"🟢 Активных заказов: {s['active']}\n"
        f"🆕 Новых сегодня: {s['today_new']}\n"
        f"⏳ Ждут подтверждения: {s['pending']}\n\n"
        f"💰 Доход сегодня: {s['revenue_today']} ₽\n"
        f"💵 Доход всего (выдано): {s['revenue_total']} ₽"
    )
    await call.message.edit_text(text, reply_markup=admin_menu_kb())
    await call.answer()


@dp.callback_query(F.data == "adm_orders")
async def cb_adm_orders(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        await call.answer("Нет доступа.", show_alert=True)
        return
    orders = await db_all_orders()
    if not orders:
        await call.message.edit_text("Заказов пока нет.", reply_markup=admin_menu_kb())
        await call.answer()
        return
    lines = [
        f"#{o['order_id']} | {STATUS_LABELS.get(o['status'], o['status'])} | "
        f"{o['price']}₽ | {o['phone']}"
        for o in orders[:30]
    ]
    text = "📦 <b>Последние заказы</b>\n\n" + "\n".join(lines)
    if len(orders) > 30:
        text += f"\n\n…и ещё {len(orders) - 30}. Полный список — в CSV."
    await call.message.edit_text(text, reply_markup=admin_menu_kb())
    await call.answer()


@dp.callback_query(F.data == "adm_setstatus")
async def cb_adm_setstatus(call: CallbackQuery, state: FSMContext):
    if not is_admin(call.from_user.id):
        await call.answer("Нет доступа.", show_alert=True)
        return
    await state.set_state(AdminStates.set_status_id)
    await call.message.edit_text(
        "✏️ Введите <b>номер заказа</b> для смены статуса (например <code>5</code>)."
    )
    await call.answer()


@dp.message(AdminStates.set_status_id)
async def msg_adm_status_id(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        return
    raw = (message.text or "").strip().lstrip("#")
    if not raw.isdigit():
        await message.answer("Введите число — номер заказа.")
        return
    order = await db_get_order(int(raw))
    if not order:
        await message.answer("Заказ не найден. Попробуйте снова.")
        return
    await state.clear()
    # Кнопки всех статусов
    rows = []
    for st in STATUS_FLOW:
        rows.append([InlineKeyboardButton(
            text=STATUS_LABELS[st], callback_data=f"setst:{order['order_id']}:{st}"
        )])
    await message.answer(
        f"Заказ #{order['order_id']} — текущий статус: "
        f"{STATUS_LABELS.get(order['status'], order['status'])}\n\n"
        "Выберите новый статус:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
    )


# Тексты уведомлений клиенту по каждому статусу
STATUS_NOTIFY = {
    "confirmed":   "✅ Ваш заказ #{oid} подтверждён!\nЖдите звонка перед приездом курьера.",
    "picked_up":   "🚚 Курьер забрал ваш ковёр (заказ #{oid}). Везём в цех!",
    "at_cleaning": "✂️ Ваш ковёр (#{oid}) принят в стирку.\nОжидаемая готовность — в течение 24 часов.",
    "drying":      "💨 Ковёр #{oid} постиран и сушится.",
    "ready":       "📦 Ваш ковёр #{oid} готов к доставке!\nКурьер скоро свяжется с вами.",
    "delivered":   "🎉 Заказ #{oid} доставлен!\nСпасибо, что выбрали нас. Будем рады отзыву ⭐",
    "cancelled":   "❌ Заказ #{oid} отменён.\nЕсли это ошибка — свяжитесь с нами.",
}


@dp.callback_query(F.data.startswith("setst:"))
async def cb_set_status_apply(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        await call.answer("Нет доступа.", show_alert=True)
        return
    _, oid, new_status = call.data.split(":")
    oid = int(oid)
    order = await db_get_order(oid)
    if not order:
        await call.answer("Заказ не найден.", show_alert=True)
        return
    await db_update_status(oid, new_status)
    await call.message.edit_text(
        f"✅ Заказ #{oid} → {STATUS_LABELS.get(new_status, new_status)}",
        reply_markup=admin_menu_kb(),
    )
    await call.answer()

    # Уведомляем клиента
    note = STATUS_NOTIFY.get(new_status)
    if note:
        try:
            await bot.send_message(order["tg_user_id"], note.format(oid=oid))
        except Exception as e:
            logger.warning("Не уведомлён клиент: %s", e)

    # После доставки — ставим напоминание через 8 месяцев и просим отзыв
    if new_status == "delivered":
        reminder = (date.today() + timedelta(days=240)).isoformat()
        await db_set_order_field(oid, "reminder_date", reminder)
        try:
            await bot.send_message(
                order["tg_user_id"],
                "Оцените, пожалуйста, наш сервис:",
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(text="⭐ Оставить отзыв", callback_data="review_add")],
                ]),
            )
        except Exception:
            pass


@dp.callback_query(F.data == "adm_reviews")
async def cb_adm_reviews(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        await call.answer("Нет доступа.", show_alert=True)
        return
    pending = await db_pending_reviews()
    if not pending:
        await call.message.edit_text(
            "✅ Нет отзывов на модерации.", reply_markup=admin_menu_kb()
        )
        await call.answer()
        return
    r = pending[0]
    text = (
        f"⭐ <b>Отзыв на модерации</b> ({len(pending)} в очереди)\n\n"
        f"{'★' * r['stars']}\n"
        f"Имя: {r['name'] or 'Аноним'}\n\n"
        f"«{r['text']}»"
    )
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Опубликовать", callback_data=f"revok:{r['id']}")],
        [InlineKeyboardButton(text="⏭ Пропустить",    callback_data="adm_reviews")],
        [InlineKeyboardButton(text="🔙 В админку",     callback_data="adm_back")],
    ])
    if r["photo_id"]:
        await call.message.answer_photo(r["photo_id"], caption=text, reply_markup=kb)
    else:
        await call.message.edit_text(text, reply_markup=kb)
    await call.answer()


@dp.callback_query(F.data.startswith("revok:"))
async def cb_review_approve(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        await call.answer("Нет доступа.", show_alert=True)
        return
    review_id = int(call.data.split(":")[1])
    await db_approve_review(review_id)
    await call.answer("Отзыв опубликован ✅", show_alert=True)
    await cb_adm_reviews(call)


@dp.callback_query(F.data == "adm_back")
async def cb_adm_back(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        await call.answer("Нет доступа.", show_alert=True)
        return
    s = await db_stats()
    await call.message.answer(
        "🛠 <b>Админ-панель</b>\n\n"
        f"📦 Активных: {s['active']} | 🆕 сегодня: {s['today_new']}\n"
        f"💰 Доход сегодня: {s['revenue_today']} ₽",
        reply_markup=admin_menu_kb(),
    )
    await call.answer()


@dp.callback_query(F.data == "adm_broadcast")
async def cb_adm_broadcast(call: CallbackQuery, state: FSMContext):
    if not is_admin(call.from_user.id):
        await call.answer("Нет доступа.", show_alert=True)
        return
    await state.set_state(AdminStates.broadcast)
    await call.message.edit_text("📢 Отправьте текст рассылки для всех клиентов.")
    await call.answer()


@dp.message(AdminStates.broadcast)
async def msg_broadcast(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        return
    await state.clear()
    text = message.text or ""
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT tg_user_id FROM users") as cur:
            ids = [r[0] for r in await cur.fetchall()]
    sent = failed = 0
    for uid in ids:
        try:
            await bot.send_message(uid, f"📢 {text}")
            sent += 1
        except Exception:
            failed += 1
        await asyncio.sleep(0.05)
    await message.answer(
        f"Рассылка завершена. Отправлено: {sent}, ошибок: {failed}.",
        reply_markup=admin_menu_kb(),
    )


@dp.callback_query(F.data == "adm_export")
async def cb_adm_export(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        await call.answer("Нет доступа.", show_alert=True)
        return
    orders = await db_all_orders()
    buf = io.StringIO()
    cols = ["order_id", "tg_user_id", "carpet_type", "area", "extras", "price",
            "address", "phone", "pickup_time", "comment", "status", "created_at"]
    w = csv.DictWriter(buf, fieldnames=cols, extrasaction="ignore")
    w.writeheader()
    w.writerows(orders)
    data = buf.getvalue().encode("utf-8-sig")
    await call.message.answer_document(
        BufferedInputFile(data, filename=f"orders_{date.today().isoformat()}.csv"),
        caption="📤 Экспорт всех заказов",
    )
    await call.answer()


# ═══════════════════════════ Планировщик: напоминания ═══════════════════════════
async def reminder_job():
    today = date.today().isoformat()
    logger.info("Проверка напоминаний на %s", today)
    for o in await db_due_reminders(today):
        try:
            await bot.send_message(
                o["tg_user_id"],
                "🧼 <b>Пора постирать ковёр!</b>\n\n"
                "Прошло 8 месяцев с последней стирки. "
                "Пыль и клещи накапливаются в ворсе.\n\n"
                "🎁 Скидка 15% по промокоду <code>CLEAN10</code> — закажите вывоз!",
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(text="📍 Заказать вывоз", callback_data="pickup")],
                    [InlineKeyboardButton(text="🏠 В меню", callback_data="main_menu")],
                ]),
            )
            await db_set_order_field(o["order_id"], "reminder_date", "")
        except Exception as e:
            logger.warning("Напоминание не отправлено: %s", e)


def setup_scheduler() -> AsyncIOScheduler:
    sched = AsyncIOScheduler()
    sched.add_job(reminder_job, "cron", hour=REMINDER_HOUR, minute=REMINDER_MINUTE)
    return sched


# ═══════════════════════════ Fallback ═══════════════════════════
@dp.message()
async def fallback(message: Message):
    await message.answer(
        "Не понял команду. Воспользуйтесь меню 👇",
        reply_markup=main_menu_kb(),
    )


# ═══════════════════════════ Запуск ═══════════════════════════
async def main():
    await db_init()
    sched = setup_scheduler()
    sched.start()
    logger.info("Бот запущен.")
    await bot.delete_webhook(drop_pending_updates=False)
    try:
        await dp.start_polling(bot)
    finally:
        sched.shutdown(wait=False)
        await bot.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logger.info("Бот остановлен.")
