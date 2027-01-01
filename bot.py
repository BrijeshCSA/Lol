import asyncio
import logging
import os
import random
import sqlite3
import threading
import time
from datetime import datetime

from aiogram import Bot, Dispatcher, F, Router, BaseMiddleware
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    Message,
    CallbackQuery,
    InlineKeyboardMarkup,
    InlineKeyboardButton,
)

try:
    from aiogram.client.default import DefaultBotProperties
except ImportError:
    DefaultBotProperties = None

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ==================== НАСТРОЙКИ ORBIT ====================

BOT_TOKEN = os.getenv("BOT_TOKEN") or "3695:LEYsuclp3-yXqwf6WJEXf_7Jfzi_omNM"
ADMIN_IDS = {
    int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()
}
DB_PATH = os.getenv("DB_PATH", "game.db")
TAX = float(os.getenv("TAX", "0.05"))
API_BASE = os.getenv("API_BASE", "https://app.orbitcall.ru")

ITEMS = {
    "coin":    {"name": "🪙 Обычная монета",    "price": 100,   "sell": 50,   "desc": "Обычная монетка."},
    "silver":  {"name": "🥈 Серебряная монета", "price": 500,   "sell": 250,  "desc": "Блестит получше."},
    "gold":    {"name": "🥇 Золотая монета",    "price": 2000,  "sell": 1000, "desc": "Настоящее золото."},
    "pickaxe": {"name": "⛏️ Кирка",            "price": 800,   "sell": 400,  "desc": "Для добычи руды."},
    "sword":   {"name": "⚔️ Меч",              "price": 1500,  "sell": 750,  "desc": "Острое оружие."},
    "shield":  {"name": "🛡️ Щит",              "price": 1200,  "sell": 600,  "desc": "Надёжная защита."},
    "potion":  {"name": "🧪 Зелье",             "price": 300,   "sell": 150,  "desc": "Восстанавливает силы."},
    "gem":     {"name": "💎 Кристалл",          "price": 5000,  "sell": 2500, "desc": "Редкий и дорогой."},
    "crown":   {"name": "👑 Корона",            "price": 10000, "sell": 5000, "desc": "Символ власти."},
}

router = Router()
DB_LOCK = threading.RLock()


# ==================== SQLITE (без aiosqlite) ====================

def _sync_db(fn):
    with DB_LOCK:
        return fn()


async def run_db(fn):
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, _sync_db, fn)


def _connect():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


def _db_init_sync():
    with _connect() as db:
        db.executescript("""
        CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY,
            username TEXT,
            first_name TEXT,
            balance INTEGER DEFAULT 100,
            level INTEGER DEFAULT 1,
            xp INTEGER DEFAULT 0,
            last_daily INTEGER DEFAULT 0,
            last_work INTEGER DEFAULT 0,
            banned INTEGER DEFAULT 0,
            created_at INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS inventory (
            user_id INTEGER,
            item_id TEXT,
            quantity INTEGER DEFAULT 0,
            UNIQUE(user_id, item_id)
        );
        CREATE TABLE IF NOT EXISTS auctions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            seller_id INTEGER,
            item_id TEXT,
            quantity INTEGER,
            start_price INTEGER,
            current_price INTEGER,
            current_bidder INTEGER DEFAULT NULL,
            buyout INTEGER DEFAULT 0,
            ends_at INTEGER,
            active INTEGER DEFAULT 1,
            created_at INTEGER
        );
        CREATE TABLE IF NOT EXISTS bids (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            auction_id INTEGER,
            user_id INTEGER,
            amount INTEGER,
            created_at INTEGER
        );
        CREATE TABLE IF NOT EXISTS transactions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            amount INTEGER,
            reason TEXT,
            created_at INTEGER
        );
        """)


async def db_init():
    await run_db(_db_init_sync)


async def ensure_user(user_id, username, first_name):
    def op():
        with _connect() as db:
            cur = db.execute("SELECT user_id FROM users WHERE user_id=?", (user_id,))
            row = cur.fetchone()
            if row:
                db.execute(
                    "UPDATE users SET username=?, first_name=? WHERE user_id=?",
                    (username, first_name, user_id),
                )
            else:
                db.execute(
                    "INSERT INTO users (user_id, username, first_name, balance, created_at) VALUES (?,?,?,?,?)",
                    (user_id, username, first_name, 100, int(time.time())),
                )
    await run_db(op)


async def get_user(user_id):
    def op():
        with _connect() as db:
            cur = db.execute("SELECT * FROM users WHERE user_id=?", (user_id,))
            row = cur.fetchone()
            return dict(row) if row else None
    return await run_db(op)


async def update_user(user_id, **kwargs):
    if not kwargs:
        return

    def op():
        cols = ", ".join(f"{k}=?" for k in kwargs)
        vals = list(kwargs.values()) + [user_id]
        with _connect() as db:
            db.execute(f"UPDATE users SET {cols} WHERE user_id=?", vals)
    await run_db(op)


async def add_balance(user_id, amount, reason="unknown"):
    def op():
        with _connect() as db:
            db.execute("UPDATE users SET balance = balance + ? WHERE user_id=?", (amount, user_id))
            db.execute(
                "INSERT INTO transactions (user_id, amount, reason, created_at) VALUES (?,?,?,?)",
                (user_id, amount, reason, int(time.time())),
            )
    await run_db(op)


async def add_item(user_id, item_id, qty=1):
    def op():
        with _connect() as db:
            db.execute(
                "INSERT INTO inventory (user_id, item_id, quantity) VALUES (?,?,?) "
                "ON CONFLICT(user_id, item_id) DO UPDATE SET quantity = quantity + ?",
                (user_id, item_id, qty, qty),
            )
    await run_db(op)


async def remove_item(user_id, item_id, qty=1):
    def op():
        with _connect() as db:
            cur = db.execute(
                "SELECT quantity FROM inventory WHERE user_id=? AND item_id=?",
                (user_id, item_id),
            )
            row = cur.fetchone()
            if not row or row[0] < qty:
                return False
            db.execute(
                "UPDATE inventory SET quantity = quantity - ? WHERE user_id=? AND item_id=?",
                (qty, user_id, item_id),
            )
            db.execute(
                "DELETE FROM inventory WHERE user_id=? AND item_id=? AND quantity<=0",
                (user_id, item_id),
            )
            return True
    return await run_db(op)


async def get_inventory(user_id):
    def op():
        with _connect() as db:
            cur = db.execute(
                "SELECT item_id, quantity FROM inventory WHERE user_id=? AND quantity>0",
                (user_id,),
            )
            return [dict(r) for r in cur.fetchall()]
    return await run_db(op)


async def add_xp(user_id, amount):
    user = await get_user(user_id)
    if not user:
        return False
    xp = user["xp"] + amount
    level = user["level"]
    leveled = False
    while xp >= level * 100:
        xp -= level * 100
        level += 1
        leveled = True
    await update_user(user_id, xp=xp, level=level)
    return leveled


# ==================== КЛАВИАТУРЫ ====================

def back_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="menu_main")]
    ])


def main_menu_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="👤 Профиль", callback_data="menu_profile"),
         InlineKeyboardButton(text="💰 Баланс", callback_data="menu_balance")],
        [InlineKeyboardButton(text="🎁 Ежедневно", callback_data="menu_daily"),
         InlineKeyboardButton(text="💼 Работать", callback_data="menu_work")],
        [InlineKeyboardButton(text="🛒 Магазин", callback_data="menu_shop"),
         InlineKeyboardButton(text="🎒 Инвентарь", callback_data="menu_inventory")],
        [InlineKeyboardButton(text="🏆 Топ игроков", callback_data="menu_top"),
         InlineKeyboardButton(text="🔨 Аукцион", callback_data="menu_auction")],
    ])


# ==================== ПРОВЕРКА АДМИНА ЧЕРЕЗ ORBIT API ====================

ADMIN_STATUSES = {"administrator", "creator", "admin", "owner", "moderator"}


async def is_admin(bot: Bot, event) -> bool:
    user = getattr(event, "from_user", None)
    if not user:
        return False
    if user.id in ADMIN_IDS:
        return True

    chat = event.chat if isinstance(event, Message) else getattr(getattr(event, "message", None), "chat", None)
    if not chat or chat.type == "private":
        return False

    # 1) getChatMember через Orbit API
    try:
        member = await bot.get_chat_member(chat.id, user.id)
        status = getattr(member, "status", "")
        status_val = status.value if hasattr(status, "value") else str(status).lower()
        if str(status_val).lower() in ADMIN_STATUSES:
            return True
    except Exception:
        pass

    # 2) Резерв: getChatAdministrators через Orbit API
    try:
        admins = await bot.get_chat_administrators(chat.id)
        for adm in admins:
            u = getattr(adm, "user", None)
            if u and u.id == user.id:
                return True
    except Exception:
        pass

    return False


# ==================== MIDDLEWARE ====================

class UserMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        user = getattr(event, "from_user", None)
        if user:
            u = await get_user(user.id)
            if not u:
                await ensure_user(user.id, user.username or "", user.first_name or "")
            elif u["banned"] and user.id not in ADMIN_IDS:
                if isinstance(event, Message):
                    await event.answer("🚫 Вы забанены в боте.")
                elif isinstance(event, CallbackQuery):
                    await event.answer("🚫 Вы забанены в боте.", show_alert=True)
                return
        return await handler(event, data)


# ==================== FSM ====================

class BidState(StatesGroup):
    amount = State()


class CreateAuction(StatesGroup):
    item = State()
    qty = State()
    start_price = State()
    buyout = State()
    duration = State()


# ==================== БАЗОВЫЕ КОМАНДЫ ====================

@router.message(CommandStart())
async def cmd_start(message: Message):
    await ensure_user(
        message.from_user.id,
        message.from_user.username or "",
        message.from_user.first_name or "",
    )
    user = await get_user(message.from_user.id)
    await message.answer(
        f"👋 Привет, <b>{message.from_user.first_name}</b>!\n\n"
        f"Добро пожаловать в игровой бот!\n"
        f"💰 Баланс: <b>{user['balance']}</b>\n"
        f"⭐ Уровень: <b>{user['level']}</b>\n\n"
        f"Выбери действие:",
        reply_markup=main_menu_kb(),
    )


@router.message(Command("menu"))
async def cmd_menu(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("🏠 Главное меню:", reply_markup=main_menu_kb())


@router.message(Command("help"))
async def cmd_help(message: Message):
    await message.answer(
        "📖 <b>Помощь</b>\n\n"
        "/start — регистрация\n"
        "/menu — меню\n"
        "/profile — профиль\n"
        "/daily — ежедневный бонус\n"
        "/work — работа\n"
        "/shop — магазин\n"
        "/inventory — инвентарь\n"
        "/top — топ игроков\n"
        "/auction — аукцион\n"
        "/transfer &lt;user_id&gt; &lt;amount&gt; — перевод\n"
        "/id — узнать свой ID\n"
        "/cancel — отменить действие"
    )


@router.message(Command("id"))
async def cmd_id(message: Message):
    await message.answer(
        f"🆔 Ваш ID: <code>{message.from_user.id}</code>\n"
        f"💬 ID чата: <code>{message.chat.id}</code>"
    )


@router.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("❌ Отменено.")


@router.message(Command("profile"))
async def cmd_profile(message: Message):
    user = await get_user(message.from_user.id)
    inv = await get_inventory(message.from_user.id)
    await message.answer(
        f"👤 <b>Профиль</b>\n\n"
        f"🆔 ID: <code>{user['user_id']}</code>\n"
        f"👤 Имя: {user['first_name']}\n"
        f"💰 Баланс: <b>{user['balance']}</b>\n"
        f"⭐ Уровень: <b>{user['level']}</b>\n"
        f"✨ XP: {user['xp']} / {user['level'] * 100}\n"
        f"🎒 Предметов: {sum(i['quantity'] for i in inv)}\n"
    )


# ==================== ЭКОНОМИКА ====================

async def do_daily_logic(user_id):
    user = await get_user(user_id)
    now = int(time.time())
    cooldown = 24 * 3600
    if now - user["last_daily"] < cooldown:
        rem = cooldown - (now - user["last_daily"])
        return False, f"⏳ Уже получено. Ждать: {rem//3600}ч {(rem%3600)//60}м {rem%60}с"
    reward = random.randint(100, 500)
    await add_balance(user_id, reward, "daily")
    await update_user(user_id, last_daily=now)
    leveled = await add_xp(user_id, 20)
    text = f"🎁 Ежедневный бонус: <b>{reward}</b> монет!"
    if leveled:
        text += "\n🎉 Вы повысили уровень!"
    return True, text


async def do_work_logic(user_id):
    user = await get_user(user_id)
    now = int(time.time())
    cooldown = 3600
    if now - user["last_work"] < cooldown:
        rem = cooldown - (now - user["last_work"])
        return False, f"⏳ Уже работали. Ждать: {rem//60}м {rem%60}с"
    reward = random.randint(50, 200)
    await add_balance(user_id, reward, "work")
    await update_user(user_id, last_work=now)
    leveled = await add_xp(user_id, random.randint(5, 15))
    text = f"💼 Вы заработали <b>{reward}</b> монет!"
    if leveled:
        text += "\n🎉 Вы повысили уровень!"
    return True, text


@router.message(Command("daily"))
async def cmd_daily(message: Message):
    _, text = await do_daily_logic(message.from_user.id)
    await message.answer(text)


@router.message(Command("work"))
async def cmd_work(message: Message):
    _, text = await do_work_logic(message.from_user.id)
    await message.answer(text)


@router.message(Command("transfer"))
async def cmd_transfer(message: Message):
    parts = message.text.split()
    if len(parts) != 3:
        await message.answer("Использование: /transfer &lt;user_id&gt; &lt;amount&gt;")
        return
    try:
        to_id = int(parts[1])
        amount = int(parts[2])
    except ValueError:
        await message.answer("Неверные параметры.")
        return
    if amount <= 0:
        await message.answer("Сумма должна быть положительной.")
        return
    if to_id == message.from_user.id:
        await message.answer("Нельзя перевести себе.")
        return
    user = await get_user(message.from_user.id)
    if user["balance"] < amount:
        await message.answer(f"❌ Недостаточно средств. У вас {user['balance']}.")
        return
    to_user = await get_user(to_id)
    if not to_user:
        await message.answer("Получатель не найден (он должен сначала запустить бота).")
        return
    await add_balance(message.from_user.id, -amount, f"transfer to {to_id}")
    await add_balance(to_id, amount, f"transfer from {message.from_user.id}")
    await message.answer(f"✅ Переведено {amount} монет пользователю <code>{to_id}</code>.")
    try:
        await message.bot.send_message(
            to_id,
            f"💸 Вам перевели <b>{amount}</b> монет от <code>{message.from_user.id}</code>.",
        )
    except Exception:
        pass


# ==================== CALLBACK МЕНЮ ====================

@router.callback_query(F.data == "menu_main")
async def cb_main(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.message.edit_text("🏠 Главное меню\n\nВыбери действие:", reply_markup=main_menu_kb())
    await callback.answer()


@router.callback_query(F.data == "menu_profile")
async def cb_profile(callback: CallbackQuery):
    user = await get_user(callback.from_user.id)
    inv = await get_inventory(callback.from_user.id)
    await callback.message.edit_text(
        f"👤 <b>Профиль</b>\n\n"
        f"🆔 ID: <code>{user['user_id']}</code>\n"
        f"👤 Имя: {user['first_name']}\n"
        f"💰 Баланс: <b>{user['balance']}</b>\n"
        f"⭐ Уровень: <b>{user['level']}</b>\n"
        f"✨ XP: {user['xp']} / {user['level'] * 100}\n"
        f"🎒 Предметов: {sum(i['quantity'] for i in inv)}\n",
        reply_markup=back_kb(),
    )
    await callback.answer()


@router.callback_query(F.data == "menu_balance")
async def cb_balance(callback: CallbackQuery):
    user = await get_user(callback.from_user.id)
    await callback.message.edit_text(
        f"💰 Ваш баланс: <b>{user['balance']}</b> монет.",
        reply_markup=back_kb(),
    )
    await callback.answer()


@router.callback_query(F.data == "menu_daily")
async def cb_daily(callback: CallbackQuery):
    ok, text = await do_daily_logic(callback.from_user.id)
    if ok:
        await callback.message.edit_text(text, reply_markup=back_kb())
        await callback.answer()
    else:
        await callback.answer(text, show_alert=True)


@router.callback_query(F.data == "menu_work")
async def cb_work(callback: CallbackQuery):
    ok, text = await do_work_logic(callback.from_user.id)
    if ok:
        await callback.message.edit_text(text, reply_markup=back_kb())
        await callback.answer()
    else:
        await callback.answer(text, show_alert=True)


async def get_top_text():
    def op():
        with _connect() as db:
            cur = db.execute(
                "SELECT first_name, balance, level FROM users WHERE banned=0 ORDER BY balance DESC LIMIT 10"
            )
            return cur.fetchall()
    rows = await run_db(op)
    lines = ["🏆 <b>Топ игроков</b>\n"]
    for i, r in enumerate(rows, 1):
        medal = {1: "🥇", 2: "🥈", 3: "🥉"}.get(i, f"{i}.")
        lines.append(f"{medal} {r['first_name']} — <b>{r['balance']}</b> 💰 (ур. {r['level']})")
    return "\n".join(lines)


@router.callback_query(F.data == "menu_top")
async def cb_top(callback: CallbackQuery):
    await callback.message.edit_text(await get_top_text(), reply_markup=back_kb())
    await callback.answer()


@router.message(Command("top"))
async def cmd_top(message: Message):
    await message.answer(await get_top_text())


# ==================== МАГАЗИН ====================

def shop_kb():
    kb = InlineKeyboardMarkup(inline_keyboard=[])
    for item_id, item in ITEMS.items():
        kb.inline_keyboard.append([InlineKeyboardButton(
            text=f"{item['name']} — {item['price']} 💰",
            callback_data=f"shop_item:{item_id}",
        )])
    kb.inline_keyboard.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="menu_main")])
    return kb


@router.message(Command("shop"))
async def cmd_shop(message: Message):
    await message.answer("🛒 <b>Магазин</b>\n\nВыбери предмет:", reply_markup=shop_kb())


@router.callback_query(F.data == "menu_shop")
async def cb_shop(callback: CallbackQuery):
    await callback.message.edit_text("🛒 <b>Магазин</b>\n\nВыбери предмет:", reply_markup=shop_kb())
    await callback.answer()


@router.callback_query(F.data.startswith("shop_item:"))
async def cb_shop_item(callback: CallbackQuery):
    item_id = callback.data.split(":")[1]
    item = ITEMS.get(item_id)
    if not item:
        await callback.answer("Предмет не найден", show_alert=True)
        return
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="Купить 1", callback_data=f"shop_buy:{item_id}:1"),
         InlineKeyboardButton(text="Купить 5", callback_data=f"shop_buy:{item_id}:5")],
        [InlineKeyboardButton(text="Купить 10", callback_data=f"shop_buy:{item_id}:10"),
         InlineKeyboardButton(text="Купить 50", callback_data=f"shop_buy:{item_id}:50")],
        [InlineKeyboardButton(text="⬅️ В магазин", callback_data="menu_shop")],
    ])
    await callback.message.edit_text(
        f"{item['name']}\n\n📝 {item['desc']}\n💰 Цена: <b>{item['price']}</b>\n💸 Продажа: <b>{item['sell']}</b>",
        reply_markup=kb,
    )
    await callback.answer()


@router.callback_query(F.data.startswith("shop_buy:"))
async def cb_shop_buy(callback: CallbackQuery):
    _, item_id, qty_s = callback.data.split(":")
    qty = int(qty_s)
    item = ITEMS.get(item_id)
    if not item:
        await callback.answer("Предмет не найден", show_alert=True)
        return
    total = item["price"] * qty
    user = await get_user(callback.from_user.id)
    if user["balance"] < total:
        await callback.answer(f"❌ Недостаточно средств! Нужно {total}, у вас {user['balance']}", show_alert=True)
        return
    await add_balance(callback.from_user.id, -total, f"buy {item_id} x{qty}")
    await add_item(callback.from_user.id, item_id, qty)
    await callback.answer(f"✅ Куплено: {item['name']} x{qty} за {total}", show_alert=True)


# ==================== ИНВЕНТАРЬ ====================

@router.message(Command("inventory"))
async def cmd_inventory(message: Message):
    inv = await get_inventory(message.from_user.id)
    if not inv:
        await message.answer("🎒 Инвентарь пуст.")
        return
    lines = ["🎒 <b>Инвентарь</b>\n"]
    for e in inv:
        item = ITEMS.get(e["item_id"])
        if item:
            lines.append(f"{item['name']} — <b>{e['quantity']}</b> шт.")
    await message.answer("\n".join(lines))


@router.callback_query(F.data == "menu_inventory")
async def cb_inventory(callback: CallbackQuery):
    inv = await get_inventory(callback.from_user.id)
    if not inv:
        await callback.message.edit_text("🎒 Инвентарь пуст.", reply_markup=back_kb())
        await callback.answer()
        return
    lines = ["🎒 <b>Инвентарь</b>\n"]
    kb = InlineKeyboardMarkup(inline_keyboard=[])
    for e in inv:
        item = ITEMS.get(e["item_id"])
        if not item:
            continue
        lines.append(f"{item['name']} — <b>{e['quantity']}</b> шт.")
        kb.inline_keyboard.append([InlineKeyboardButton(
            text=f"Продать 1× {item['name']} ({item['sell']}💰)",
            callback_data=f"sell:{e['item_id']}:1",
        )])
    kb.inline_keyboard.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="menu_main")])
    await callback.message.edit_text("\n".join(lines), reply_markup=kb)
    await callback.answer()


@router.callback_query(F.data.startswith("sell:"))
async def cb_sell(callback: CallbackQuery):
    _, item_id, qty_s = callback.data.split(":")
    qty = int(qty_s)
    item = ITEMS.get(item_id)
    if not item:
        await callback.answer("Предмет не найден", show_alert=True)
        return
    ok = await remove_item(callback.from_user.id, item_id, qty)
    if not ok:
        await callback.answer("❌ Недостаточно предметов", show_alert=True)
        return
    reward = item["sell"] * qty
    await add_balance(callback.from_user.id, reward, f"sell {item_id} x{qty}")
    await callback.answer(f"✅ Продано {item['name']} x{qty} за {reward}", show_alert=True)


# ==================== АУКЦИОН ====================

@router.message(Command("auction"))
async def cmd_auction(message: Message):
    await message.answer(
        "🔨 Аукцион:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="📋 Список лотов", callback_data="menu_auction")],
            [InlineKeyboardButton(text="➕ Создать лот", callback_data="auc_create")],
        ]),
    )


def _fetch_active_auctions():
    with _connect() as db:
        cur = db.execute(
            "SELECT a.*, u.first_name as seller_name FROM auctions a "
            "LEFT JOIN users u ON a.seller_id=u.user_id "
            "WHERE a.active=1 ORDER BY a.ends_at ASC LIMIT 20"
        )
        return [dict(r) for r in cur.fetchall()]


@router.callback_query(F.data == "menu_auction")
async def cb_auction(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    now = int(time.time())
    rows = await run_db(_fetch_active_auctions)

    lines = ["🔨 <b>Активные лоты</b>\n"]
    kb = InlineKeyboardMarkup(inline_keyboard=[])

    if not rows:
        lines.append("Активных лотов нет.")
    else:
        for a in rows:
            item = ITEMS.get(a["item_id"])
            if not item:
                continue
            rem = max(0, a["ends_at"] - now)
            leader = f" (лидер: <code>{a['current_bidder']}</code>)" if a["current_bidder"] else ""
            lines.append(
                f"\n<b>#{a['id']}</b> {item['name']} x{a['quantity']}\n"
                f"  💰 Текущая ставка: <b>{a['current_price']}</b>{leader}\n"
                f"  ⏳ До конца: {rem//3600}ч {(rem%3600)//60}м\n"
                f"  👤 Продавец: {a['seller_name'] or a['seller_id']}"
                + (f"\n  🎯 Выкуп: {a['buyout']}" if a["buyout"] else "")
            )
            kb.inline_keyboard.append([InlineKeyboardButton(
                text=f"Ставка #{a['id']} ({a['current_price']})",
                callback_data=f"auc_bid:{a['id']}",
            )])
            if a["buyout"]:
                kb.inline_keyboard.append([InlineKeyboardButton(
                    text=f"Выкупить #{a['id']} ({a['buyout']})",
                    callback_data=f"auc_buyout:{a['id']}",
                )])
            if a["seller_id"] == callback.from_user.id:
                kb.inline_keyboard.append([InlineKeyboardButton(
                    text=f"❌ Отменить лот #{a['id']}",
                    callback_data=f"auc_cancel:{a['id']}",
                )])

    kb.inline_keyboard.append([InlineKeyboardButton(text="➕ Создать лот", callback_data="auc_create")])
    kb.inline_keyboard.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="menu_main")])
    await callback.message.edit_text("\n".join(lines), reply_markup=kb)
    await callback.answer()


async def get_auction(auction_id):
    def op():
        with _connect() as db:
            cur = db.execute("SELECT * FROM auctions WHERE id=?", (auction_id,))
            row = cur.fetchone()
            return dict(row) if row else None
    return await run_db(op)


@router.callback_query(F.data.startswith("auc_bid:"))
async def cb_auc_bid(callback: CallbackQuery, state: FSMContext):
    auction_id = int(callback.data.split(":")[1])
    a = await get_auction(auction_id)
    if not a or not a["active"]:
        await callback.answer("Лот не найден или уже завершён", show_alert=True)
        return
    if a["seller_id"] == callback.from_user.id:
        await callback.answer("Нельзя делать ставку на свой лот", show_alert=True)
        return
    if a["current_bidder"]:
        min_bid = a["current_price"] + max(1, int(a["current_price"] * 0.05))
    else:
        min_bid = max(1, a["start_price"])
    await state.set_state(BidState.amount)
    await state.update_data(auction_id=auction_id, min_bid=min_bid)
    await callback.message.answer(
        f"💰 Введите ставку для лота #{auction_id}\nМинимум: <b>{min_bid}</b>\n(/cancel — отмена)"
    )
    await callback.answer()


@router.message(BidState.amount)
async def process_bid_amount(message: Message, state: FSMContext):
    if message.text.strip().lower() in ("/cancel", "отмена"):
        await state.clear()
        await message.answer("❌ Отменено.")
        return
    try:
        amount = int(message.text.strip())
    except ValueError:
        await message.answer("Введите число.")
        return

    data = await state.get_data()
    auction_id = data["auction_id"]
    uid = message.from_user.id
    now = int(time.time())

    def op():
        with _connect() as db:
            db.execute("BEGIN IMMEDIATE")
            cur = db.execute("SELECT * FROM auctions WHERE id=? AND active=1", (auction_id,))
            row = cur.fetchone()
            if not row:
                db.rollback()
                return "inactive", None, None
            a = dict(row)
            if a["seller_id"] == uid:
                db.rollback()
                return "own", None, None
            if a["current_bidder"]:
                min_bid = a["current_price"] + max(1, int(a["current_price"] * 0.05))
            else:
                min_bid = max(1, a["start_price"])
            if amount < min_bid:
                db.rollback()
                return "low", min_bid, None
            cur2 = db.execute("SELECT balance FROM users WHERE user_id=?", (uid,))
            urow = cur2.fetchone()
            if not urow or urow[0] < amount:
                db.rollback()
                return "poor", (urow[0] if urow else 0), None
            if a["current_bidder"]:
                db.execute(
                    "UPDATE users SET balance = balance + ? WHERE user_id=?",
                    (a["current_price"], a["current_bidder"]),
                )
                db.execute(
                    "INSERT INTO transactions (user_id, amount, reason, created_at) VALUES (?,?,?,?)",
                    (a["current_bidder"], a["current_price"], f"bid refund #{auction_id}", now),
                )
            db.execute("UPDATE users SET balance = balance - ? WHERE user_id=?", (amount, uid))
            db.execute(
                "INSERT INTO transactions (user_id, amount, reason, created_at) VALUES (?,?,?,?)",
                (uid, -amount, f"bid #{auction_id}", now),
            )
            db.execute(
                "UPDATE auctions SET current_price=?, current_bidder=? WHERE id=?",
                (amount, uid, auction_id),
            )
            db.execute(
                "INSERT INTO bids (auction_id, user_id, amount, created_at) VALUES (?,?,?,?)",
                (auction_id, uid, amount, now),
            )
            db.commit()
            return "ok", None, None

    status, val, _ = await run_db(op)
    if status == "inactive":
        await state.clear()
        await message.answer("Лот больше не активен.")
    elif status == "own":
        await state.clear()
        await message.answer("Нельзя ставить на свой лот.")
    elif status == "low":
        await message.answer(f"❌ Ставка слишком мала. Минимум: {val}")
    elif status == "poor":
        await message.answer(f"❌ Недостаточно средств. У вас {val}.")
    else:
        await state.clear()
        await message.answer(f"✅ Ставка <b>{amount}</b> принята на лот #{auction_id}!")


@router.callback_query(F.data.startswith("auc_buyout:"))
async def cb_auc_buyout(callback: CallbackQuery):
    auction_id = int(callback.data.split(":")[1])
    uid = callback.from_user.id
    now = int(time.time())

    def op():
        with _connect() as db:
            db.execute("BEGIN IMMEDIATE")
            cur = db.execute("SELECT * FROM auctions WHERE id=? AND active=1", (auction_id,))
            row = cur.fetchone()
            if not row:
                db.rollback()
                return "notfound", None
            a = dict(row)
            if a["seller_id"] == uid:
                db.rollback()
                return "own", None
            if not a["buyout"]:
                db.rollback()
                return "nobuyout", None
            cur_u = db.execute("SELECT balance FROM users WHERE user_id=?", (uid,))
            urow = cur_u.fetchone()
            if not urow or urow[0] < a["buyout"]:
                db.rollback()
                return "poor", (urow[0] if urow else 0)
            if a["current_bidder"]:
                db.execute(
                    "UPDATE users SET balance = balance + ? WHERE user_id=?",
                    (a["current_price"], a["current_bidder"]),
                )
                db.execute(
                    "INSERT INTO transactions (user_id, amount, reason, created_at) VALUES (?,?,?,?)",
                    (a["current_bidder"], a["current_price"], f"bid refund #{auction_id}", now),
                )
            tax = int(a["buyout"] * TAX)
            seller_get = a["buyout"] - tax
            db.execute("UPDATE users SET balance = balance - ? WHERE user_id=?", (a["buyout"], uid))
            db.execute(
                "INSERT INTO transactions (user_id, amount, reason, created_at) VALUES (?,?,?,?)",
                (uid, -a["buyout"], f"buyout #{auction_id}", now),
            )
            db.execute("UPDATE users SET balance = balance + ? WHERE user_id=?", (seller_get, a["seller_id"]))
            db.execute(
                "INSERT INTO transactions (user_id, amount, reason, created_at) VALUES (?,?,?,?)",
                (a["seller_id"], seller_get, f"sale #{auction_id}", now),
            )
            db.execute(
                "INSERT INTO inventory (user_id, item_id, quantity) VALUES (?,?,?) "
                "ON CONFLICT(user_id, item_id) DO UPDATE SET quantity = quantity + ?",
                (uid, a["item_id"], a["quantity"], a["quantity"]),
            )
            db.execute(
                "UPDATE auctions SET active=0, current_bidder=?, current_price=? WHERE id=?",
                (uid, a["buyout"], auction_id),
            )
            db.commit()
            return "ok", a

    status, val = await run_db(op)
    if status == "notfound":
        await callback.answer("Лот не найден", show_alert=True)
    elif status == "own":
        await callback.answer("Нельзя выкупить свой лот", show_alert=True)
    elif status == "nobuyout":
        await callback.answer("У лота нет выкупа", show_alert=True)
    elif status == "poor":
        await callback.answer(f"❌ Недостаточно средств. У вас {val}", show_alert=True)
    else:
        a = val
        tax = int(a["buyout"] * TAX)
        seller_get = a["buyout"] - tax
        await callback.answer(f"✅ Вы выкупили лот #{auction_id} за {a['buyout']}!", show_alert=True)
        try:
            await callback.bot.send_message(
                a["seller_id"],
                f"🔨 Ваш лот #{auction_id} выкуплен за {a['buyout']} (вы получили {seller_get} после налога).",
            )
        except Exception:
            pass


@router.callback_query(F.data == "auc_create")
async def cb_auc_create(callback: CallbackQuery, state: FSMContext):
    inv = await get_inventory(callback.from_user.id)
    if not inv:
        await callback.answer("У вас нет предметов для продажи", show_alert=True)
        return
    kb = InlineKeyboardMarkup(inline_keyboard=[])
    for e in inv:
        item = ITEMS.get(e["item_id"])
        if not item:
            continue
        kb.inline_keyboard.append([InlineKeyboardButton(
            text=f"{item['name']} (x{e['quantity']})",
            callback_data=f"auc_item:{e['item_id']}",
        )])
    kb.inline_keyboard.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="menu_auction")])
    await state.set_state(CreateAuction.item)
    await callback.message.edit_text("Выбери предмет для продажи:", reply_markup=kb)
    await callback.answer()


@router.callback_query(F.data.startswith("auc_item:"), CreateAuction.item)
async def cb_auc_item(callback: CallbackQuery, state: FSMContext):
    item_id = callback.data.split(":")[1]
    inv = await get_inventory(callback.from_user.id)
    entry = next((e for e in inv if e["item_id"] == item_id), None)
    if not entry:
        await callback.answer("У вас нет этого предмета", show_alert=True)
        return
    await state.update_data(item_id=item_id, max_qty=entry["quantity"])
    await state.set_state(CreateAuction.qty)
    kb = InlineKeyboardMarkup(inline_keyboard=[])
    for q in [1, 5, 10, 50]:
        if q <= entry["quantity"]:
            kb.inline_keyboard.append([InlineKeyboardButton(text=f"x{q}", callback_data=f"auc_qty:{q}")])
    kb.inline_keyboard.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="menu_auction")])
    await callback.message.edit_text(f"Сколько продать {ITEMS[item_id]['name']}?", reply_markup=kb)
    await callback.answer()


@router.callback_query(F.data.startswith("auc_qty:"), CreateAuction.qty)
async def cb_auc_qty(callback: CallbackQuery, state: FSMContext):
    qty = int(callback.data.split(":")[1])
    data = await state.get_data()
    if qty > data["max_qty"]:
        await callback.answer("Недостаточно предметов", show_alert=True)
        return
    await state.update_data(qty=qty)
    await state.set_state(CreateAuction.start_price)
    await callback.message.edit_text("Введите стартовую цену (минимум 1):\n(/cancel — отмена)")
    await callback.answer()


@router.message(CreateAuction.start_price)
async def auc_price(message: Message, state: FSMContext):
    if message.text.strip().lower() in ("/cancel", "отмена"):
        await state.clear()
        await message.answer("❌ Отменено.")
        return
    try:
        price = int(message.text.strip())
        if price < 1:
            raise ValueError
    except ValueError:
        await message.answer("Введите целое число ≥ 1.")
        return
    await state.update_data(start_price=price)
    await state.set_state(CreateAuction.buyout)
    await message.answer("Введите цену выкупа (или 0, чтобы без выкупа):")


@router.message(CreateAuction.buyout)
async def auc_buyout(message: Message, state: FSMContext):
    if message.text.strip().lower() in ("/cancel", "отмена"):
        await state.clear()
        await message.answer("❌ Отменено.")
        return
    try:
        buyout = int(message.text.strip())
        if buyout < 0:
            raise ValueError
    except ValueError:
        await message.answer("Введите целое число ≥ 0.")
        return
    data = await state.get_data()
    if buyout and buyout <= data["start_price"]:
        await message.answer("Выкуп должен быть больше стартовой цены.")
        return
    await state.update_data(buyout=buyout)
    await state.set_state(CreateAuction.duration)
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="1 час", callback_data="auc_dur:3600"),
         InlineKeyboardButton(text="6 часов", callback_data="auc_dur:21600")],
        [InlineKeyboardButton(text="24 часа", callback_data="auc_dur:86400"),
         InlineKeyboardButton(text="3 дня", callback_data="auc_dur:259200")],
        [InlineKeyboardButton(text="7 дней", callback_data="auc_dur:604800")],
    ])
    await message.answer("Выберите длительность:", reply_markup=kb)


@router.callback_query(F.data.startswith("auc_dur:"), CreateAuction.duration)
async def auc_dur(callback: CallbackQuery, state: FSMContext):
    dur = int(callback.data.split(":")[1])
    data = await state.get_data()
    item_id = data["item_id"]
    qty = data["qty"]
    start_price = data["start_price"]
    buyout = data["buyout"]
    ok = await remove_item(callback.from_user.id, item_id, qty)
    if not ok:
        await state.clear()
        await callback.message.edit_text("❌ Недостаточно предметов.")
        await callback.answer()
        return
    ends_at = int(time.time()) + dur
    uid = callback.from_user.id
    now = int(time.time())

    def op():
        with _connect() as db:
            cur = db.execute(
                "INSERT INTO auctions (seller_id, item_id, quantity, start_price, current_price, buyout, ends_at, active, created_at) "
                "VALUES (?,?,?,?,?,?,?,1,?)",
                (uid, item_id, qty, start_price, start_price, buyout, ends_at, now),
            )
            return cur.lastrowid

    auction_id = await run_db(op)
    await state.clear()
    await callback.message.edit_text(
        f"✅ Лот #{auction_id} создан!\n"
        f"{ITEMS[item_id]['name']} x{qty}\n"
        f"Стартовая цена: {start_price}\n"
        f"Выкуп: {buyout if buyout else 'нет'}",
        reply_markup=back_kb(),
    )
    await callback.answer()


@router.callback_query(F.data.startswith("auc_cancel:"))
async def cb_auc_cancel(callback: CallbackQuery):
    auction_id = int(callback.data.split(":")[1])
    uid = callback.from_user.id

    def op():
        with _connect() as db:
            db.execute("BEGIN IMMEDIATE")
            cur = db.execute("SELECT * FROM auctions WHERE id=? AND active=1", (auction_id,))
            row = cur.fetchone()
            if not row:
                db.rollback()
                return "notfound", None
            a = dict(row)
            if a["seller_id"] != uid:
                db.rollback()
                return "notown", None
            if a["current_bidder"]:
                db.rollback()
                return "hasbid", None
            db.execute("UPDATE auctions SET active=0 WHERE id=?", (auction_id,))
            db.execute(
                "INSERT INTO inventory (user_id, item_id, quantity) VALUES (?,?,?) "
                "ON CONFLICT(user_id, item_id) DO UPDATE SET quantity = quantity + ?",
                (uid, a["item_id"], a["quantity"], a["quantity"]),
            )
            db.commit()
            return "ok", a

    status, _ = await run_db(op)
    if status == "notfound":
        await callback.answer("Лот не найден", show_alert=True)
    elif status == "notown":
        await callback.answer("Это не ваш лот", show_alert=True)
    elif status == "hasbid":
        await callback.answer("Нельзя отменить лот, есть ставки", show_alert=True)
    else:
        await callback.answer(f"✅ Лот #{auction_id} отменён, предмет возвращён.", show_alert=True)


# ==================== ФОНОВАЯ ПРОВЕРКА АУКЦИОНОВ ====================

def _get_expired_auctions(now):
    with _connect() as db:
        cur = db.execute("SELECT * FROM auctions WHERE active=1 AND ends_at<=?", (now,))
        return [dict(r) for r in cur.fetchall()]


def _claim_auction(auction_id):
    with _connect() as db:
        cur = db.execute("UPDATE auctions SET active=0 WHERE id=? AND active=1", (auction_id,))
        return cur.rowcount == 1


async def auction_checker(bot: Bot):
    while True:
        try:
            now = int(time.time())
            rows = await run_db(lambda: _get_expired_auctions(now))
            for a in rows:
                claimed = await run_db(lambda aid=a["id"]: _claim_auction(aid))
                if not claimed:
                    continue
                if a["current_bidder"]:
                    tax = int(a["current_price"] * TAX)
                    seller_get = a["current_price"] - tax
                    await add_balance(a["seller_id"], seller_get, f"sale #{a['id']}")
                    await add_item(a["current_bidder"], a["item_id"], a["quantity"])
                    try:
                        await bot.send_message(
                            a["seller_id"],
                            f"🔨 Лот #{a['id']} продан за {a['current_price']}. "
                            f"Вы получили {seller_get} (налог {tax}).",
                        )
                    except Exception:
                        pass
                    try:
                        await bot.send_message(
                            a["current_bidder"],
                            f"🎉 Вы выиграли лот #{a['id']}! "
                            f"Получено: {ITEMS[a['item_id']]['name']} x{a['quantity']}.",
                        )
                    except Exception:
                        pass
                else:
                    await add_item(a["seller_id"], a["item_id"], a["quantity"])
                    try:
                        await bot.send_message(
                            a["seller_id"],
                            f"🔨 Лот #{a['id']} не продан. Предмет возвращён в инвентарь.",
                        )
                    except Exception:
                        pass
        except Exception as e:
            logger.exception(f"auction_checker error: {e}")
        await asyncio.sleep(30)


# ==================== АДМИН-КОМАНДЫ ====================

@router.message(Command("admin"))
async def cmd_admin(message: Message, bot: Bot):
    if not await is_admin(bot, message):
        await message.answer("⛔ У вас нет прав администратора.")
        return
    await message.answer(
        "👑 <b>Админ-панель</b>\n\n"
        "/admin_addcoins &lt;user_id&gt; &lt;amount&gt;\n"
        "/admin_setcoins &lt;user_id&gt; &lt;amount&gt;\n"
        "/admin_ban &lt;user_id&gt;\n"
        "/admin_unban &lt;user_id&gt;\n"
        "/admin_give &lt;user_id&gt; &lt;item_id&gt; &lt;qty&gt;\n"
        "/admin_stats\n"
        "/admin_auctions\n"
        "/admin_forceend &lt;auction_id&gt;\n"
        "/admin_broadcast &lt;text&gt;"
    )


@router.message(Command("admin_addcoins"))
async def cmd_admin_addcoins(message: Message, bot: Bot):
    if not await is_admin(bot, message):
        await message.answer("⛔ Нет прав.")
        return
    parts = message.text.split()
    if len(parts) != 3:
        await message.answer("Использование: /admin_addcoins &lt;user_id&gt; &lt;amount&gt;")
        return
    try:
        uid, amt = int(parts[1]), int(parts[2])
    except ValueError:
        await message.answer("Неверные параметры.")
        return
    if not await get_user(uid):
        await message.answer("Пользователь не найден.")
        return
    await add_balance(uid, amt, f"admin add by {message.from_user.id}")
    await message.answer(f"✅ Пользователю <code>{uid}</code> добавлено {amt} монет.")


@router.message(Command("admin_setcoins"))
async def cmd_admin_setcoins(message: Message, bot: Bot):
    if not await is_admin(bot, message):
        await message.answer("⛔ Нет прав.")
        return
    parts = message.text.split()
    if len(parts) != 3:
        await message.answer("Использование: /admin_setcoins &lt;user_id&gt; &lt;amount&gt;")
        return
    try:
        uid, amt = int(parts[1]), int(parts[2])
    except ValueError:
        await message.answer("Неверные параметры.")
        return
    if not await get_user(uid):
        await message.answer("Пользователь не найден.")
        return
    await update_user(uid, balance=amt)
    await message.answer(f"✅ Баланс пользователя <code>{uid}</code> установлен в {amt}.")


@router.message(Command("admin_ban"))
async def cmd_admin_ban(message: Message, bot: Bot):
    if not await is_admin(bot, message):
        await message.answer("⛔ Нет прав.")
        return
    parts = message.text.split()
    if len(parts) != 2:
        await message.answer("Использование: /admin_ban &lt;user_id&gt;")
        return
    try:
        uid = int(parts[1])
    except ValueError:
        await message.answer("Неверный ID.")
        return
    if not await get_user(uid):
        await message.answer("Пользователь не найден.")
        return
    await update_user(uid, banned=1)
    await message.answer(f"✅ Пользователь <code>{uid}</code> забанен.")


@router.message(Command("admin_unban"))
async def cmd_admin_unban(message: Message, bot: Bot):
    if not await is_admin(bot, message):
        await message.answer("⛔ Нет прав.")
        return
    parts = message.text.split()
    if len(parts) != 2:
        await message.answer("Использование: /admin_unban &lt;user_id&gt;")
        return
    try:
        uid = int(parts[1])
    except ValueError:
        await message.answer("Неверный ID.")
        return
    await update_user(uid, banned=0)
    await message.answer(f"✅ Пользователь <code>{uid}</code> разбанен.")


@router.message(Command("admin_give"))
async def cmd_admin_give(message: Message, bot: Bot):
    if not await is_admin(bot, message):
        await message.answer("⛔ Нет прав.")
        return
    parts = message.text.split()
    if len(parts) != 4:
        await message.answer("Использование: /admin_give &lt;user_id&gt; &lt;item_id&gt; &lt;qty&gt;")
        return
    try:
        uid, qty = int(parts[1]), int(parts[3])
    except ValueError:
        await message.answer("Неверные параметры.")
        return
    item_id = parts[2]
    if item_id not in ITEMS:
        await message.answer(f"Неизвестный предмет. Доступны: {', '.join(ITEMS.keys())}")
        return
    if not await get_user(uid):
        await message.answer("Пользователь не найден.")
        return
    await add_item(uid, item_id, qty)
    await message.answer(f"✅ Выдан предмет {ITEMS[item_id]['name']} x{qty} пользователю <code>{uid}</code>.")


def _stats_sync():
    with _connect() as db:
        row = db.execute("SELECT COUNT(*), COALESCE(SUM(balance),0) FROM users").fetchone()
        active_auc = db.execute("SELECT COUNT(*) FROM auctions WHERE active=1").fetchone()[0]
        banned = db.execute("SELECT COUNT(*) FROM users WHERE banned=1").fetchone()[0]
        tx = db.execute("SELECT COUNT(*) FROM transactions").fetchone()[0]
        return row[0], row[1], active_auc, banned, tx


@router.message(Command("admin_stats"))
async def cmd_admin_stats(message: Message, bot: Bot):
    if not await is_admin(bot, message):
        await message.answer("⛔ Нет прав.")
        return
    users_count, total_balance, active_auc, banned, tx = await run_db(_stats_sync)
    await message.answer(
        f"📊 <b>Статистика</b>\n"
        f"👥 Пользователей: <b>{users_count}</b>\n"
        f"💰 Суммарный баланс: <b>{total_balance}</b>\n"
        f"🔨 Активных лотов: <b>{active_auc}</b>\n"
        f"🚫 Забанено: <b>{banned}</b>\n"
        f"📜 Транзакций: <b>{tx}</b>"
    )


@router.message(Command("admin_auctions"))
async def cmd_admin_auctions(message: Message, bot: Bot):
    if not await is_admin(bot, message):
        await message.answer("⛔ Нет прав.")
        return
    rows = await run_db(_fetch_active_auctions)
    if not rows:
        await message.answer("Активных лотов нет.")
        return
    lines = ["🔨 <b>Активные лоты</b>\n"]
    for a in rows:
        item = ITEMS.get(a["item_id"])
        dt = datetime.fromtimestamp(a["ends_at"]).strftime("%H:%M %d.%m")
        lines.append(
            f"#{a['id']} | {item['name'] if item else a['item_id']} x{a['quantity']} | "
            f"цена: {a['current_price']} | до {dt}"
        )
    await message.answer("\n".join(lines))


@router.message(Command("admin_forceend"))
async def cmd_admin_forceend(message: Message, bot: Bot):
    if not await is_admin(bot, message):
        await message.answer("⛔ Нет прав.")
        return
    parts = message.text.split()
    if len(parts) != 2:
        await message.answer("Использование: /admin_forceend &lt;auction_id&gt;")
        return
    try:
        aid = int(parts[1])
    except ValueError:
        await message.answer("Неверный ID.")
        return

    def op():
        with _connect() as db:
            db.execute(
                "UPDATE auctions SET ends_at=? WHERE id=? AND active=1",
                (int(time.time()) - 1, aid),
            )
    await run_db(op)
    await message.answer(f"✅ Лот #{aid} будет завершён в течение 30 секунд.")


@router.message(Command("admin_broadcast"))
async def cmd_admin_broadcast(message: Message, bot: Bot):
    if not await is_admin(bot, message):
        await message.answer("⛔ Нет прав.")
        return
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.answer("Использование: /admin_broadcast &lt;text&gt;")
        return
    text = parts[1]

    def op():
        with _connect() as db:
            cur = db.execute("SELECT user_id FROM users WHERE banned=0")
            return [r[0] for r in cur.fetchall()]

    users = await run_db(op)
    sent = 0
    for uid in users:
        try:
            await bot.send_message(uid, f"📢 <b>Объявление</b>\n\n{text}")
            sent += 1
            await asyncio.sleep(0.05)
        except Exception:
            pass
    await message.answer(f"✅ Отправлено: {sent}/{len(users)}")


# ==================== ЗАПУСК ЧЕРЕЗ ORBIT ====================

async def main():
    await db_init()

    session = AiohttpSession(
        api=TelegramAPIServer.from_base(API_BASE)
    )

    if DefaultBotProperties is not None:
        bot = Bot(
            token=BOT_TOKEN,
            session=session,
            default=DefaultBotProperties(parse_mode=ParseMode.HTML),
        )
    else:
        bot = Bot(
            token=BOT_TOKEN,
            session=session,
            parse_mode=ParseMode.HTML,
        )

    dp = Dispatcher()
    dp.include_router(router)
    dp.message.middleware(UserMiddleware())
    dp.callback_query.middleware(UserMiddleware())

    asyncio.create_task(auction_checker(bot))

    logger.info(f"Orbit-бот запущен через {API_BASE}")
    try:
        await dp.start_polling(bot)
    finally:
        await bot.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logger.info("Бот остановлен")
