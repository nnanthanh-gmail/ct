import os
import psycopg2
import psycopg2.pool
import time
import asyncio
import re
import random
import hashlib
import subprocess
import shutil
from functools import lru_cache
from dotenv import load_dotenv
from collections import defaultdict

# Pre-import để giảm thời gian load khi gọi hàm
import pandas as pd
import matplotlib
matplotlib.use('Agg')  # Backend không cần GUI, nhanh hơn
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap
from datetime import datetime, timedelta, date

try:
    from tabulate import tabulate
except ImportError:
    tabulate = None
from telegram import Update, ReplyKeyboardRemove, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import BadRequest
from telegram.ext import (
    ApplicationBuilder, 
    CommandHandler, 
    MessageHandler, 
    filters, 
    ContextTypes,
    CallbackQueryHandler
)

# Load biến môi trường
load_dotenv()

# Thư mục output
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PNG_DIR = os.path.join(BASE_DIR, "png")
EXCEL_DIR = os.path.join(BASE_DIR, "excel")
PSQL_BACKUP_DIR = os.path.join(BASE_DIR, "psql")
os.makedirs(PNG_DIR, exist_ok=True)
os.makedirs(EXCEL_DIR, exist_ok=True)
os.makedirs(PSQL_BACKUP_DIR, exist_ok=True)

# Connection pool cho performance tốt hơn
_db_pool = None

# Dictionary để lưu lock riêng cho từng user (tránh conflict khi cùng 1 user gửi nhiều lệnh)
user_locks = defaultdict(asyncio.Lock)

# Dictionary để lưu timeout task cho mỗi user (tự động clear state sau 5 phút không hoạt động)
user_timeout_tasks = {}

# --- BACKUP SCHEDULER ---
backup_lock = asyncio.Lock()
backup_task = None
backup_pending_reason = set()

# === CACHE ẢNH LỊCH TÍNH NĂNG TỐI ƯU ===
# Cache ảnh để gửi nhanh khi người dùng bấm, thay vì tạo mới mỗi lần
class ImageCache:
    def __init__(self):
        self.schedule_image_path = None  # Đường dẫn ảnh lịch
        self.classes_cache = {}  # {filter_type: {'path': ...}}
    
    def is_schedule_fresh(self):
        """Kiểm tra ảnh lịch tồn tại không (không cần check timestamp)"""
        return self.schedule_image_path and os.path.exists(self.schedule_image_path)
    
    def set_schedule_image(self, path):
        """Lưu đường dẫn ảnh lịch"""
        self.schedule_image_path = path
    
    def get_schedule_image(self):
        """Lấy đường dẫn ảnh lịch nếu tồn tại"""
        if self.is_schedule_fresh():
            return self.schedule_image_path
        return None
    
    def is_classes_fresh(self, filter_type):
        """Kiểm tra ảnh danh sách lớp tồn tại không"""
        if filter_type not in self.classes_cache:
            return False
        cache_data = self.classes_cache[filter_type]
        return cache_data.get('path') and os.path.exists(cache_data['path'])
    
    def set_classes_image(self, filter_type, path):
        """Lưu ảnh danh sách lớp"""
        self.classes_cache[filter_type] = {'path': path}
    
    def get_classes_image(self, filter_type):
        """Lấy ảnh danh sách lớp nếu tồn tại"""
        if self.is_classes_fresh(filter_type):
            return self.classes_cache[filter_type]['path']
        return None

# Global cache instance
image_cache = ImageCache()

def get_db_pool():
    global _db_pool
    if _db_pool is None:
        _db_pool = psycopg2.pool.SimpleConnectionPool(
            1, 10,  # min, max connections
            dbname=os.getenv("DB_NAME", "ct"),
            user=os.getenv("DB_USER"),
            password=os.getenv("DB_PASSWORD"),
            host=os.getenv("DB_HOST"),
            port=int(os.getenv("DB_PORT", 5432)),
            connect_timeout=2
        )
    return _db_pool 

def get_db_connection():
    """Lấy connection từ pool (nhanh hơn tạo mới)"""
    try:
        pool = get_db_pool()
        conn = pool.getconn()
        if conn:
            return conn
    except Exception:
        pass
    
    # Fallback: tạo connection mới nếu pool lỗi
    try:
        conn = psycopg2.connect(
            dbname=os.getenv("DB_NAME", "ct"),
            user=os.getenv("DB_USER"),
            password=os.getenv("DB_PASSWORD"),
            host=os.getenv("DB_HOST"),
            port=int(os.getenv("DB_PORT", 5432)),
            connect_timeout=2
        )
        conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)
        return conn
    except Exception as e:
        raise Exception(f"Không thể kết nối database: {e}")


def ensure_media_cache_table():
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS media_cache (
                cache_key VARCHAR(100) PRIMARY KEY,
                file_id TEXT,
                file_unique_id TEXT,
                local_path TEXT,
                content_hash TEXT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        print(f"⚠️ ensure_media_cache_table error: {e}")


def get_file_hash(file_path: str) -> str | None:
    try:
        if not file_path or not os.path.exists(file_path):
            return None
        h = hashlib.md5()
        with open(file_path, "rb") as f:
            for chunk in iter(lambda: f.read(8192), b""):
                h.update(chunk)
        return h.hexdigest()
    except Exception:
        return None


def get_media_cache(cache_key: str):
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("""
            SELECT file_id, file_unique_id, local_path, content_hash, updated_at
            FROM media_cache
            WHERE cache_key = %s
            LIMIT 1
        """, (cache_key,))
        row = cur.fetchone()
        cur.close()
        conn.close()
        return row
    except Exception as e:
        print(f"⚠️ get_media_cache error: {e}")
        return None


def upsert_media_cache(cache_key: str, file_id=None, file_unique_id=None, local_path=None, content_hash=None):
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO media_cache (cache_key, file_id, file_unique_id, local_path, content_hash, updated_at)
            VALUES (%s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
            ON CONFLICT (cache_key)
            DO UPDATE SET
                file_id = EXCLUDED.file_id,
                file_unique_id = EXCLUDED.file_unique_id,
                local_path = EXCLUDED.local_path,
                content_hash = EXCLUDED.content_hash,
                updated_at = CURRENT_TIMESTAMP
        """, (cache_key, file_id, file_unique_id, local_path, content_hash))
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        print(f"⚠️ upsert_media_cache error: {e}")


def clear_media_cache(cache_key: str):
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("DELETE FROM media_cache WHERE cache_key = %s", (cache_key,))
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        print(f"⚠️ clear_media_cache error: {e}")


async def send_cached_photo(update, context, cache_key: str, caption: str = None, reply_markup=None):
    """
    Thứ tự:
    1. Gửi bằng Telegram file_id (nhanh nhất)
    2. Gửi bằng file local trên VPS
    3. False nếu không gửi được
    """
    cache_row = get_media_cache(cache_key)

    if cache_row:
        file_id, file_unique_id, local_path, content_hash, updated_at = cache_row

        # Ưu tiên file_id
        if file_id:
            try:
                msg = await update.message.reply_photo(
                    photo=file_id,
                    caption=caption,
                    reply_markup=reply_markup
                )
                return msg
            except BadRequest as e:
                print(f"⚠️ file_id lỗi, fallback local file: {e}")
            except Exception as e:
                print(f"⚠️ send file_id error: {e}")

        # Fallback local file
        if local_path and os.path.exists(local_path):
            try:
                with open(local_path, "rb") as img_file:
                    msg = await update.message.reply_photo(
                        photo=img_file,
                        caption=caption,
                        reply_markup=reply_markup
                    )

                # lưu file_id mới sau khi gửi thành công
                if msg and msg.photo:
                    biggest = msg.photo[-1]
                    upsert_media_cache(
                        cache_key=cache_key,
                        file_id=biggest.file_id,
                        file_unique_id=biggest.file_unique_id,
                        local_path=local_path,
                        content_hash=get_file_hash(local_path)
                    )
                return msg
            except Exception as e:
                print(f"⚠️ send local file error: {e}")

    return None


def create_sql_backup():
    db_host = os.getenv("DB_HOST", "localhost")
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME")
    db_user = os.getenv("DB_USER")
    db_password = os.getenv("DB_PASSWORD")

    if not all([db_name, db_user, db_password]):
        raise ValueError("Thiếu DB_NAME / DB_USER / DB_PASSWORD trong .env")

    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_path = os.path.join(PSQL_BACKUP_DIR, f"backup_{ts}.sql")

    env = os.environ.copy()
    env["PGPASSWORD"] = db_password

    def resolve_pg_dump_executable() -> str:
        # 1) Ưu tiên biến môi trường nếu user cấu hình sẵn
        env_path = os.getenv("PG_DUMP_PATH", "").strip()
        if env_path and os.path.exists(env_path):
            return env_path

        # 2) Tìm trong PATH
        found = shutil.which("pg_dump") or shutil.which("pg_dump.exe")
        if found:
            return found

        # 3) Dò các vị trí thường gặp trên Windows
        common_candidates = []
        for ver in ["17", "16", "15", "14", "13", "12"]:
            common_candidates.append(fr"C:\Program Files\PostgreSQL\{ver}\bin\pg_dump.exe")
            common_candidates.append(fr"C:\Program Files (x86)\PostgreSQL\{ver}\bin\pg_dump.exe")

        for candidate in common_candidates:
            if os.path.exists(candidate):
                return candidate

        raise FileNotFoundError(
            "Không tìm thấy pg_dump. Hãy cài PostgreSQL client hoặc set PG_DUMP_PATH trong .env"
        )

    pg_dump_exe = resolve_pg_dump_executable()

    cmd = [
        pg_dump_exe,
        "-h", db_host,
        "-p", str(db_port),
        "-U", db_user,
        "-d", db_name,
        "-f", backup_path
    ]

    result = subprocess.run(cmd, env=env, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"pg_dump lỗi: {result.stderr.strip()}")

    return backup_path


async def send_backup_to_telegram(context: ContextTypes.DEFAULT_TYPE, backup_path: str, note: str = ""):
    backup_chat_id = os.getenv("BACKUP_CHAT_ID")
    if not backup_chat_id:
        raise ValueError("Thiếu BACKUP_CHAT_ID trong .env")

    caption = f"🗄️ Backup PostgreSQL\n📄 {os.path.basename(backup_path)}"
    if note:
        caption += f"\n📝 {note}"

    with open(backup_path, "rb") as f:
        await context.bot.send_document(
            chat_id=backup_chat_id,
            document=f,
            filename=os.path.basename(backup_path),
            caption=caption
        )


async def backup_database_to_channel(context: ContextTypes.DEFAULT_TYPE, note: str = ""):
    async with backup_lock:
        backup_path = await asyncio.to_thread(create_sql_backup)
        await send_backup_to_telegram(context, backup_path, note=note)
        return backup_path


async def schedule_delayed_backup(context: ContextTypes.DEFAULT_TYPE, reason: str = "Dữ liệu thay đổi"):
    global backup_task, backup_pending_reason

    backup_pending_reason.add(reason)

    if backup_task and not backup_task.done():
        return

    async def _runner():
        global backup_task, backup_pending_reason
        try:
            await asyncio.sleep(30)
            note = "; ".join(sorted(backup_pending_reason))
            backup_pending_reason.clear()
            await backup_database_to_channel(context, note=note)
        except Exception as e:
            print(f"❌ Backup scheduler error: {e}")
        finally:
            backup_task = None

    backup_task = asyncio.create_task(_runner())


async def backup_now(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        msg = await update.message.reply_text("⏳ Đang tạo backup...")
        backup_path = await backup_database_to_channel(context, note="Backup thủ công")
        await msg.edit_text(f"✅ Đã backup: {os.path.basename(backup_path)}")
    except Exception as e:
        await update.message.reply_text(f"❌ Backup lỗi: {e}")

# --- LƯU TIN NHẮN VÀO DATABASE (BẤT ĐỒNG BỘ) ---
async def log_message_async(user_id, text):
    """Ghi log tin nhắn vào database (chạy background)"""
    if not text: return
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO messages (user_id, content) VALUES (%s, %s)",
            (user_id, text)
        )
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        print(f"❌ Lỗi log_message: {e}")

def log_message(user_id, text):
    """Wrapper để gọi log_message_async trong background"""
    # Chạy log ở background (không block)
    try:
        loop = asyncio.get_event_loop()
        if loop.is_running():
            asyncio.ensure_future(log_message_async(user_id, text))
        else:
            loop.create_task(log_message_async(user_id, text))
    except Exception:
        # Nếu không có event loop, bỏ qua
        pass

# --- KIỂM TRA QUYỀN HẠN (CACHE) ---
@lru_cache(maxsize=1000)
def get_user_role(user_id):
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("SELECT role FROM users WHERE user_id = %s", (user_id,))
        res = cur.fetchone()
        cur.close()
        conn.close()
        return res[0] if res else None
    except: 
        return None

def get_admin_ids():
    """Lấy danh sách user_id của tất cả quản trị viên (role='a')"""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("SELECT user_id FROM users WHERE role = 'a'")
        results = cur.fetchall()
        cur.close()
        conn.close()
        return [r[0] for r in results]
    except:
        return []

# --- BẢNG MÀU RGB ---
COLOR_PALETTE = {
    '🌸': '#FF66CC',  # Hồng cánh sen
    '☀️': '#FFD700',  # Vàng nắng
    '🧊': '#00CC99',  # Xanh ngọc
    '🍑': '#F4B083',  # Cam đào
    '🌊': '#344979',  # Xanh navy
    '🍓': '#FF0000',  # Đỏ tươi
    '🍊': '#FF9800',  # Cam
    '🌼': '#FFC107',  # Vàng hoa
    '🍃': '#00AA00',  # Xanh lá
    '🐬': '#0000FF',  # Xanh dương
    '🍇': '#9C27B0',  # Tím
    '🧸': '#8B4513',  # Nâu
    '🌑': '#000000',  # Đen
}

def resequence_table_ids(cur, table_name: str, sequence_name: str):
    """Sắp xếp lại ID theo thứ tự và reset sequence."""
    cur.execute(
        "SELECT 1 FROM information_schema.columns WHERE table_name = %s AND column_name = 'id'",
        (table_name,)
    )
    if not cur.fetchone():
        return
    cur.execute(
        "SELECT 1 FROM pg_class WHERE relkind = 'S' AND relname = %s",
        (sequence_name,)
    )
    if not cur.fetchone():
        return
    cur.execute(f"""
        WITH ranked AS (
            SELECT id, ROW_NUMBER() OVER (ORDER BY id) as new_id
            FROM {table_name}
        )
        UPDATE {table_name} t
        SET id = r.new_id
        FROM ranked r
        WHERE t.id = r.id AND t.id != r.new_id;
    """)
    cur.execute(f"SELECT MAX(id) FROM {table_name};")
    max_id = cur.fetchone()[0]
    if max_id:
        cur.execute(f"ALTER SEQUENCE {sequence_name} RESTART WITH {max_id + 1};")

def table_has_column(cur, table_name: str, column_name: str) -> bool:
    cur.execute(
        "SELECT 1 FROM information_schema.columns WHERE table_name = %s AND column_name = %s",
        (table_name, column_name),
    )
    return cur.fetchone() is not None

# === HELPER INVALIDATE CACHE KHI DỮ LIỆU THAY ĐỔI ===
def invalidate_schedule_cache():
    """Clear cache ảnh khi dữ liệu thay đổi - lần tiếp theo sẽ tạo ảnh mới"""
    image_cache.schedule_image_path = None
    image_cache.classes_cache.clear()
    clear_media_cache("schedule_current_week")


def parse_int_list(input_str: str):
    """Parse list like '1 2 5', '1,3,5', '1-5', or mixed '1 3-5,7'."""
    tokens = re.split(r"[\s,]+", input_str.strip())
    values = []
    for tok in tokens:
        if not tok:
            continue
        if '-' in tok:
            parts = tok.split('-')
            if len(parts) == 2:
                start, end = parts
                values.extend(range(int(start), int(end) + 1))
            else:
                raise ValueError("invalid range")
        else:
            values.append(int(tok))
    return values

def parse_date_str(date_str: str):
    from datetime import datetime
    # Hỗ trợ nhiều format: 25/02/2026, 25-02-2026, 25/2/26, 25-2-26, 25/2, 25-2, v.v
    date_str = date_str.strip()
    for fmt in ("%d/%m/%Y", "%d-%m-%Y", "%Y-%m-%d", "%d/%m/%y", "%d-%m-%y", "%d/%m", "%d-%m"):
        try:
            dt = datetime.strptime(date_str, fmt)
            # Nếu chỉ có ngày/tháng, tự thêm năm hiện tại
            if fmt in ("%d/%m", "%d-%m"):
                dt = dt.replace(year=datetime.now().year)
            # Nếu là format 2 chữ số năm, tự động thêm 2000 (26 → 2026, 99 → 2099)
            elif fmt in ("%d/%m/%y", "%d-%m-%y"):
                if dt.year < 100:
                    dt = dt.replace(year=2000 + dt.year)
            return dt.date()
        except ValueError:
            continue
    return None

async def clear_user_state_after_timeout(user_id: int, context: ContextTypes.DEFAULT_TYPE, timeout_seconds: int = 300):
    """Tự động xóa state của user sau khi timeout (mặc định 5 phút)"""
    await asyncio.sleep(timeout_seconds)
    
    # Xóa tất cả waiting flags
    waiting_keys = [k for k in context.user_data.keys() if k.startswith('waiting_for_')]
    for key in waiting_keys:
        context.user_data.pop(key, None)
    
    # Remove timeout task
    user_timeout_tasks.pop(user_id, None)
    
    print(f"⏰ Timeout: Đã clear state cho user {user_id}")

def reset_user_timeout(user_id: int, context: ContextTypes.DEFAULT_TYPE):
    """Reset timeout cho user - hủy timeout cũ và tạo mới"""
    # Hủy timeout task cũ nếu có
    if user_id in user_timeout_tasks:
        user_timeout_tasks[user_id].cancel()
    
    # Tạo timeout task mới
    task = asyncio.create_task(clear_user_state_after_timeout(user_id, context))
    user_timeout_tasks[user_id] = task

def with_user_lock(func):
    """Decorator để đảm bảo mỗi user chỉ xử lý 1 lệnh tại 1 thời điểm"""
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        user_id = update.effective_user.id
        lock = user_locks[user_id]
        
        # Thử acquire lock, nếu đang bận thì thông báo
        if lock.locked():
            await update.message.reply_text("⏳ Bạn đang có lệnh đang xử lý. Vui lòng đợi hoàn tất!")
            return
        
        async with lock:
            # Reset timeout mỗi khi user có hoạt động
            reset_user_timeout(user_id, context)
            return await func(update, context, *args, **kwargs)
    
    return wrapper

def ensure_schedule_schema(cur):
    """Đảm bảo schedules có cột session để phân biệt Sáng/Chiều."""
    try:
        cur.execute("ALTER TABLE schedules ADD COLUMN IF NOT EXISTS class_date DATE")
    except Exception:
        pass

    # Thêm cột session nếu chưa có
    try:
        cur.execute("ALTER TABLE schedules ADD COLUMN IF NOT EXISTS session VARCHAR(10)")
    except Exception:
        pass

    # Backfill session từ school_slots cho các lịch cũ chưa có session
    try:
        cur.execute("""
            UPDATE schedules s
            SET session = ss.session
            FROM school_slots ss
            WHERE s.session IS NULL 
              AND ss.school_id = s.school_id 
              AND ss.slot_number = s.slot_number
              AND ss.session IS NOT NULL
        """)
    except Exception:
        pass

    has_day_of_week = table_has_column(cur, "schedules", "day_of_week")

    if has_day_of_week:
        # Drop primary key to allow column changes
        try:
            cur.execute("ALTER TABLE schedules DROP CONSTRAINT IF EXISTS schedules_pkey")
        except Exception:
            pass

        # Backfill class_date with current date if null
        try:
            cur.execute("UPDATE schedules SET class_date = CURRENT_DATE WHERE class_date IS NULL")
        except Exception:
            pass

        # Drop legacy columns
        if has_day_of_week:
            try:
                cur.execute("ALTER TABLE schedules DROP COLUMN day_of_week")
            except Exception:
                pass

    # Drop ALL old constraints (cả cũ lẫn mới) để tránh conflict
    try:
        cur.execute("ALTER TABLE schedules DROP CONSTRAINT IF EXISTS schedules_unique")
    except Exception:
        pass
    
    try:
        cur.execute("ALTER TABLE schedules DROP CONSTRAINT IF EXISTS schedules_school_id_slot_number_class_date_key")
    except Exception:
        pass
    
    try:
        cur.execute("ALTER TABLE schedules DROP CONSTRAINT IF EXISTS schedules_school_id_slot_number_class_date_session_key")
    except Exception:
        pass
    
    # Tạo constraint mới có session (cho phép sáng + chiều cùng ngày)
    try:
        cur.execute("ALTER TABLE schedules ADD CONSTRAINT schedules_unique UNIQUE (school_id, slot_number, class_date, session)")
    except Exception:
        pass

def get_color_keyboard(excluded_colors=None):
    """Tạo keyboard chọn màu, loại trừ các màu đã chọn"""
    if excluded_colors is None:
        excluded_colors = []
    
    buttons = []
    for emoji, hex_code in COLOR_PALETTE.items():
        # Bỏ qua màu đã chọn
        if hex_code not in excluded_colors:
            buttons.append(InlineKeyboardButton(emoji, callback_data=f"color:{hex_code}"))
        else:
            # Hiển thị màu đã chọn bằng nút vô hiệu
            buttons.append(InlineKeyboardButton(f"{emoji}✓", callback_data="skip"))
    
    # Chia thành các hàng (3 cái/hàng)
    keyboard = [buttons[i:i+3] for i in range(0, len(buttons), 3)]
    return InlineKeyboardMarkup(keyboard)

def _get_period_selection_keyboard(selected_periods=None):
    """Tạo keyboard chọn 1 tiết với highlight cho tiết đã chọn"""
    if selected_periods is None:
        selected_periods = []
    
    period_emojis = {
        "1": "1️⃣", "2": "2️⃣", "3": "3️⃣", "4": "4️⃣", "5": "5️⃣"
    }
    
    buttons = []
    for period in ["1", "2", "3", "4", "5"]:
        emoji = period_emojis[period]
        if period in selected_periods:
            # Highlight tiết đã chọn bằng ✅
            btn_text = f"{emoji}✅"
        else:
            btn_text = emoji
        buttons.append(InlineKeyboardButton(btn_text, callback_data=f"session_select_period:{period}"))
    
    keyboard = [buttons[i:i+2] for i in range(0, len(buttons), 2)]
    return InlineKeyboardMarkup(keyboard)

def format_time_range_for_display(time_range):
    """Chuẩn hóa hiển thị khung giờ: HH:MM - HH:MM (có khoảng trắng hai bên dấu -)."""
    if time_range is None:
        return ""
    text = str(time_range).strip()
    if '-' not in text:
        return text
    parts = [p.strip() for p in text.split('-', 1)]
    if len(parts) == 2 and parts[0] and parts[1]:
        return f"{parts[0]} - {parts[1]}"
    return text

def set_sessions_table_column_widths(tbl, school_count: int):
    school_count = max(1, school_count)
    buoi_w = 0.13
    tiet_w = 0.10
    school_w = (1.0 - buoi_w - tiet_w) / school_count

    for (i, j), cell in tbl.get_celld().items():
        if j == 0:
            cell.set_width(buoi_w)
        elif j == 1:
            cell.set_width(tiet_w)
        elif j >= 2:
            cell.set_width(school_w)

async def _show_period_selection_keyboard(query, context):
    """Hiển thị keyboard chọn tiết"""
    period_type = context.user_data.get('session_period_type', 'sang')
    period_display = "🌅 Sáng" if period_type == 'sang' else "🌤️ Chiều"
    
    reply_markup = _get_period_selection_keyboard([])
    await query.message.reply_text(f"📚 Chọn 1 tiết {period_display}:", reply_markup=reply_markup)

async def _update_period_selection_keyboard(query, context):
    """Cập nhật keyboard với tiết đã chọn được highlight"""
    selected_periods = context.user_data.get('session_periods_selected', [])
    period_type = context.user_data.get('session_period_type', 'sang')
    period_display = "🌅 Sáng" if period_type == 'sang' else "🌤️ Chiều"
    
    reply_markup = _get_period_selection_keyboard(selected_periods)
    await query.edit_message_text(
        text=f"📚 Chọn 1 tiết {period_display}:\nĐã chọn: Tiết {selected_periods[0] if selected_periods else 'chưa chọn'}",
        reply_markup=reply_markup
    )

# --- DATA VALIDATION & MANAGEMENT UTILITIES ---
class ValidationError(Exception):
    """Custom exception để validate data"""
    pass

def validate_user_id(user_id) -> bool:
    """Validate user ID (phải là số dương)"""
    if not isinstance(user_id, int):
        try:
            user_id = int(str(user_id).strip())
        except (ValueError, TypeError):
            raise ValidationError("Telegram ID phải là số hợp lệ")
    if user_id <= 0:
        raise ValidationError("Telegram ID phải là số dương")
    return True

def validate_user_role(role: str) -> bool:
    """Validate user role"""
    valid_roles = ['a', 'c']  # 'a' = admin, 'c' = staff
    if not role or role.strip().lower() not in valid_roles:
        raise ValidationError(f"Role phải là 'a' (Admin) hoặc 'c' (Staff)")
    return True

def validate_school_name(name: str) -> bool:
    """Validate school name"""
    name = name.strip()
    if not name:
        raise ValidationError("Tên trường không được để trống")
    if len(name) > 255:
        raise ValidationError("Tên trường không được vượt quá 255 ký tự")
    if len(name) < 2:
        raise ValidationError("Tên trường phải có ít nhất 2 ký tự")
    return True

def validate_province(province: str) -> bool:
    """Validate province/city name"""
    province = province.strip()
    if not province:
        raise ValidationError("Tỉnh/TP không được để trống")
    if len(province) > 100:
        raise ValidationError("Tỉnh/TP không được vượt quá 100 ký tự")
    return True

def validate_school_color(color_hex: str) -> bool:
    """Validate hex color code"""
    if not color_hex:
        raise ValidationError("Màu không được để trống")
    color_hex = color_hex.strip()
    if not color_hex.startswith('#'):
        raise ValidationError("Mã màu phải bắt đầu bằng #")
    if len(color_hex) != 7:
        raise ValidationError("Mã màu hex không hợp lệ (phải có 6 chữ số)")
    try:
        int(color_hex[1:], 16)
    except ValueError:
        raise ValidationError("Mã màu hex không hợp lệ")
    return True

def validate_period_type(period_type: str) -> bool:
    """Validate period/buổi type"""
    valid_types = ['sang', 'chiều', 'sáng', 'chiều']
    period_normalized = period_type.strip().lower()
    if period_normalized not in valid_types:
        raise ValidationError("Buổi phải là 'Sáng' hoặc 'Chiều'")
    return True

def validate_slot_number(slot: int) -> bool:
    """Validate slot/tiết number (1-5)"""
    try:
        slot_num = int(slot)
    except (ValueError, TypeError):
        raise ValidationError("Tiết phải là số từ 1 đến 5")
    if not (1 <= slot_num <= 5):
        raise ValidationError("Tiết phải từ 1 đến 5")
    return True

def validate_time_format(time_str: str) -> tuple:
    """Validate & parse time format, return (start_time, end_time)
    Accepts: 7:00-8:00, 07:00-08:00, 7-8, 7h-8h, etc"""
    time_str = time_str.strip()
    if not time_str or '-' not in time_str:
        raise ValidationError("Định dạng giờ sai. VD: 7:00-8:00 hoặc 7-8")
    
    parts = time_str.split('-')
    if len(parts) != 2:
        raise ValidationError("Phải có đúng một dấu gạch ngang (-)")
    
    try:
        # Parse start time
        start_raw = parts[0].strip().replace('h', ':').replace(':', ':')
        if ':' not in start_raw:
            start_raw = f"{start_raw}:00"
        start_parts = start_raw.split(':')
        start_hour = int(start_parts[0])
        start_min = int(start_parts[1]) if len(start_parts) > 1 else 0
        
        # Parse end time
        end_raw = parts[1].strip().replace('h', ':').replace(':', ':')
        if ':' not in end_raw:
            end_raw = f"{end_raw}:00"
        end_parts = end_raw.split(':')
        end_hour = int(end_parts[0])
        end_min = int(end_parts[1]) if len(end_parts) > 1 else 0
        
        # Validate ranges
        if not (0 <= start_hour < 24):
            raise ValidationError("Giờ bắt đầu phải từ 0-23")
        if not (0 <= end_hour < 24):
            raise ValidationError("Giờ kết thúc phải từ 0-23")
        if not (0 <= start_min < 60):
            raise ValidationError("Phút bắt đầu phải từ 0-59")
        if not (0 <= end_min < 60):
            raise ValidationError("Phút kết thúc phải từ 0-59")
        
        # Check that end > start
        start_total = start_hour * 60 + start_min
        end_total = end_hour * 60 + end_min
        if end_total <= start_total:
            raise ValidationError("Giờ kết thúc phải sau giờ bắt đầu")
        
        # Return formatted times
        return (f"{start_hour:02d}:{start_min:02d}", f"{end_hour:02d}:{end_min:02d}")
    except ValidationError:
        raise
    except Exception as e:
        raise ValidationError(f"Định dạng giờ không hợp lệ: {str(e)}")

def validate_class_name(class_name: str) -> bool:
    """Validate class name"""
    class_name = class_name.strip()
    if not class_name:
        raise ValidationError("Tên lớp không được để trống")
    if len(class_name) > 100:
        raise ValidationError("Tên lớp không được vượt quá 100 ký tự")
    return True

def validate_subject_name(subject_name: str) -> bool:
    """Validate subject name"""
    subject_name = subject_name.strip()
    if not subject_name:
        raise ValidationError("Tên môn học không được để trống")
    if len(subject_name) > 100:
        raise ValidationError("Tên môn học không được vượt quá 100 ký tự")
    return True

def validate_date(date_input) -> date:
    """Validate & parse date input"""
    from datetime import datetime, date as date_cls
    
    if isinstance(date_input, date_cls):
        return date_input
    if isinstance(date_input, datetime):
        return date_input.date()
    
    date_str = str(date_input).strip()
    parsed_date = parse_date_str(date_str)
    if not parsed_date:
        raise ValidationError("Định dạng ngày không hợp lệ. VD: 25/02/2026, 25-2-26, 25/2")
    
    # Check that date is in valid range (not too far in past or future)
    today = datetime.now().date()
    min_date = today - timedelta(days=365)
    max_date = today + timedelta(days=365)
    if not (min_date <= parsed_date <= max_date):
        raise ValidationError(f"Ngày phải trong khoảng {min_date.strftime('%d/%m/%Y')} - {max_date.strftime('%d/%m/%Y')}")
    
    return parsed_date

# --- DATABASE HELPER FUNCTIONS FOR DATA INTEGRITY ---
def check_user_exists(user_id: int, cur=None) -> bool:
    """Check if user exists in database"""
    own_conn = False
    try:
        if cur is None:
            conn = get_db_connection()
            cur = conn.cursor()
            own_conn = True
        
        cur.execute("SELECT 1 FROM users WHERE user_id = %s LIMIT 1", (user_id,))
        exists = cur.fetchone() is not None
        return exists
    finally:
        if own_conn:
            cur.close()
            conn.close()

def check_school_exists(school_id: int, cur=None) -> bool:
    """Check if school exists"""
    own_conn = False
    try:
        if cur is None:
            conn = get_db_connection()
            cur = conn.cursor()
            own_conn = True
        
        cur.execute("SELECT 1 FROM schools WHERE id = %s LIMIT 1", (school_id,))
        exists = cur.fetchone() is not None
        return exists
    finally:
        if own_conn:
            cur.close()
            conn.close()

def check_school_name_exists(name: str, exclude_id: int = None, cur=None) -> bool:
    """Check if school name already exists (for duplicate prevention)"""
    own_conn = False
    try:
        if cur is None:
            conn = get_db_connection()
            cur = conn.cursor()
            own_conn = True
        
        if exclude_id:
            cur.execute("SELECT 1 FROM schools WHERE name = %s AND id != %s LIMIT 1", (name, exclude_id))
        else:
            cur.execute("SELECT 1 FROM schools WHERE name = %s LIMIT 1", (name,))
        exists = cur.fetchone() is not None
        return exists
    finally:
        if own_conn:
            cur.close()
            conn.close()

def check_subject_exists(subject_id: int, cur=None) -> bool:
    """Check if subject exists"""
    own_conn = False
    try:
        if cur is None:
            conn = get_db_connection()
            cur = conn.cursor()
            own_conn = True
        
        cur.execute("SELECT 1 FROM subjects WHERE id = %s LIMIT 1", (subject_id,))
        exists = cur.fetchone() is not None
        return exists
    finally:
        if own_conn:
            cur.close()
            conn.close()

def check_class_exists(class_id: int, cur=None) -> bool:
    """Check if class exists"""
    own_conn = False
    try:
        if cur is None:
            conn = get_db_connection()
            cur = conn.cursor()
            own_conn = True
        
        cur.execute("SELECT 1 FROM classes WHERE id = %s LIMIT 1", (class_id,))
        exists = cur.fetchone() is not None
        return exists
    finally:
        if own_conn:
            cur.close()
            conn.close()

def check_schedule_slot_exists(school_id: int, slot_number: int, class_date: date, session: str, cur=None) -> bool:
    """Check if schedule slot already exists"""
    own_conn = False
    try:
        if cur is None:
            conn = get_db_connection()
            cur = conn.cursor()
            own_conn = True
        
        cur.execute("""
            SELECT 1 FROM schedules 
            WHERE school_id = %s AND slot_number = %s AND class_date = %s AND session = %s 
            LIMIT 1
        """, (school_id, slot_number, class_date, session))
        exists = cur.fetchone() is not None
        return exists
    finally:
        if own_conn:
            cur.close()
            conn.close()

def check_school_slot_exists(school_id: int, session: str, slot_number: int, cur=None) -> bool:
    """Check if school slot (khung giờ) exists"""
    own_conn = False
    try:
        if cur is None:
            conn = get_db_connection()
            cur = conn.cursor()
            own_conn = True
        
        cur.execute("""
            SELECT 1 FROM school_slots 
            WHERE school_id = %s AND session = %s AND slot_number = %s 
            LIMIT 1
        """, (school_id, session, slot_number))
        exists = cur.fetchone() is not None
        return exists
    finally:
        if own_conn:
            cur.close()
            conn.close()

# --- SAFE DATABASE OPERATIONS WITH RETRY ---
async def safe_db_insert(table: str, data_dict: dict, conflict_key: str = None, max_retries: int = 3) -> bool:
    """Safe database insert with retry logic and error handling
    
    Args:
        table: Table name
        data_dict: Dictionary of column:value pairs
        conflict_key: Optional column name for conflict handling
        max_retries: Maximum retry attempts
    
    Returns:
        True if successful, False otherwise
    """
    if not data_dict:
        return False
    
    columns = ", ".join(data_dict.keys())
    placeholders = ", ".join(["%s"] * len(data_dict))
    values = tuple(data_dict.values())
    
    query = f"INSERT INTO {table} ({columns}) VALUES ({placeholders})"
    if conflict_key:
        query += f" ON CONFLICT ({conflict_key}) DO NOTHING"
    
    for attempt in range(max_retries):
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute(query, values)
            conn.commit()
            cur.close()
            conn.close()
            return True
        except psycopg2.IntegrityError as e:
            conn.rollback() if conn else None
            print(f"⚠️ Integrity error (attempt {attempt+1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(0.5 * (attempt + 1))
            else:
                return False
        except Exception as e:
            conn.rollback() if conn else None
            print(f"❌ DB insert error (attempt {attempt+1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(0.5 * (attempt + 1))
            else:
                return False
        finally:
            try:
                if cur:
                    cur.close()
                if conn:
                    conn.close()
            except:
                pass
    
    return False

async def safe_db_update(table: str, data_dict: dict, where_dict: dict, max_retries: int = 3) -> bool:
    """Safe database update with retry logic
    
    Args:
        table: Table name
        data_dict: Dictionary of column:value pairs to update
        where_dict: Dictionary for WHERE clause
        max_retries: Maximum retry attempts
    
    Returns:
        True if successful, False otherwise
    """
    if not data_dict or not where_dict:
        return False
    
    set_clause = ", ".join([f"{k} = %s" for k in data_dict.keys()])
    where_clause = " AND ".join([f"{k} = %s" for k in where_dict.keys()])
    
    values = tuple(list(data_dict.values()) + list(where_dict.values()))
    query = f"UPDATE {table} SET {set_clause} WHERE {where_clause}"
    
    for attempt in range(max_retries):
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute(query, values)
            conn.commit()
            cur.close()
            conn.close()
            return True
        except Exception as e:
            conn.rollback() if conn else None
            print(f"⚠️ DB update error (attempt {attempt+1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(0.5 * (attempt + 1))
            else:
                return False
        finally:
            try:
                if cur:
                    cur.close()
                if conn:
                    conn.close()
            except:
                pass
    
    return False

# --- LỆNH KIỂM TRA (PING) ---
async def ping(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Hiển typing indicator
    await update.message.chat.send_action(action="typing")
    
    start_time = time.time()
    try:
        conn = get_db_connection()
        conn.close()
        db_status = "✅ DB OK"
    except:
        db_status = "❌ DB Error"
    
    latency = int((time.time() - start_time) * 1000)
    await update.message.reply_text(f"🤖 Bot đang chạy!\n⚡ Phản hồi: {latency}ms\n🗄️ Database: {db_status}")

# --- AUDIT LOGGING & ROLE-BASED PERMISSIONS ---
async def audit_log(user_id: int, action: str, details: str, status: str = "SUCCESS"):
    """Log user actions for audit trail"""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Create audit table if needed
        cur.execute("""
            CREATE TABLE IF NOT EXISTS audit_logs (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                action VARCHAR(100) NOT NULL,
                details TEXT,
                status VARCHAR(20),
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        cur.execute("""
            INSERT INTO audit_logs (user_id, action, details, status)
            VALUES (%s, %s, %s, %s)
        """, (user_id, action, details, status))
        
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        print(f"⚠️ Audit log error: {e}")

def check_permission(user_id: int, required_role: str = 'a') -> bool:
    """Check if user has required permission (role: 'a'=admin, 'c'=staff)"""
    try:
        user_role = get_user_role(user_id)
        if required_role == 'a':  # Admin only
            return user_role == 'a'
        elif required_role == 'c':  # Staff or above
            return user_role in ['a', 'c']
        else:
            return True  # No permission required
    except:
        return False

async def check_permission_async(update: Update, required_role: str = 'a') -> bool:
    """Async wrapper for permission check with error message"""
    user_id = update.effective_user.id
    if not check_permission(user_id, required_role):
        role_text = "Admin" if required_role == 'a' else "Staff"
        await update.message.reply_text(f"❌ Bạn không có quyền. Cần: {role_text}", reply_markup=ReplyKeyboardRemove())
        await audit_log(user_id, "DENIED", f"Permission denied (required: {required_role})", "DENIED")
        return False
    return True

# --- ENHANCED EDIT COMMAND VALIDATORS ---
async def validate_school_edit_input(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str) -> bool:
    """Validate school edit operation with all checks"""
    school_id = context.user_data.get('school_edit_id')
    user_id = update.effective_user.id
    
    # Check permission
    if not await check_permission_async(update, 'a'):
        return False
    
    # Check school exists
    if not school_id or not check_school_exists(school_id):
        await update.message.reply_text("❌ Trường không tồn tại")
        await audit_log(user_id, "EDIT_SCHOOL", f"School ID {school_id} not found", "FAILED")
        return False
    
    # Parse and validate input
    if '-' not in input_str:
        await update.message.reply_text("❌ Format: Tên Trường - Tỉnh/TP\nVD: ABC School - Hà Nội")
        return False
    
    parts = input_str.split('-', 1)
    name = parts[0].strip()
    province = parts[1].strip()
    
    # Validate name and province
    try:
        validate_school_name(name)
        validate_province(province)
    except ValidationError as e:
        await update.message.reply_text(f"❌ {str(e)}")
        return False
    
    # Check if new name already exists (excluding current school)
    if check_school_name_exists(name, exclude_id=school_id):
        await update.message.reply_text(f"❌ Tên trường '{name}' đã tồn tại")
        return False
    
    # Log successful validation
    await audit_log(user_id, "EDIT_SCHOOL_VALIDATE", f"School {school_id}: {name}, {province}", "SUCCESS")
    return True

async def validate_session_edit_input(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str) -> bool:
    """Validate khung giờ edit operation"""
    session_id = context.user_data.get('session_edit_id')
    user_id = update.effective_user.id
    
    # Check permission
    if not await check_permission_async(update, 'a'):
        return False
    
    # Check session exists
    if not session_id:
        await update.message.reply_text("❌ Khung giờ không tồn tại")
        return False
    
    # Parse input
    parts = [p.strip() for p in input_str.split('|')]
    if len(parts) != 3:
        await update.message.reply_text("❌ Format: Tên | Thời gian bắt đầu | Thời gian kết thúc\nVD: Tiết 1 | 7:00 | 8:00")
        return False
    
    name, start_input, end_input = parts
    
    # Validate name
    if not name or len(name) > 100:
        await update.message.reply_text("❌ Tên khung giờ không hợp lệ (1-100 ký tự)")
        return False
    
    # Validate time format
    try:
        start_time, end_time = validate_time_format(f"{start_input}-{end_input}")
    except ValidationError as e:
        await update.message.reply_text(f"❌ {str(e)}")
        return False
    
    await audit_log(user_id, "EDIT_SESSION_VALIDATE", f"Session {session_id}: {name} ({start_time}-{end_time})", "SUCCESS")
    return True

# --- READ COMMAND PERMISSION CHECKS ---
async def check_read_permission(update: Update, command: str) -> bool:
    """Check read permission - all authenticated users can read"""
    user_id = update.effective_user.id
    user_role = get_user_role(user_id)
    
    if not user_role:
        await update.message.reply_text("❌ Bạn chưa được cấp quyền truy cập", reply_markup=ReplyKeyboardRemove())
        return False
    
    await audit_log(user_id, f"READ_{command.upper()}", "", "SUCCESS")
    return True



async def _auto_populate_schedule_from_previous_week(monday_date):
    """Tự động thêm lịch từ tuần có lịch gần nhất vào tuần hiện tại"""
    # Tạm vô hiệu hóa - cần dữ liệu class_id để populate
    # Sẽ enable lại khi có migration data từ class_name sang class_id
    pass

# --- HIỂN THỊ LỊCH TỔNG ---
async def show_full_schedule(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id

    keyboard = [
        [InlineKeyboardButton("➕ Thêm", callback_data="menu:addclass"),
         InlineKeyboardButton("✏️ Sửa", callback_data="menu:editclass")],
        [InlineKeyboardButton("🗑️ Xóa", callback_data="menu:delclass"),
         InlineKeyboardButton("📊 Tất cả", callback_data="menu:classes")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    # Permission check
    if not await check_read_permission(update, "schedule"):
        return
    
    # 1) thử gửi bằng file_id/local_path trong DB trước
    sent = await send_cached_photo(
        update,
        context,
        cache_key="schedule_current_week",
        caption="🗓️ Lịch dạy + 📋 Khung giờ",
        reply_markup=reply_markup
    )
    if sent:
        return

    # 2) fallback path trong RAM nếu còn
    cached_img = image_cache.get_schedule_image()
    if cached_img and os.path.exists(cached_img):
        try:
            with open(cached_img, "rb") as img_file:
                msg = await update.message.reply_photo(
                    photo=img_file,
                    caption="🗓️ Lịch dạy + 📋 Khung giờ",
                    reply_markup=reply_markup
                )

            if msg and msg.photo:
                biggest = msg.photo[-1]
                upsert_media_cache(
                    cache_key="schedule_current_week",
                    file_id=biggest.file_id,
                    file_unique_id=biggest.file_unique_id,
                    local_path=cached_img,
                    content_hash=get_file_hash(cached_img)
                )
            return
        except Exception:
            pass
    
    # Gửi typing action ngay lập tức
    await update.message.chat.send_action(action="typing")
    
    try:

        # Xác định tuần cần xem
        if context.args:
            input_date = parse_date_str(context.args[0])
            if input_date is None:
                await update.message.reply_text("❌ Ngày không hợp lệ. VD: /schedule 25/02/2026", reply_markup=ReplyKeyboardRemove())
                return
            monday = input_date - timedelta(days=input_date.weekday())
        else:
            today = datetime.now().date()
            monday = today - timedelta(days=today.weekday())

        conn = get_db_connection()
        cur = conn.cursor()
        
        # Lấy danh sách trường với màu
        cur.execute("SELECT id, name, COALESCE(color, '#000000') FROM schools ORDER BY id;")
        schools = cur.fetchall()
        
        if not schools:
            await update.message.reply_text("❌ Chưa có trường nào trong hệ thống.", reply_markup=ReplyKeyboardRemove())
            cur.close()
            conn.close()
            return
        
        # Kiểm tra xem tuần này có lịch không
        week_dates = [monday + timedelta(days=i) for i in range(0, 5)]
        cur.execute("""
            SELECT COUNT(*) FROM schedules
            WHERE class_date IN (%s, %s, %s, %s, %s);
        """, tuple(week_dates))
        schedule_count = cur.fetchone()[0]
        
        # Nếu không có lịch tuần này, tự động thêm từ tuần trước
        if schedule_count == 0:
            await _auto_populate_schedule_from_previous_week(monday)
        
        # Tạo query động cho khung giờ
        school_cases = []
        for school_id, school_name, _ in schools:
            school_cases.append(f"MAX(CASE WHEN ss.school_id = {school_id} THEN time_range ELSE '' END) as school_{school_id}")
        
        slots_query = f"""
            SELECT session, slot_number, {', '.join(school_cases)}
            FROM school_slots ss
            GROUP BY session, slot_number
            ORDER BY CASE WHEN session = 'Sáng' THEN 1 ELSE 2 END, slot_number;
        """
        cur.execute(slots_query)
        slots_data = cur.fetchall()

        # Query lịch dạy - tách theo buổi
        cur.execute("""
            SELECT s.session, s.slot_number, s.school_id, sc.color,
                   CONCAT(COALESCE(c.name, ''), 
                          CASE WHEN COALESCE(c.name, '') != '' AND COALESCE(subj.name, '') != '' THEN ' - ' ELSE '' END,
                          COALESCE(subj.name, '')) as display_name,
                   s.class_date
            FROM schedules s
            LEFT JOIN schools sc ON s.school_id = sc.id
            LEFT JOIN classes c ON s.class_id = c.id
            LEFT JOIN subjects subj ON s.subject_id = subj.id
            ORDER BY CASE WHEN s.session = 'Sáng' THEN 1 WHEN s.session = 'Chiều' THEN 2 ELSE 3 END,
                     s.slot_number, s.school_id;
        """)
        schedule_data = cur.fetchall()
        cur.close()
        conn.close()

        if not slots_data:
            await update.message.reply_text("❌ Chưa có khung giờ nào.", reply_markup=ReplyKeyboardRemove())
            return

        # === Chuẩn bị dữ liệu lịch dạy ===
        week_dates = [monday + timedelta(days=i) for i in range(0, 5)]
        day_labels = [f"T{d.isoweekday()+1} {d.strftime('%d/%m')}" for d in week_dates]
        
        schedule_by_slot = {}
        color_by_slot_date = {}
        for session, slot_num, school_id, color_hex, display_name, class_date in schedule_data:
            if class_date is None or class_date not in week_dates:
                continue
            session_label = session or "?"
            slot_key = (session_label, slot_num)
            if slot_key not in schedule_by_slot:
                schedule_by_slot[slot_key] = {}
            if display_name:
                schedule_by_slot[slot_key][class_date] = display_name
                color_by_slot_date[(slot_key, class_date)] = color_hex

        # === Chuẩn bị DataFrame lịch dạy ===
        # Note: Không tự động xác định buổi từ slot, hiển thị tất cả slots
        rows = []
        sorted_slot_keys = sorted(
            schedule_by_slot.keys(),
            key=lambda x: (0 if x[0] == 'Sáng' else 1 if x[0] == 'Chiều' else 2, x[1])
        )
        for session_label, slot_num in sorted_slot_keys:
            row = [session_label, slot_num]
            for d in week_dates:
                row.append(schedule_by_slot.get((session_label, slot_num), {}).get(d, ""))
            rows.append(row)

        headers = ["Buổi", "Tiết"] + day_labels
        df = pd.DataFrame(rows, columns=headers)

        # === Chuẩn bị DataFrame khung giờ ===
        conn2 = get_db_connection()
        cur2 = conn2.cursor()
        cur2.execute("""
            SELECT ss.school_id, s.name, COALESCE(s.color, '#000000'), ss.session, ss.slot_number, ss.time_range
            FROM school_slots ss
            LEFT JOIN schools s ON ss.school_id = s.id
            ORDER BY ss.school_id, ss.session, ss.slot_number
        """)
        sessions_list2 = cur2.fetchall()
        cur2.close()
        conn2.close()

        schools_dict2 = {}
        session_slot_pairs2 = {}
        for _, school_name, color_hex, session, slot_num, time_range in sessions_list2:
            sn = school_name or "N/A"
            if sn not in schools_dict2:
                schools_dict2[sn] = color_hex
            session_cap = session if session else session
            key = (session_cap, slot_num)
            if key not in session_slot_pairs2:
                session_slot_pairs2[key] = {}
            session_slot_pairs2[key][sn] = format_time_range_for_display(time_range)

        schools_sorted2 = sorted(schools_dict2.keys())
        table_data2 = []
        for sess, slot_num in sorted(session_slot_pairs2.keys(), key=lambda x: (0 if x[0] == 'Sáng' else 1, x[1])):
            row = [sess, str(slot_num)]
            for school in schools_sorted2:
                row.append(session_slot_pairs2[(sess, slot_num)].get(school, ""))
            table_data2.append(row)

        headers2 = ["Buổi", "Tiết"] + schools_sorted2
        df2 = pd.DataFrame(table_data2, columns=headers2)

        # === Nếu không có lịch dạy tuần này, chỉ gửi bảng khung giờ ===
        if df.empty:
            week_label = monday.strftime("%d/%m/%Y")
            
            if df2.empty:
                await update.message.reply_text(
                    f"🗓️ Không có lịch dạy và khung giờ cho tuần {week_label}.",
                    reply_markup=ReplyKeyboardRemove()
                )
                return

            # Vẽ chỉ bảng khung giờ
            fig_only, ax_only = plt.subplots(
                figsize=(max(6.0, 3 + len(schools_sorted2) * 4.0), max(3.0, 1.2 + 0.6 * len(df2))),
                facecolor='#F0EEF6'
            )
            ax_only.axis('off')
            ax_only.set_title(f"Khung giờ (Tuần {week_label} - không có lịch dạy)",
                              fontsize=13, fontweight='bold', pad=8, color='#344979')
            tbl_only = ax_only.table(cellText=df2.values, colLabels=df2.columns, cellLoc='center', loc='center')
            tbl_only.auto_set_font_size(False)
            tbl_only.set_fontsize(10)
            tbl_only.scale(1.5, 1.8)
            for (i, j), cell in tbl_only.get_celld().items():
                cell.set_text_props(weight='bold')
                if j == 0:
                    cell.set_width(0.18)
                elif j == 1:
                    cell.set_width(0.10)
                elif j >= 2:
                    cell.set_width(0.18)
            for col_idx, school_name in enumerate(schools_sorted2):
                color_hex = schools_dict2[school_name]
                cell = tbl_only[0, col_idx + 2]
                cell.set_facecolor(color_hex)
                if color_hex.lower() in ['#344979', '#5d6da5', '#9896bb']:
                    cell.set_text_props(color='white', weight='bold')
                else:
                    cell.set_text_props(color='black', weight='bold')

            plt.tight_layout(pad=2.5)
            img_path = os.path.join(PNG_DIR, "schedule_combined.png")
            plt.savefig(img_path, bbox_inches='tight', dpi=200, facecolor=fig_only.get_facecolor())
            plt.close(fig_only)

            # Lưu cache RAM + DB cho lần gửi sau nhanh hơn
            image_cache.set_schedule_image(img_path)
            
            with open(img_path, "rb") as img_file:
                msg = await update.message.reply_photo(
                    photo=img_file,
                    caption=f"🗓️ Tuần {week_label}: không có lịch dạy\n📋 Khung giờ bên dưới",
                    reply_markup=reply_markup
                )

            if msg and msg.photo:
                biggest = msg.photo[-1]
                upsert_media_cache(
                    cache_key="schedule_current_week",
                    file_id=biggest.file_id,
                    file_unique_id=biggest.file_unique_id,
                    local_path=img_path,
                    content_hash=get_file_hash(img_path)
                )
            return

        # === Vẽ 2 bảng ghép (có lịch dạy) ===
        fig_combined = None
        try:
            import numpy as np

            fig_combined, (ax_top, ax_bot) = plt.subplots(
                2, 1,
                figsize=(
                    max(6.0, max(3 + len(day_labels) * 2.5, 3 + len(schools_sorted2) * 4.0)),
                    max(4.0, 1.2 + 0.6 * len(df) + 0.6 * len(df2))
                ),
                gridspec_kw={'height_ratios': [max(1, len(df)) + 1, max(1, len(df2)) + 1]},
                facecolor='#F0EEF6'
            )
            ax_top.set_facecolor('#F0EEF6')
            ax_bot.set_facecolor('#F0EEF6')

            # Gradient nền
            gradient = np.linspace(0, 1, 256).reshape(1, -1)
            cmap = LinearSegmentedColormap.from_list('moonlit', ['#EEF0F8', '#F3EEF6', '#F7E5EB'])
            grad_ax = fig_combined.add_axes([0, 0, 1, 1], zorder=-1)
            grad_ax.imshow(gradient, aspect='auto', cmap=cmap,
                           extent=[0, 1, 0, 1], transform=fig_combined.transFigure, alpha=0.6)
            grad_ax.axis('off')

            # Bảng lịch dạy (trên)
            ax_top.axis('off')
            ax_top.set_title("Lịch dạy", fontsize=13, fontweight='bold', pad=8,
                             color='#344979', fontfamily='serif')
            tbl_top = ax_top.table(cellText=df.values, colLabels=df.columns, cellLoc='center', loc='center')
            tbl_top.auto_set_font_size(False)
            tbl_top.set_fontsize(10)
            tbl_top.scale(1.5, 1.5)
            for (i, j), cell in tbl_top.get_celld().items():
                cell.set_text_props(weight='bold')
                if j == 0:
                    cell.set_width(0.18)
                elif j == 1:
                    cell.set_width(0.10)
            # Tô màu xanh chữ trắng cho header cột ngày (T2, T3, T4, T5, T6)
            for col_idx in range(2, len(df.columns)):
                cell = tbl_top[0, col_idx]
                cell.set_facecolor('#344979')
                cell.set_text_props(color='white', weight='bold')
            for row_idx, slot_key in enumerate(sorted_slot_keys):
                for col_idx, d in enumerate(week_dates):
                    key = (slot_key, d)
                    color_hex = color_by_slot_date.get(key)
                    if color_hex:
                        cell = tbl_top[row_idx + 1, col_idx + 2]
                        cell.set_facecolor(color_hex)
                        if color_hex.lower() in ['#344979', '#5d6da5', '#9896bb']:
                            cell.set_text_props(color='white', weight='bold')
                        else:
                            cell.set_text_props(color='black', weight='bold')

            # Bảng khung giờ (dưới)
            ax_bot.axis('off')
            ax_bot.set_title("Khung giờ", fontsize=13, fontweight='bold', pad=8,
                             color='#344979', fontfamily='serif')
            tbl_bot = ax_bot.table(cellText=df2.values, colLabels=df2.columns, cellLoc='center', loc='center')
            tbl_bot.auto_set_font_size(False)
            tbl_bot.set_fontsize(10)
            tbl_bot.scale(1.5, 1.8)
            for (i, j), cell in tbl_bot.get_celld().items():
                cell.set_text_props(weight='bold')
                if j == 0:
                    cell.set_width(0.18)
                elif j == 1:
                    cell.set_width(0.10)
                elif j >= 2:
                    cell.set_width(0.18)
            for col_idx, school_name in enumerate(schools_sorted2):
                color_hex = schools_dict2[school_name]
                cell = tbl_bot[0, col_idx + 2]
                cell.set_facecolor(color_hex)
                if color_hex.lower() in ['#344979', '#5d6da5', '#9896bb']:
                    cell.set_text_props(color='white', weight='bold')
                else:
                    cell.set_text_props(color='black', weight='bold')

            plt.tight_layout(pad=2.5)
            img_path = os.path.join(PNG_DIR, "schedule_combined.png")
            plt.savefig(img_path, bbox_inches='tight', dpi=200, facecolor=fig_combined.get_facecolor())
            plt.close(fig_combined)
            fig_combined = None
            
            # Lưu ảnh vào cache để gửi nhanh lần sau
            image_cache.set_schedule_image(img_path)

            # Lưu ảnh vào cache RAM
            image_cache.set_schedule_image(img_path)

            with open(img_path, "rb") as img_file:
                msg = await update.message.reply_photo(
                    photo=img_file,
                    caption="🗓️ Lịch dạy + 📋 Khung giờ",
                    reply_markup=reply_markup
                )

            if msg and msg.photo:
                biggest = msg.photo[-1]
                upsert_media_cache(
                    cache_key="schedule_current_week",
                    file_id=biggest.file_id,
                    file_unique_id=biggest.file_unique_id,
                    local_path=img_path,
                    content_hash=get_file_hash(img_path)
                )
        finally:
            if fig_combined is not None:
                plt.close(fig_combined)

    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}")

# --- QUẢN LÝ USER (COMMAND) ---
@with_user_lock
async def adduser(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Hiển typing indicator
    await update.message.chat.send_action(action="typing")
    
    # Kiểm tra quyền - chỉ role 'a' được dùng lệnh này
    role = get_user_role(user_id)
    if role != 'a':
        await update.message.reply_text("❌ Bạn không có quyền sử dụng lệnh này.", reply_markup=ReplyKeyboardRemove())
        return
    
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("SELECT user_id, username, role FROM users ORDER BY user_id;")
        users_list = cur.fetchall()
        cur.close()
        conn.close()
        
        if not users_list:
            msg = "📋 Chưa có người dùng nào.\n\n"
            msg += "Sử dụng SQL để thêm:\nINSERT INTO users (user_id, username, role) VALUES (user_id, 'username', 'role');"
            await update.message.reply_text(msg, reply_markup=ReplyKeyboardRemove())
            return
        
        # Hiển thị danh sách người dùng
        msg = "👥 Danh sách người dùng:\n\n"
        for uid, username, urole in users_list:
            role_display = "Admin (a)" if urole == 'a' else "Staff (c)" if urole == 'c' else urole
            msg += f"• ID: {uid} | User: {username} | Role: {role_display}\n"
        
        # Tạo nút quản lý
        keyboard = [
            [InlineKeyboardButton("➕ Thêm", callback_data="user_add"),
             InlineKeyboardButton("✏️ Sửa", callback_data="user_edit")],
            [InlineKeyboardButton("✂️ Xóa", callback_data="user_delete")]
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        
        await update.message.reply_text(msg, reply_markup=reply_markup)
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

# --- XỬ LÝ THÊM USER ---
async def _process_user_add(update: Update, context: ContextTypes.DEFAULT_TYPE, user_id_input: str):
    user_id_input = user_id_input.strip()
    print(f"DEBUG: _process_user_add called with input={user_id_input}")
    
    # VALIDATION: Check user ID format
    try:
        validate_user_id(user_id_input)
    except ValidationError as e:
        await update.message.reply_text(f"❌ {str(e)} Thử lại:")
        return
    
    new_user_id = int(user_id_input)
    
    # VALIDATION: Check if user already exists
    if check_user_exists(new_user_id):
        await update.message.reply_text(f"❌ User ID {new_user_id} đã tồn tại. Thử ID khác:")
        return
    
    context.user_data['waiting_for_user_add_id'] = False
    context.user_data['user_add_id'] = new_user_id
    print(f"DEBUG: set user_add_id to {new_user_id}")
    
    await update.message.reply_text("📝 Nhập tên người dùng:")
    context.user_data['waiting_for_user_add_name'] = True

async def message_handler_user_add_name(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str = None):
    username = (input_str or update.message.text).strip()
    
    # VALIDATION: Check username
    try:
        if not username or len(username) < 2:
            raise ValidationError("Tên người dùng phải có ít nhất 2 ký tự")
        if len(username) > 100:
            raise ValidationError("Tên người dùng không được vượt quá 100 ký tự")
    except ValidationError as e:
        await update.message.reply_text(f"❌ {str(e)} Thử lại:")
        return
    
    context.user_data['waiting_for_user_add_name'] = False
    context.user_data['user_add_name'] = username
    
    keyboard = [
        [InlineKeyboardButton("Admin (a)", callback_data="user_add_role:a")],
        [InlineKeyboardButton("Staff (c)", callback_data="user_add_role:c")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await update.message.reply_text("🎯 Chọn role:", reply_markup=reply_markup)

# --- HELPER FUNCTION ĐỂ MAP CALLBACK SANG TÊN NÚT ---
def get_button_name(callback_data: str) -> str:
    """Map callback_data sang tên nút tiếng Việt"""
    button_map = {
        # Menu buttons
        "menu:schedule": "🗓️ Xem lịch",
        "menu:excel": "📊 Xuất Excel",
        "menu:ping": "🌊 Ping",
        "menu:schools": "🏫 Trường",
        "menu:classes": "📚 Lịch dạy",
        "menu:sessions": "⏰ Khung giờ",
        "menu:subjects": "📖 Môn học",
        "menu:adduser": "👤 Người dùng",
        "menu:backupnow": "🗄️ Backup ngay",
        "menu:logs": "📝 Log tin nhắn",
        # Color buttons
        "color:#FF66CC": "🌸 Hồng cánh sen",
        "color:#FFD700": "☀️ Vàng nắng",
        "color:#00CC99": "🧊 Xanh ngọc",
        "color:#F4B083": "🍑 Cam đào",
        "color:#344979": "🌊 Xanh navy",
        "color:#FF0000": "🍓 Đỏ tươi",
        "color:#FF9800": "🍊 Cam",
        "color:#FFC107": "🌼 Vàng hoa",
        "color:#00AA00": "🍃 Xanh lá",
        "color:#0000FF": "🐬 Xanh dương",
        "color:#9C27B0": "🍇 Tím",
        "color:#8B4513": "🧸 Nâu",
        "color:#000000": "🌑 Đen",
    }
    return button_map.get(callback_data, callback_data)

# --- LỆNH START ---
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    role = get_user_role(user_id)
    if not role:
        await update.message.reply_text(f"ID: {user_id}\nVui lòng chờ cấp quyền.", reply_markup=ReplyKeyboardRemove())
        return

    # Tạo menu nút bấm
    keyboard = []
    
    # Dòng 1: Lịch dạy lên đầu (3 nút)
    keyboard.append([
        InlineKeyboardButton("📚 Lịch dạy", callback_data="menu:classes"),
        InlineKeyboardButton("🏫 Trường", callback_data="menu:schools"),
        InlineKeyboardButton("⏰ Khung giờ", callback_data="menu:sessions")
    ])
    
    # Dòng 2: (3 nút)
    keyboard.append([
        InlineKeyboardButton("📖 Môn học", callback_data="menu:subjects"),
        InlineKeyboardButton("📥 Xuất Excel", callback_data="menu:excel"),
        InlineKeyboardButton("🚀 Gửi Solo", callback_data="menu:solo_send")
    ])
    
    # Dòng 3: (2 nút)
    keyboard.append([
        InlineKeyboardButton("🌊 Ping", callback_data="menu:ping"),
        InlineKeyboardButton("👤 Người dùng", callback_data="menu:adduser")
    ])
    
    # Dòng 4: Admin menu (chỉ Log tin nhắn)
    if role == 'a':
        keyboard.append([
            InlineKeyboardButton("🗄️ Backup ngay", callback_data="menu:backupnow"),
            InlineKeyboardButton("📝 Log tin nhắn", callback_data="menu:logs")
        ])
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    msg = "🎯 Chào mừng đến với hệ thống quản lý lịch dạy!\n\n"
    if role == 'a':
        msg += "🔑 Quyền: Admin (Full quyền)\n"
    else:
        msg += "🔑 Quyền: User\n"
    msg += "\n👇 Chọn chức năng bên dưới:"
    
    await update.message.reply_text(msg, reply_markup=reply_markup)

# --- CALLBACK FEEDBACK WRAPPER ---
class _CallbackMessageProxy:
    def __init__(self, message, ack_once):
        self._message = message
        self._ack_once = ack_once

    async def reply_text(self, *args, **kwargs):
        await self._ack_once()
        return await self._message.reply_text(*args, **kwargs)

    async def reply_photo(self, *args, **kwargs):
        await self._ack_once()
        return await self._message.reply_photo(*args, **kwargs)

    async def reply_document(self, *args, **kwargs):
        # Gửi upload_document action trước khi ack
        try:
            await self._message.chat.send_action(action="upload_document")
        except Exception:
            pass
        await self._ack_once()
        return await self._message.reply_document(*args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._message, name)


class _CallbackQueryProxy:
    def __init__(self, query, ack_once):
        self._query = query
        self._ack_once = ack_once
        self.message = _CallbackMessageProxy(query.message, ack_once)

    async def answer(self, *args, **kwargs):
        # Giữ viền trắng chạy: bỏ qua answer() rỗng, chỉ forward alert/text.
        if args or kwargs:
            return await self._query.answer(*args, **kwargs)
        return None

    async def edit_message_text(self, *args, **kwargs):
        await self._ack_once()
        return await self._query.edit_message_text(*args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._query, name)


def _create_callback_progress_proxy(raw_query):
    stop_event = asyncio.Event()
    answered = False
    typing_task = None

    async def ack_once():
        nonlocal answered
        if answered:
            return
        answered = True
        stop_event.set()
        # Dừng typing action ngay lập tức
        if typing_task:
            typing_task.cancel()
        try:
            await raw_query.answer()
        except Exception:
            pass

    async def typing_loop():
        try:
            while not stop_event.is_set():
                try:
                    await raw_query.message.chat.send_action(action="typing")
                except Exception:
                    break
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=0.8)
                except asyncio.TimeoutError:
                    continue
        except asyncio.CancelledError:
            # Dừng yên tĩnh khi được hủy
            pass
        except Exception:
            # Catch any other exceptions silently
            pass

    typing_task = asyncio.create_task(typing_loop())
    return _CallbackQueryProxy(raw_query, ack_once), ack_once

# --- CALLBACK HANDLER CHO MENU ---
async def menu_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    raw_query = update.callback_query
    user_id = raw_query.from_user.id
    callback_data = raw_query.data

    # Determine action based on callback_data
    if callback_data.startswith("classes_filter:"):
        action = callback_data
    elif callback_data.startswith("menu:"):
        action = callback_data.replace("menu:", "")
    else:
        action = callback_data

    if action == "solo_send":
        # Hiện danh sách user để chọn gửi solo
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT user_id, username FROM users ORDER BY user_id;")
            users_list = cur.fetchall()
            cur.close()
            conn.close()
            if not users_list:
                await raw_query.message.reply_text("❌ Không có user nào để gửi solo.")
                return
            keyboard = []
            for uid, uname in users_list:
                keyboard.append([InlineKeyboardButton(f"{uname} ({uid})", callback_data=f"solo_user:{uid}")])
            reply_markup = InlineKeyboardMarkup(keyboard)
            await raw_query.message.reply_text("👤 Chọn user để gửi solo:", reply_markup=reply_markup)
        except Exception as e:
            await raw_query.message.reply_text(f"❌ Lỗi: {e}")
        return

    # Bật hiệu ứng chạy song song: viền trắng nút + typing cho đến khi bot gửi phản hồi đầu tiên.
    query, _ack_once = _create_callback_progress_proxy(raw_query)

    if callback_data.startswith("solo_user:"):
        # Gửi solo đến user đã chọn
        solo_user_id = int(callback_data.replace("solo_user:", ""))
        url = "https://tvscheng.space/"
        solo_captions = [
            # Nhớ nhung ngọt ngào
            "Tự nhiên nghĩ đến em, nhớ ghê 😢",
            "Anh đang nghĩ đến em đó, em có biết không? 💭",
            "Ngồi một mình tự nhiên nhớ em quá 😔 💙",
            "Không biết lúc này em đang làm gì, nhưng anh đang nghĩ đến em 😊",
            "Anh nhớ em, nhắn thôi 😔",
            "Tự nhiên nhớ nụ cười của em ghê 😊",
            "Anh hay nghĩ đến em lắm, phiền không? 😄",
            "Cứ ngồi yên một mình là lại nhớ em liền 💙",
            "Em có đang nghĩ đến anh không? Vì anh đang nghĩ đến em đó 👀",
            "Không có lý do gì hết, chỉ là nhớ em thôi 🤍",

            # Hạnh phúc, ấm áp
            "Hôm nay của em thế nào rồi? Kể anh nghe đi 😊",
            "Anh thấy vui hơn mỗi khi nghĩ đến em 🌸",
            "Em là lý do hôm nay của anh tốt hơn đó 💛",
            "Anh muốn thấy mặt em lúc này quá 😔",
            "Gặp em là anh thấy ngày hôm nay có ý nghĩa hơn rồi ☀️",
            "Anh thích lúc chỉ có hai đứa mình lắm 🌿",
            "Mỗi lần nhớ đến em là anh tự nhiên cười, kỳ ghê 😅 😊",
            "Em đang làm gì vậy? Anh muốn biết lắm 👀",
            "Anh muốn gặp em, chỉ vậy thôi 😔",
            "Hôm nay em có vui không? Anh hỏi thật đó nha 💬",

            # Quan tâm ngọt ngào
            "Nhớ ăn đủ bữa nha em, anh nhắc vì nhớ em đó 🍱",
            "Em có ngủ đủ giấc không? Anh lo lắm 🌙",
            "Đừng làm việc quá sức nha, anh muốn em khoẻ 💪",
            "Nhớ uống nước nha em, anh nhắc hoài vì quan tâm đó 😊",
            "Hôm nay nhớ nghỉ ngơi nha, em quan trọng với anh lắm 🌸",
            "Anh mong hôm nay của em nhẹ nhàng và vui vẻ ☀️",
            "Nếu em mệt thì nghỉ nha, anh ở đây nếu em cần 🤝",
            "Anh chỉ muốn em biết là có anh luôn ở đây 🤝",
            "Dù hôm nay thế nào thì anh vẫn nghĩ đến em nha 🤍",
            "Em ổn chứ? Anh hỏi vì thật sự muốn biết nha 😊",

            # Ngọt nhẹ, dễ thương
            "Em hay thật đó, anh chịu rồi 😒 ❤️",
            "Anh thấy may mắn vì có em lắm 🍀",
            "Em đáng yêu lắm, em có biết không? 😊",
            "Anh không cần gì nhiều, chỉ cần em ổn là được 🤍",
            "Nhìn cái này tự nhiên nghĩ đến em liền 😄",
            "Anh muốn ôm em lúc này ghê 😢",
            "Em cười đi, anh muốn tưởng tượng ra cái đó 😊",
            "Anh thích em lắm, nói để em biết thôi ❤️",
            "Được ở bên em là anh thấy đủ rồi 🌿 🤍",
            "Em là điều tốt nhất trong ngày của anh đó 💛",
        ]
        caption = random.choice(solo_captions)
        try:
            await context.bot.send_message(
                chat_id=solo_user_id,
                text=f"💌 {caption}\n\n{url}",
                disable_web_page_preview=False
            )
            await query.message.reply_text(
                f"✅ Đã gửi cho user {solo_user_id}.\n\n"
                f"📨 Nội dung đã gửi:\n💌 {caption}\n\n{url}"
            )
        except Exception as e:
            await query.message.reply_text(f"❌ Không gửi được cho user {solo_user_id}: {e}")
        return
    
    # Log callback action (trừ action "logs" để không lộn xộn log)
    if action != "logs":
        button_name = get_button_name(callback_data)
        log_message(user_id, f"🔘 {button_name}")
    
    # Kiểm tra quyền
    role = get_user_role(user_id)
    if not role:
        await raw_query.answer("❌ Bạn chưa có quyền sử dụng!", show_alert=True)
        return
    
    # Admin only commands
    if action in ("adduser", "backupnow") and role != 'a':
        await raw_query.answer("❌ Chỉ Admin mới có quyền này!", show_alert=True)
        return

    # Bật hiệu ứng chạy song song: viền trắng nút + typing cho đến khi bot gửi phản hồi đầu tiên.
    query, _ack_once = _create_callback_progress_proxy(raw_query)
    
    # Xử lý các callback không phải menu: trước tiên
    if callback_data.startswith("delsession_school:") and not callback_data.startswith("classes_filter:"):
        # User chọn trường, hiển thị danh sách tiết
        school_id = int(callback_data.replace("delsession_school:", ""))
        await _show_delsession_slots_for_school(query.message, school_id)
        return
    
    if callback_data.startswith("editsession_school:"):
        # User chọn trường để sửa, hiển thị danh sách tiết của trường đó
        school_id = int(callback_data.replace("editsession_school:", ""))
        await _show_editsession_slots_for_school(query.message, school_id)
        return
    
    if callback_data.startswith("addsession_school:"):
        # User chọn trường để thêm, hiển thị chọn buổi
        school_id = int(callback_data.replace("addsession_school:", ""))
        context.user_data['session_school_id'] = school_id
        
        # Lấy tên trường để hiển thị
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT name FROM schools WHERE id = %s;", (school_id,))
            result = cur.fetchone()
            cur.close()
            conn.close()
            
            school_name = result[0] if result else "N/A"
            
            # Hiển thị chọn buổi
            keyboard = [
                [InlineKeyboardButton("🌅 Sáng", callback_data="session_choose_period:sang"),
                 InlineKeyboardButton("🌤️ Chiều", callback_data="session_choose_period:chieu")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"📅 Chọn buổi ({school_name}):", reply_markup=reply_markup)
            context.user_data['session_period_type'] = None
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
        return
    
    # Gọi hàm tương ứng
    if action == "schedule":
        # Tạo fake Update object để tái sử dụng hàm cũ
        fake_update = type('obj', (object,), {
            'message': query.message,
            'effective_user': query.from_user
        })()
        await show_full_schedule(fake_update, context)
    
    elif action == "excel":
        fake_update = type('obj', (object,), {
            'message': query.message,
            'effective_user': query.from_user
        })()
        await export_all_excel(fake_update, context)
    
    elif action == "schools":
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT id, name, province, COALESCE(color, '#000000') FROM schools ORDER BY id;")
            schools_list = cur.fetchall()
            cur.close()
            conn.close()

            keyboard = [
                [InlineKeyboardButton("➕ Thêm", callback_data="menu:addschool"),
                InlineKeyboardButton("✏️ Sửa", callback_data="menu:editschool")],
                [InlineKeyboardButton("🗑️ Xóa", callback_data="menu:delschool")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)

            if not schools_list:
                await query.message.reply_text("❌ Chưa có trường nào.", reply_markup=reply_markup)
                return

            table_data = [[sid, sname, prov] for sid, sname, prov, _ in schools_list]
            headers = ["STT", "Tên trường", "Tỉnh - TP"]
            df = pd.DataFrame(table_data, columns=headers)

            max_school_name_len = max(len(sname) for _, sname, _, _ in schools_list)
            width = max(12, min(30, 6 + max_school_name_len * 0.3))

            fig_sc = None
            try:
                fig_sc, ax_sc = plt.subplots(
                    figsize=(6, max(1.2, 0.5 + 0.55 * len(df))),
                    facecolor='#F0EEF6'
                )
                ax_sc.axis('off')
                tbl_sc = ax_sc.table(cellText=df.values, colLabels=df.columns, cellLoc='center', loc='center')
                tbl_sc.auto_set_font_size(False)
                tbl_sc.set_fontsize(11)
                tbl_sc.scale(1.2, 1.8)
                for (i, j), cell in tbl_sc.get_celld().items():
                    cell.set_text_props(weight='bold')
                    if i == 0:
                        cell.set_facecolor('#5D6DA5')
                        cell.set_text_props(color='white', weight='bold')
                    if j == 0:
                        cell.set_width(0.12)
                    elif j == 1:
                        cell.set_width(0.55)
                    elif j == 2:
                        cell.set_width(0.33)
                for i, (sid, sname, prov, color_hex) in enumerate(schools_list):
                    cell = tbl_sc[i+1, 1]
                    cell.set_facecolor(color_hex)
                    if color_hex.lower() in ['#344979', '#5d6da5', '#9896bb']:
                        cell.set_text_props(color='white', weight='bold')
                    else:
                        cell.set_text_props(color='black', weight='bold')
                plt.tight_layout(pad=2.0)
                img_path_sc = os.path.join(PNG_DIR, "schools_table.png")
                plt.savefig(img_path_sc, bbox_inches='tight', dpi=200, facecolor=fig_sc.get_facecolor())
                plt.close(fig_sc)
                fig_sc = None
                with open(img_path_sc, "rb") as img_file:
                    await query.message.reply_photo(img_file, caption="📚 Danh sách trường", reply_markup=reply_markup)
            except Exception as e_img:
                if fig_sc is not None:
                    plt.close(fig_sc)
                await query.message.reply_text("❌ Lỗi vẽ bảng trường", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif action == "addschool":
        # Chỉ hiện hướng dẫn thêm
        msg = "🏫 Nhập tên Trường - Tỉnh/TP\n💡 Ví dụ: TH ABC - Vũng Tàu"
        
        await query.message.reply_text(msg)
        context.user_data['waiting_for_addschool_new_format'] = True
    
    elif action == "editschool":
        # Hiện danh sách trường để chọn sửa
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT id, name FROM schools ORDER BY id;")
            schools_list = cur.fetchall()
            cur.close()
            conn.close()
            
            if not schools_list:
                await query.message.reply_text("❌ Chưa có trường nào")
                return
            
            keyboard = []
            for sid, sname in schools_list:
                keyboard.append([InlineKeyboardButton(f"{sid}. {sname}", callback_data=f"school_edit_select:{sid}")])
            
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text("📝 Chọn trường để sửa:", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif action == "delschool":
        # Hiện danh sách trường để chọn xóa
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT id, name FROM schools ORDER BY id;")
            schools_list = cur.fetchall()
            cur.close()
            conn.close()
            
            if not schools_list:
                await query.message.reply_text("❌ Chưa có trường nào")
                return
            
            keyboard = []
            for sid, sname in schools_list:
                keyboard.append([InlineKeyboardButton(f"{sid}. {sname}", callback_data=f"school_delete_select:{sid}")])
            
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text("🗑️ Chọn trường để xóa:", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif action == "sessions":
        # Hiển thị bảng khung giờ bằng ảnh và nút quản lý
        try:
            # Gọi lại logic tạo bảng khung giờ như hàm sessions command
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("""
                SELECT ss.id, ss.school_id, s.name, COALESCE(s.color, '#000000'), ss.session, ss.slot_number, ss.time_range
                FROM school_slots ss
                LEFT JOIN schools s ON ss.school_id = s.id
                ORDER BY ss.school_id, ss.session, ss.slot_number
            """)
            sessions_list = cur.fetchall()
            cur.close()
            conn.close()

            keyboard = [
                [InlineKeyboardButton("➕ Thêm", callback_data="menu:addsession"),
                 InlineKeyboardButton("✏️ Sửa", callback_data="menu:editsession")],
                [InlineKeyboardButton("✂️ Xóa", callback_data="menu:delsession")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)

            if not sessions_list:
                await query.message.reply_text("❌ Chưa có khung giờ nào", reply_markup=reply_markup)
                return

            # Build DataFrame and image as in sessions()
            schools_dict = {}
            for session_id, school_id, school_name, color_hex, session, slot_num, time_range in sessions_list:
                school_name_display = school_name or "N/A"
                if school_name_display not in schools_dict:
                    schools_dict[school_name_display] = color_hex
            schools_list_sorted = sorted(list(schools_dict.keys()))

            session_slot_pairs = {}
            for session_id, school_id, school_name, color_hex, session, slot_num, time_range in sessions_list:
                school_name_display = school_name or "N/A"
                session_display = session if session else session
                key = (session_display, slot_num)
                if key not in session_slot_pairs:
                    session_slot_pairs[key] = {}
                session_slot_pairs[key][school_name_display] = format_time_range_for_display(time_range)

            table_data = []
            for session, slot_num in sorted(session_slot_pairs.keys(), key=lambda x: (0 if x[0] == 'Sáng' else 1, x[1])):
                row = [session, str(slot_num)]
                for school in schools_list_sorted:
                    time_val = session_slot_pairs[(session, slot_num)].get(school, "")
                    row.append(time_val)
                table_data.append(row)

            headers = ["Buổi", "Tiết"] + schools_list_sorted
            df = pd.DataFrame(table_data, columns=headers)

            fig, ax = plt.subplots(
                figsize=(max(5, 2 + len(schools_list_sorted) * 2.5), max(1.2, 0.5 + 0.55 * len(df))),
                facecolor='#F0EEF6'
            )
            ax.axis('off')
            tbl = ax.table(cellText=df.values, colLabels=df.columns, cellLoc='center', loc='center')
            tbl.auto_set_font_size(False)
            tbl.set_fontsize(10)
            tbl.scale(1.5, 1.8)
            set_sessions_table_column_widths(tbl, len(schools_list_sorted))
            for (i, j), cell in tbl.get_celld().items():
                cell.set_text_props(weight='bold')
            for col_idx, school_name in enumerate(schools_list_sorted):
                color_hex = schools_dict[school_name]
                cell = tbl[0, col_idx + 2]
                cell.set_facecolor(color_hex)
                if color_hex.lower() in ['#344979', '#5d6da5', '#9896bb']:
                    cell.set_text_props(color='white')
                else:
                    cell.set_text_props(color='black')
            plt.tight_layout()
            img_path = os.path.join(PNG_DIR, "sessions_table.png")
            plt.savefig(img_path, bbox_inches='tight', dpi=200, facecolor=fig.get_facecolor())
            with open(img_path, "rb") as img_file:
                await query.message.reply_photo(img_file, caption="⏰ Khung Giờ Tất Cả Trường", reply_markup=reply_markup)
            plt.close(fig)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif action == "subjects":
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT id, name FROM subjects ORDER BY name")
            subjects_list = cur.fetchall()
            cur.close()
            conn.close()
            
            keyboard = [
                [InlineKeyboardButton("➕ Thêm", callback_data="menu:addsubject"),
                InlineKeyboardButton("✏️ Sửa", callback_data="menu:editsubject"),
                InlineKeyboardButton("✂️ Xóa", callback_data="menu:delsubject")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            
            if not subjects_list:
                await query.message.reply_text("📚 Danh sách môn học:\n\n❌ Chưa có môn nào.", reply_markup=reply_markup)
                return

            table_data = [[idx, subj_name] for idx, (subj_id, subj_name) in enumerate(subjects_list, 1)]
            headers = ["STT", "Môn học"]
            df_subj = pd.DataFrame(table_data, columns=headers)
            
            fig_s = None
            try:
                fig_s, ax_s = plt.subplots(figsize=(5, max(1.2, 0.5 + 0.55 * len(df_subj))), facecolor='#F0EEF6')
                ax_s.axis('off')
                tbl_s = ax_s.table(cellText=df_subj.values, colLabels=df_subj.columns, cellLoc='center', loc='center')
                tbl_s.auto_set_font_size(False)
                tbl_s.set_fontsize(11)
                tbl_s.scale(1.5, 1.8)
                for (i, j), cell in tbl_s.get_celld().items():
                    cell.set_text_props(weight='bold')
                    if i == 0:
                        cell.set_facecolor('#5D6DA5')
                        cell.set_text_props(color='white', weight='bold')
                    elif i % 2 == 0:
                        cell.set_facecolor('#EEF0F8')
                    if j == 0:
                        cell.set_width(0.15)
                    else:
                        cell.set_width(0.55)
                plt.tight_layout(pad=2.0)
                img_path_s = os.path.join(PNG_DIR, "subjects_table.png")
                plt.savefig(img_path_s, bbox_inches='tight', dpi=200, facecolor=fig_s.get_facecolor())
                plt.close(fig_s)
                fig_s = None
                with open(img_path_s, "rb") as img_file:
                    await query.message.reply_photo(img_file, caption="📚 Danh sách môn học", reply_markup=reply_markup)
            except Exception as e_img:
                if fig_s is not None:
                    plt.close(fig_s)
                msg = "📚 Danh sách môn học:\n\n"
                for idx, (subj_id, subj_name) in enumerate(subjects_list, 1):
                    msg += f"{idx}. {subj_name}\n"
                await query.message.reply_text(msg, reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi môn học: {e}")
    elif action == "addsubject":
        await query.message.reply_text("📝 Nhập tên môn học (VD: KNS, CDS, STEAM):")
        context.user_data['waiting_for_addsubject'] = True
    
    elif action == "editsubject":
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("SELECT id, name FROM subjects ORDER BY name")
        subjects_list = cur.fetchall()
        cur.close()
        conn.close()
        
        if not subjects_list:
            await query.message.reply_text("❌ Chưa có môn học nào.")
            return
        
        keyboard = []
        for subj_id, subj_name in subjects_list:
            keyboard.append([InlineKeyboardButton(f"📚 {subj_name}", callback_data=f"subject_edit_select:{subj_id}")])
        
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.message.reply_text("📖 Chọn môn học cần sửa:", reply_markup=reply_markup)
    
    elif action == "delsubject":
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("SELECT id, name FROM subjects ORDER BY name")
        subjects_list = cur.fetchall()
        cur.close()
        conn.close()
        
        if not subjects_list:
            await query.message.reply_text("❌ Chưa có môn học nào.")
            return
        
        keyboard = []
        for subj_id, subj_name in subjects_list:
            keyboard.append([InlineKeyboardButton(f"✂️ {subj_name}", callback_data=f"subject_delete_select:{subj_id}")])
        
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.message.reply_text("📖 Chọn môn học cần xóa:", reply_markup=reply_markup)
    
    elif action == "addsubject":
        await query.message.reply_text("📝 Nhập tên môn học (VD: KNS, CDS, STEAM):")
        context.user_data['waiting_for_addsubject'] = True
    
    elif action == "addsession":
        # Hiển thị danh sách trường để chọn trước
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT id, name FROM schools ORDER BY id;")
            schools = cur.fetchall()
            cur.close()
            conn.close()
            
            if not schools:
                await query.message.reply_text("❌ Chưa có trường nào.")
                return
            
            buttons = []
            for idx, (school_id, school_name) in enumerate(schools, 1):
                buttons.append([InlineKeyboardButton(f"{idx}. {school_name}", callback_data=f"addsession_school:{school_id}")])
            
            reply_markup = InlineKeyboardMarkup(buttons)
            await query.message.reply_text("🏫 Chọn trường để thêm khung giờ:", reply_markup=reply_markup)
            context.user_data['adding_session'] = True
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif action == "editsession":
        # Hiện danh sách trường để chọn sửa khung giờ
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT id, name FROM schools ORDER BY id;")
            schools = cur.fetchall()
            cur.close()
            conn.close()
            
            if not schools:
                await query.message.reply_text("❌ Chưa có trường nào.")
                return
            
            buttons = []
            for idx, (school_id, school_name) in enumerate(schools, 1):
                buttons.append([InlineKeyboardButton(f"{idx}. {school_name}", callback_data=f"editsession_school:{school_id}")])
            
            reply_markup = InlineKeyboardMarkup(buttons)
            await query.message.reply_text("🏫 Chọn trường để sửa khung giờ:", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif action == "delsession":
        # Hiển thị nút chọn trường để xóa khung giờ
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT id, name FROM schools ORDER BY id;")
            schools = cur.fetchall()
            cur.close()
            conn.close()
            
            if not schools:
                await query.message.reply_text("❌ Chưa có trường nào.")
                return
            
            buttons = []
            for idx, (school_id, school_name) in enumerate(schools, 1):
                buttons.append([InlineKeyboardButton(f"{idx}. {school_name}", callback_data=f"delsession_school:{school_id}")])
            
            reply_markup = InlineKeyboardMarkup(buttons)
            await query.message.reply_text("🏫 Chọn trường để xóa khung giờ:", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif callback_data.startswith("delsession_slot:"):
        # User chọn tiết để xóa
        slot_id = int(callback_data.replace("delsession_slot:", ""))
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            
            # Lấy thông tin khung giờ
            cur.execute("""
                SELECT ss.session, ss.slot_number, s.name
                FROM school_slots ss
                LEFT JOIN schools s ON ss.school_id = s.id
                WHERE ss.id = %s
            """, (slot_id,))
            result = cur.fetchone()
            
            if result:
                session, slot_num, school_name = result
                
                # Xóa khung giờ
                cur.execute("DELETE FROM school_slots WHERE id = %s;", (slot_id,))
                conn.commit()
                invalidate_schedule_cache()
                await schedule_delayed_backup(context, "Xóa khung giờ")
                
                session_icon = "🌅" if session == "Sáng" else "🌤️"
                await query.message.reply_text(f"✅ Đã xóa {session_icon} {session} - Tiết {slot_num} ({school_name})")
            else:
                await query.message.reply_text("❌ Không tìm thấy khung giờ")
            
            cur.close()
            conn.close()
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif action == "addclass":
        for key in [
            'addclass_date', 'addclass_period_type', 'addclass_school_id',
            'addclass_slot_number', 'addclass_subject_id', 'addclass_class_id',
            'waiting_for_addclass_subject'
        ]:
            context.user_data.pop(key, None)

        # Hiện lịch chọn ngày trong tuần (Thứ 2 - Thứ 6)
        today = datetime.now().date()
        # Tính Monday của tuần hiện tại
        monday = today - timedelta(days=today.weekday())
        # Tính 5 ngày trong tuần (Thứ 2 - Thứ 6)
        week_dates = [monday + timedelta(days=i) for i in range(5)]
        
        # Tạo nút cho mỗi ngày trong tuần
        keyboard = []
        day_names = ["Thứ 2", "Thứ 3", "Thứ 4", "Thứ 5", "Thứ 6"]
        for day_idx, date_obj in enumerate(week_dates):
            date_key = date_obj.strftime("%Y%m%d")
            day_label = f"{day_names[day_idx]} ({date_obj.strftime('%d/%m')})"
            keyboard.append([InlineKeyboardButton(day_label, callback_data=f"addclass_date:{date_key}")])
        
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.message.reply_text("📅 Chọn thứ/ngày dạy (trong tuần hiện tại):", reply_markup=reply_markup)
    
    elif action == "classes":
        # Hiển thị lịch dạy + khung giờ (giống schedule)
        fake_update = type('obj', (object,), {
            'message': query.message,
            'effective_user': query.from_user
        })()
        await show_full_schedule(fake_update, context)
    
    elif action == "editclass":
        for key in [
            'editclass_date', 'editclass_period_type', 'editclass_school_id',
            'editclass_slot_number', 'editclass_subject_id', 'editclass_old_key',
            'waiting_for_editclass_subject'
        ]:
            context.user_data.pop(key, None)

        try:
            conn = get_db_connection()
            cur = conn.cursor()
            ensure_schedule_schema(cur)
            
            # Lấy danh sách ngày có lịch
            cur.execute("""
                SELECT DISTINCT class_date FROM schedules 
                WHERE class_date IS NOT NULL
                ORDER BY class_date DESC
                LIMIT 100
            """)
            dates_with_schedule = [row[0] for row in cur.fetchall()]
            cur.close()
            conn.close()
            
            if not dates_with_schedule:
                await query.message.reply_text("❌ Chưa có lịch dạy nào để sửa.")
                return

            keyboard = []
            day_names_map = {0: "Thứ 2", 1: "Thứ 3", 2: "Thứ 4", 3: "Thứ 5", 4: "Thứ 6", 5: "Thứ 7", 6: "CN"}
            
            for date_obj in dates_with_schedule:
                date_key = date_obj.strftime("%Y%m%d")
                day_of_week = date_obj.weekday()
                day_name = day_names_map.get(day_of_week, "?")
                day_label = f"{day_name} ({date_obj.strftime('%d/%m')})"
                keyboard.append([InlineKeyboardButton(day_label, callback_data=f"editclass_pick_date:{date_key}")])

            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text("📅 Chọn ngày lịch cần sửa:", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif action == "delclass":
        for key in ['delclass_date', 'delclass_period_type', 'delclass_school_id', 'delclass_slot_number']:
            context.user_data.pop(key, None)

        try:
            conn = get_db_connection()
            cur = conn.cursor()
            ensure_schedule_schema(cur)
            
            # Lấy danh sách ngày có lịch
            cur.execute("""
                SELECT DISTINCT class_date FROM schedules 
                WHERE class_date IS NOT NULL
                ORDER BY class_date DESC
                LIMIT 100
            """)
            dates_with_schedule = [row[0] for row in cur.fetchall()]
            cur.close()
            conn.close()
            
            if not dates_with_schedule:
                await query.message.reply_text("❌ Chưa có lịch dạy nào để xóa.")
                return

            keyboard = []
            day_names_map = {0: "Thứ 2", 1: "Thứ 3", 2: "Thứ 4", 3: "Thứ 5", 4: "Thứ 6", 5: "Thứ 7", 6: "CN"}
            
            for date_obj in dates_with_schedule:
                date_key = date_obj.strftime("%Y%m%d")
                day_of_week = date_obj.weekday()
                day_name = day_names_map.get(day_of_week, "?")
                day_label = f"{day_name} ({date_obj.strftime('%d/%m')})"
                keyboard.append([InlineKeyboardButton(day_label, callback_data=f"delclass_pick_date:{date_key}")])

            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text("📅 Chọn ngày lịch cần xóa:", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # ===== EDITCLASS PICK DATE (flow mới từ menu) =====
    elif query.data.startswith("editclass_pick_date:"):
        date_key = query.data.replace("editclass_pick_date:", "")
        try:
            class_date = datetime.strptime(date_key, "%Y%m%d").date()
            context.user_data['editclass_pick_date'] = class_date

            # Kiểm tra xem ngày này có lịch buổi nào
            conn = get_db_connection()
            cur = conn.cursor()
            ensure_schedule_schema(cur)
            
            # Kiểm tra buổi Sáng
            cur.execute("""
                SELECT COUNT(*) FROM schedules
                WHERE class_date = %s AND session = 'Sáng'
                  AND (class_id IS NOT NULL OR subject_id IS NOT NULL)
            """, (class_date,))
            has_sang = cur.fetchone()[0] > 0
            
            # Kiểm tra buổi Chiều
            cur.execute("""
                SELECT COUNT(*) FROM schedules
                WHERE class_date = %s AND session = 'Chiều'
                  AND (class_id IS NOT NULL OR subject_id IS NOT NULL)
            """, (class_date,))
            has_chieu = cur.fetchone()[0] > 0
            
            cur.close()
            conn.close()

            if not has_sang and not has_chieu:
                await query.message.reply_text(f"❌ Không có lịch dạy nào vào ngày {class_date.strftime('%d/%m/%Y')}.")
                return

            keyboard = []
            if has_sang:
                keyboard.append(InlineKeyboardButton("🌅 Sáng", callback_data="editclass_pick_period:sang"))
            if has_chieu:
                keyboard.append(InlineKeyboardButton("🌤️ Chiều", callback_data="editclass_pick_period:chieu"))
            
            # Nếu chỉ có 1 buổi thì tự động chọn luôn
            if len(keyboard) == 1:
                period_type = 'sang' if has_sang else 'chieu'
                context.user_data['editclass_pick_period'] = period_type
                session_label = "Sáng" if period_type == 'sang' else "Chiều"
                
                # Lấy tất cả tiết có lịch trong buổi đó, kèm thông tin trường
                conn = get_db_connection()
                cur = conn.cursor()
                ensure_schedule_schema(cur)
                cur.execute("""
                    SELECT DISTINCT sch.school_id, s.name, sch.slot_number, ss.time_range
                    FROM schedules sch
                    JOIN schools s ON s.id = sch.school_id
                    JOIN school_slots ss ON ss.school_id = sch.school_id AND ss.slot_number = sch.slot_number AND ss.session = %s
                    WHERE sch.class_date = %s AND sch.session = %s
                      AND (sch.class_id IS NOT NULL OR sch.subject_id IS NOT NULL)
                    ORDER BY sch.school_id, sch.slot_number
                """, (session_label, class_date, session_label))
                slots_list = cur.fetchall()
                cur.close()
                conn.close()

                if not slots_list:
                    await query.message.reply_text(f"❌ Không có lịch dạy nào vào buổi {session_label}.")
                    return

                keyboard_slots = []
                for school_id, school_name, slot_num, time_range in slots_list:
                    btn_text = f"{school_name} - Tiết {slot_num} ({format_time_range_for_display(time_range)})"
                    keyboard_slots.append([InlineKeyboardButton(
                        btn_text,
                        callback_data=f"editclass_pick_slot:{school_id}:{slot_num}"
                    )])
                reply_markup = InlineKeyboardMarkup(keyboard_slots)
                await query.message.reply_text(f"⏰ Chọn tiết ({session_label}):", reply_markup=reply_markup)
            else:
                # Có cả 2 buổi thì cho chọn
                reply_markup = InlineKeyboardMarkup([keyboard])
                await query.message.reply_text(
                    f"🕐 Chọn buổi ({class_date.strftime('%d/%m/%Y')}):",
                    reply_markup=reply_markup
                )
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")

    elif query.data.startswith("editclass_pick_period:"):
        period_type = query.data.replace("editclass_pick_period:", "")
        context.user_data['editclass_pick_period'] = period_type
        session_label = "Sáng" if period_type == 'sang' else "Chiều"
        class_date = context.user_data.get('editclass_pick_date')

        try:
            conn = get_db_connection()
            cur = conn.cursor()
            ensure_schedule_schema(cur)
            # Lấy tất cả tiết có lịch trong buổi đã chọn, kèm thông tin trường
            cur.execute("""
                SELECT DISTINCT sch.school_id, s.name, sch.slot_number, ss.time_range
                FROM schedules sch
                JOIN schools s ON s.id = sch.school_id
                JOIN school_slots ss ON ss.school_id = sch.school_id AND ss.slot_number = sch.slot_number AND ss.session = %s
                WHERE sch.class_date = %s AND sch.session = %s
                  AND (sch.class_id IS NOT NULL OR sch.subject_id IS NOT NULL)
                ORDER BY sch.school_id, sch.slot_number
            """, (session_label, class_date, session_label))
            slots_list = cur.fetchall()
            cur.close()
            conn.close()

            if not slots_list:
                await query.message.reply_text(f"❌ Không có lịch dạy nào vào buổi {session_label} ngày {class_date.strftime('%d/%m/%Y')}.")
                return

            keyboard = []
            for school_id, school_name, slot_num, time_range in slots_list:
                btn_text = f"{school_name} - Tiết {slot_num} ({format_time_range_for_display(time_range)})"
                keyboard.append([InlineKeyboardButton(
                    btn_text,
                    callback_data=f"editclass_pick_slot:{school_id}:{slot_num}"
                )])
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"⏰ Chọn tiết ({session_label}):", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")

    elif query.data.startswith("editclass_pick_slot:"):
        parts = query.data.replace("editclass_pick_slot:", "").split(":")
        school_id = int(parts[0])
        slot_number = int(parts[1])
        class_date = context.user_data.get('editclass_pick_date')
        period_type = context.user_data.get('editclass_pick_period', 'sang')
        session_label = "Sáng" if period_type == 'sang' else "Chiều"

        # Lấy thông tin lịch hiện tại
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            ensure_schedule_schema(cur)
            cur.execute("""
                SELECT s.school_id, s.slot_number, s.class_date,
                       sc.name as school_name,
                       COALESCE(cl.name, '') as class_name,
                       COALESCE(subj.name, '') as subject_name
                FROM schedules s
                LEFT JOIN schools sc ON s.school_id = sc.id
                LEFT JOIN classes cl ON s.class_id = cl.id
                LEFT JOIN subjects subj ON s.subject_id = subj.id
                WHERE s.school_id = %s AND s.slot_number = %s AND s.class_date = %s AND s.session = %s
            """, (school_id, slot_number, class_date, session_label))
            result = cur.fetchone()
            cur.close()
            conn.close()

            if not result:
                await query.message.reply_text(
                    f"❌ Không tìm thấy lịch dạy tại Tiết {slot_number} "
                    f"ngày {class_date.strftime('%d/%m/%Y')}. Kiểm tra lại."
                )
                return

            school_id, slot_num, class_date_val, school_name, class_name, subject_name = result
            
            # Lưu thông tin để sửa
            context.user_data['editclass_current'] = {
                'school_id': school_id,
                'slot_number': slot_num,
                'class_date': class_date_val,
                'school_name': school_name,
                'class_name': class_name,
                'subject_name': subject_name,
                'session': session_label
            }

            # Hiển thị thông tin lịch với 3 nút sửa
            day_of_week = class_date_val.weekday() + 2
            if day_of_week > 7:
                day_of_week = "CN"
            date_display = f"Thứ {day_of_week} - {class_date_val.strftime('%d/%m/%Y')}"
            session_label = "Sáng" if period_type == 'sang' else "Chiều"
            
            msg = f"📝 Thông tin lịch dạy:\n\n"
            msg += f"📅 {date_display}\n"
            msg += f"🕐 {session_label} - Tiết {slot_num}\n"
            msg += f"🏫 Trường: {school_name or 'N/A'}\n"
            msg += f"📖 Môn: {subject_name or 'N/A'}\n"
            msg += f"🎓 Lớp: {class_name or 'N/A'}\n\n"
            msg += f"Chọn mục cần sửa:"

            keyboard = [
                [InlineKeyboardButton("🏫 Sửa trường", callback_data="editclass_change_school")],
                [InlineKeyboardButton("📖 Sửa môn", callback_data="editclass_change_subject")],
                [InlineKeyboardButton("🎓 Sửa lớp", callback_data="editclass_change_class")],
                [InlineKeyboardButton("❌ Hủy", callback_data="editclass_cancel")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(msg, reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")

    # ===== EDITCLASS CHANGE SCHOOL =====
    elif query.data == "editclass_change_school":
        await query.answer()
        current = context.user_data.get('editclass_current')
        if not current:
            await query.message.reply_text("❌ Không tìm thấy thông tin lịch cần sửa.")
            return

        conn = get_db_connection()
        cursor = conn.cursor()
        try:
            cursor.execute("SELECT id, name FROM schools ORDER BY name")
            schools = cursor.fetchall()
            if not schools:
                await query.message.reply_text("❌ Không tìm thấy trường học nào.")
                return

            keyboard = [[InlineKeyboardButton(s[1], callback_data=f"editclass_newschool:{s[0]}")] for s in schools]
            keyboard.append([InlineKeyboardButton("« Quay lại", callback_data="editclass_back_to_info")])
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text("🏫 Chọn trường MỚI:", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
        finally:
            cursor.close()
            conn.close()

    # ===== EDITCLASS NEW SCHOOL SELECTED =====
    elif query.data.startswith("editclass_newschool:"):
        await query.answer()
        new_school_id = int(query.data.replace("editclass_newschool:", ""))
        current = context.user_data.get('editclass_current')
        if not current:
            await query.message.reply_text("❌ Không tìm thấy thông tin lịch cần sửa.")
            return

        conn = get_db_connection()
        cursor = conn.cursor()
        try:
            cursor.execute("SELECT name FROM schools WHERE id = %s", (new_school_id,))
            new_school = cursor.fetchone()
            if not new_school:
                await query.message.reply_text("❌ Không tìm thấy trường học.")
                return

            cursor.execute("""
                UPDATE schedules 
                SET school_id = %s 
                WHERE school_id = %s AND slot_number = %s AND class_date = %s AND session = %s
            """, (new_school_id, current['school_id'], current['slot_number'], current['class_date'], current['session']))
            conn.commit()
            
            await query.message.reply_text(f"✅ Đã cập nhật trường thành: {new_school[0]}")
            context.user_data.pop('editclass_current', None)
        except Exception as e:
            conn.rollback()
            await query.message.reply_text(f"❌ Lỗi: {e}")
        finally:
            cursor.close()
            conn.close()

    # ===== EDITCLASS CHANGE SUBJECT =====
    elif query.data == "editclass_change_subject":
        await query.answer()
        current = context.user_data.get('editclass_current')
        if not current:
            await query.message.reply_text("❌ Không tìm thấy thông tin lịch cần sửa.")
            return

        conn = get_db_connection()
        cursor = conn.cursor()
        try:
            cursor.execute("SELECT id, name FROM subjects ORDER BY name")
            subjects = cursor.fetchall()
            if not subjects:
                await query.message.reply_text("❌ Không tìm thấy môn học nào.")
                return

            keyboard = [[InlineKeyboardButton(s[1], callback_data=f"editclass_newsubject:{s[0]}")] for s in subjects]
            keyboard.append([InlineKeyboardButton("« Quay lại", callback_data="editclass_back_to_info")])
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text("📖 Chọn môn MỚI:", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
        finally:
            cursor.close()
            conn.close()

    # ===== EDITCLASS NEW SUBJECT SELECTED =====
    elif query.data.startswith("editclass_newsubject:"):
        await query.answer()
        new_subject_id = int(query.data.replace("editclass_newsubject:", ""))
        current = context.user_data.get('editclass_current')
        if not current:
            await query.message.reply_text("❌ Không tìm thấy thông tin lịch cần sửa.")
            return

        conn = get_db_connection()
        cursor = conn.cursor()
        try:
            cursor.execute("SELECT name FROM subjects WHERE id = %s", (new_subject_id,))
            new_subject = cursor.fetchone()
            if not new_subject:
                await query.message.reply_text("❌ Không tìm thấy môn học.")
                return

            cursor.execute("""
                UPDATE schedules 
                SET subject_id = %s 
                WHERE school_id = %s AND slot_number = %s AND class_date = %s AND session = %s
            """, (new_subject_id, current['school_id'], current['slot_number'], current['class_date'], current['session']))
            conn.commit()
            
            await query.message.reply_text(f"✅ Đã cập nhật môn thành: {new_subject[0]}")
            context.user_data.pop('editclass_current', None)
        except Exception as e:
            conn.rollback()
            await query.message.reply_text(f"❌ Lỗi: {e}")
        finally:
            cursor.close()
            conn.close()

    # ===== EDITCLASS CHANGE CLASS =====
    elif query.data == "editclass_change_class":
        await query.answer()
        current = context.user_data.get('editclass_current')
        if not current:
            await query.message.reply_text("❌ Không tìm thấy thông tin lịch cần sửa.")
            return

        context.user_data['waiting_for_editclass_change_class'] = True
        await query.message.reply_text("🎓 Nhập tên lớp MỚI:")

    # ===== EDITCLASS CANCEL =====
    elif query.data == "editclass_cancel":
        await query.answer()
        context.user_data.pop('editclass_current', None)
        await query.message.reply_text("❌ Đã hủy sửa lịch.")

    # ===== EDITCLASS BACK TO INFO =====
    elif query.data == "editclass_back_to_info":
        await query.answer()
        current = context.user_data.get('editclass_current')
        if not current:
            await query.message.reply_text("❌ Không tìm thấy thông tin lịch cần sửa.")
            return

        msg = f"📋 Thông tin lịch dạy:\n\n"
        msg += f"📅 Ngày: {current['class_date']}\n"
        msg += f"⏰ Tiết: {current['slot_number']}\n"
        msg += f"🏫 Trường: {current['school_name']}\n"
        msg += f"📖 Môn: {current['subject_name'] or 'Chưa có'}\n"
        msg += f"🎓 Lớp: {current['class_name'] or 'Chưa có'}"

        keyboard = [
            [InlineKeyboardButton("🏫 Sửa trường", callback_data="editclass_change_school")],
            [InlineKeyboardButton("📖 Sửa môn", callback_data="editclass_change_subject")],
            [InlineKeyboardButton("🎓 Sửa lớp", callback_data="editclass_change_class")],
            [InlineKeyboardButton("❌ Hủy", callback_data="editclass_cancel")]
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.message.reply_text(msg, reply_markup=reply_markup)

    # ===== DELCLASS PICK DATE/PERIOD/SCHOOL/SLOT (flow mới) =====
    elif query.data.startswith("delclass_pick_date:"):
        date_key = query.data.replace("delclass_pick_date:", "")
        try:
            class_date = datetime.strptime(date_key, "%Y%m%d").date()
            context.user_data['delclass_pick_date'] = class_date

            keyboard = [
                [InlineKeyboardButton("🌅 Sáng", callback_data="delclass_pick_period:sang"),
                 InlineKeyboardButton("🌤️ Chiều", callback_data="delclass_pick_period:chieu")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(
                f"🕐 Chọn buổi ({class_date.strftime('%d/%m/%Y')}):",
                reply_markup=reply_markup
            )
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")

    elif query.data.startswith("delclass_pick_period:"):
        period_type = query.data.replace("delclass_pick_period:", "")
        context.user_data['delclass_pick_period'] = period_type
        session_label = "Sáng" if period_type == 'sang' else "Chiều"
        class_date = context.user_data.get('delclass_pick_date')

        try:
            conn = get_db_connection()
            cur = conn.cursor()
            ensure_schedule_schema(cur)
            # Lấy danh sách tiết kèm tên trường có lịch vào ngày đã chọn
            cur.execute("""
                SELECT DISTINCT sch.school_id, sc.name, sch.slot_number, ss.time_range
                FROM schedules sch
                JOIN schools sc ON sc.id = sch.school_id
                JOIN school_slots ss ON ss.school_id = sch.school_id AND ss.slot_number = sch.slot_number AND ss.session = %s
                WHERE sch.class_date = %s AND sch.session = %s
                ORDER BY sch.school_id, sch.slot_number;
            """, (session_label, class_date, session_label))
            slots_list = cur.fetchall()
            cur.close()
            conn.close()

            if not slots_list:
                await query.message.reply_text(f"❌ Không có lịch dạy nào vào ngày {class_date.strftime('%d/%m/%Y')} buổi {session_label}.")
                return

            keyboard = []
            for school_id, school_name, slot_num, time_range in slots_list:
                btn_text = f"{school_name} - {session_label} - Tiết {slot_num} ({format_time_range_for_display(time_range)})"
                keyboard.append([InlineKeyboardButton(btn_text, callback_data=f"delclass_pick_slot:{school_id}:{slot_num}")])
            
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"⏰ Chọn tiết cần xóa ({session_label}):", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")

    elif query.data.startswith("delclass_pick_slot:"):
        payload = query.data.replace("delclass_pick_slot:", "")
        try:
            school_id, slot_number = payload.split(":", 1)
            school_id = int(school_id)
            slot_number = int(slot_number)
        except Exception:
            await query.message.reply_text("❌ Dữ liệu không hợp lệ.")
            return
        
        class_date = context.user_data.get('delclass_pick_date')
        period_type = context.user_data.get('delclass_pick_period', '')
        session_label = "Sáng" if period_type == 'sang' else "Chiều"

        try:
            conn = get_db_connection()
            cur = conn.cursor()
            ensure_schedule_schema(cur)
            cur.execute("""
                SELECT sc.name, COALESCE(cl.name, '') as class_name,
                       COALESCE(subj.name, '') as subject_name, s.slot_number
                FROM schedules s
                LEFT JOIN schools sc ON s.school_id = sc.id
                LEFT JOIN classes cl ON s.class_id = cl.id
                LEFT JOIN subjects subj ON s.subject_id = subj.id
                WHERE s.school_id = %s AND s.slot_number = %s AND s.class_date = %s AND s.session = %s
            """, (school_id, slot_number, class_date, session_label))
            result = cur.fetchone()
            cur.close()
            conn.close()

            if not result:
                await query.message.reply_text(
                    f"❌ Không tìm thấy lịch dạy tại Tiết {slot_number} "
                    f"ngày {class_date.strftime('%d/%m/%Y')}."
                )
                return

            school_name, class_name, subject_name, slot_num = result
            display = f"{class_name} - {subject_name}" if class_name and subject_name else class_name or subject_name or "N/A"
            date_display = class_date.strftime('%d/%m/%Y')

            context.user_data['class_delete_key'] = (school_id, slot_number, class_date.strftime('%Y-%m-%d'))

            keyboard = [
                [InlineKeyboardButton("✅ Xác nhận xóa", callback_data="class_delete_confirm:yes")],
                [InlineKeyboardButton("❌ Hủy", callback_data="class_delete_confirm:no")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(
                f"⚠️ Xóa lịch dạy:\n"
                f"📍 {school_name} - Tiết {slot_num} - {date_display}\n"
                f"📖 {display}\n\n"
                f"Thao tác này không thể hoàn tác!",
                reply_markup=reply_markup
            )
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif action == "adduser":
        fake_update = type('obj', (object,), {
            'message': query.message,
            'effective_user': query.from_user
        })()
        await adduser(fake_update, context)
    
    elif action == "ping":
        fake_update = type('obj', (object,), {
            'message': query.message,
            'effective_user': query.from_user
        })()
        await ping(fake_update, context)

    elif action == "backupnow":
        fake_update = type('obj', (object,), {
            'message': query.message,
            'effective_user': query.from_user
        })()
        await backup_now(fake_update, context)
    
    elif action == "exportschedule":
        fake_update = type('obj', (object,), {
            'message': query.message,
            'effective_user': query.from_user
        })()
        await export_schedule_excel(fake_update, context)
    
    elif action == "exportschools":
        fake_update = type('obj', (object,), {
            'message': query.message,
            'effective_user': query.from_user
        })()
        await export_schools_excel(fake_update, context)
    
    elif action == "exportsessions":
        fake_update = type('obj', (object,), {
            'message': query.message,
            'effective_user': query.from_user
        })()
        await export_sessions_excel(fake_update, context)
    
    elif action == "logs":
        # Hiển thị toàn bộ log tin nhắn
        try:
            from datetime import timezone, timedelta as td
            
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("""
                SELECT m.id, m.user_id, u.username, m.content, m.created_at
                FROM messages m
                LEFT JOIN users u ON m.user_id = u.user_id
                ORDER BY m.created_at ASC
            """)
            logs = cur.fetchall()
            cur.close()
            conn.close()
            
            if not logs:
                await query.message.reply_text("📝 Chưa có log tin nhắn nào")
                return
            
            # Múi giờ Việt Nam (UTC+7)
            vn_tz = timezone(td(hours=7))
            
            msg = f"📝 Log tin nhắn ({len(logs)} tin nhắn):\n\n"
            for msg_id, uid, username, content, created_at in logs:
                username_display = username or f"ID:{uid}"
                if created_at:
                    # Chuyển sang múi giờ Việt Nam
                    if created_at.tzinfo is None:
                        created_at = created_at.replace(tzinfo=timezone.utc)
                    vn_time = created_at.astimezone(vn_tz)
                    time_str = vn_time.strftime('%d/%m %H:%M')
                else:
                    time_str = "N/A"
                if content and "FileID:" in content:
                    content_short = content.split("FileID:")[0].rstrip()
                else:
                    content_short = (content[:50] + '...') if content and len(content) > 50 else (content or "")
                msg += f"[{msg_id}] [{time_str}] {username_display}: {content_short}\n"
            
            # Chia nhỏ message nếu quá dài (Telegram giới hạn 4096 ký tự)
            if len(msg) > 4000:
                parts = [msg[i:i+4000] for i in range(0, len(msg), 4000)]
                for i, part in enumerate(parts):
                    # Chỉ thêm nút ở phần cuối cùng
                    if i == len(parts) - 1:
                        keyboard = [[InlineKeyboardButton("📤 Gửi lại tin nhắn", callback_data="resend_message")]]
                        reply_markup = InlineKeyboardMarkup(keyboard)
                        await query.message.reply_text(part, reply_markup=reply_markup)
                    else:
                        await query.message.reply_text(part)
            else:
                keyboard = [[InlineKeyboardButton("📤 Gửi lại tin nhắn", callback_data="resend_message")]]
                reply_markup = InlineKeyboardMarkup(keyboard)
                await query.message.reply_text(msg, reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif action == "resend_message":
        await query.answer()  # Tắt loading indicator
        await query.message.reply_text("🔢 Nhập id:")
        context.user_data['waiting_for_resend_message_id'] = True
        return
    
    # Nút quản lý user
    elif action == "user_add":
        print(f"DEBUG: user_add callback triggered for user {user_id}")
        await query.message.reply_text("📝 Nhập Telegram ID:")
        context.user_data['waiting_for_user_add_id'] = True
        print(f"DEBUG: set waiting_for_user_add_id to True, context.user_data = {context.user_data}")
        return
    
    elif action == "user_edit":
        # Hiển thị danh sách user để chọn
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT user_id, username, role FROM users ORDER BY user_id;")
            users_list = cur.fetchall()
            cur.close()
            conn.close()
            
            if not users_list:
                await query.message.reply_text("❌ Chưa có người dùng nào")
                return
            
            # Tạo nút cho từng user
            keyboard = []
            for uid, username, urole in users_list:
                role_display = "👤" if urole == 'a' else "👥"
                btn_text = f"{role_display} {username} (ID: {uid})"
                keyboard.append([InlineKeyboardButton(btn_text, callback_data=f"user_edit_select:{uid}")])
            
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text("📝 Chọn user để sửa:", reply_markup=reply_markup)
            return
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
            return
    
    elif action == "user_delete":
        # Hiển thị danh sách user để xóa
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT user_id, username, role FROM users ORDER BY user_id;")
            users_list = cur.fetchall()
            cur.close()
            conn.close()
            
            if not users_list:
                await query.message.reply_text("❌ Chưa có người dùng nào")
                return
            
            # Tạo nút cho từng user
            keyboard = []
            for uid, username, urole in users_list:
                role_display = "👤" if urole == 'a' else "👥"
                btn_text = f"{role_display} {username} (ID: {uid})"
                keyboard.append([InlineKeyboardButton(btn_text, callback_data=f"user_delete_select:{uid}")])
            
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text("✂️ Chọn user để xóa:", reply_markup=reply_markup)
            return
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
            return
    
    # Callback xử lý chọn user để sửa
    elif query.data.startswith("user_edit_select:"):
        edit_user_id = int(query.data.replace("user_edit_select:", ""))
        context.user_data['user_edit_id'] = edit_user_id
        
        # Lấy thông tin user hiện tại
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT username, role FROM users WHERE user_id = %s;", (edit_user_id,))
            user = cur.fetchone()
            cur.close()
            conn.close()
            
            if not user:
                await query.message.reply_text(f"❌ Không tìm thấy user ID {edit_user_id}")
                return
            
            current_name, current_role = user
            role_display = "Admin (a)" if current_role == 'a' else "Staff (c)"
            
            # Hiển thị nút chọn role luôn sử dụng callback user_edit_change_role
            keyboard = [
                [InlineKeyboardButton("👤 Admin (a)", callback_data="user_edit_change_role:a")],
                [InlineKeyboardButton("👥 Staff (c)", callback_data="user_edit_change_role:c")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"📝 Người dùng: {current_name} (ID: {edit_user_id})\n🎯 Chọn role:", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # Callback xử lý chọn user để xóa
    elif query.data.startswith("user_delete_select:"):
        delete_user_id = int(query.data.replace("user_delete_select:", ""))
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT username FROM users WHERE user_id = %s;", (delete_user_id,))
            user = cur.fetchone()
            cur.close()
            conn.close()
            
            if not user:
                await query.message.reply_text(f"❌ Không tìm thấy người dùng ID {delete_user_id}")
                return
            
            username = user[0]
            context.user_data['user_delete_id'] = delete_user_id
            
            keyboard = [
                [InlineKeyboardButton("✅ Xác nhận xóa", callback_data="user_delete_confirm:yes")],
                [InlineKeyboardButton("❌ Hủy", callback_data="user_delete_confirm:no")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"⚠️ Xóa người dùng '{username}' (ID: {delete_user_id})?\n\nThao tác này không thể hoàn tác!", 
                                         reply_markup=reply_markup)
        except Exception as e:
            await query.edit_message_text(text=f"❌ Lỗi: {e}")
    
    # Callback xử lý chọn role khi thêm user
    elif query.data.startswith("user_add_role:"):
        role = query.data.replace("user_add_role:", "")
        new_user_id = context.user_data.get('user_add_id')
        new_username = context.user_data.get('user_add_name')
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("INSERT INTO users (user_id, username, role) VALUES (%s, %s, %s);",
                       (new_user_id, new_username, role))
            conn.commit()
            cur.close()
            conn.close()
            
            role_display = "Admin" if role == 'a' else "Staff"
            await query.message.reply_text(f"✅ Đã thêm người dùng:\nID: {new_user_id}\nName: {new_username}\nRole: {role_display}")
            context.user_data['waiting_for_user_add_name'] = False
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # Callback xử lý chọn role khi sửa user (thay role ngay lập tức)
    elif query.data.startswith("user_edit_change_role:"):
        new_role = query.data.replace("user_edit_change_role:", "")
        edit_user_id = context.user_data.get('user_edit_id')
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("UPDATE users SET role=%s WHERE user_id=%s;",
                       (new_role, edit_user_id))
            conn.commit()
            
            # Lấy lại username để hiển thị
            cur.execute("SELECT username FROM users WHERE user_id=%s;", (edit_user_id,))
            user = cur.fetchone()
            cur.close()
            conn.close()
            
            if not user:
                await query.message.reply_text(f"❌ Không tìm thấy user")
                return
            
            username = user[0]
            role_display = "Admin" if new_role == 'a' else "Staff"
            await query.message.reply_text(f"✅ Đã cập nhật người dùng:\nID: {edit_user_id}\nUsername: {username}\nRole: {role_display}")
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # Callback xử lý chọn role cũ (giữ để backward compatible nếu có code cũ)
    elif query.data.startswith("user_edit_role:"):
        new_role = query.data.replace("user_edit_role:", "")
        edit_user_id = context.user_data.get('user_edit_id')
        new_username = context.user_data.get('user_edit_name')
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("UPDATE users SET username=%s, role=%s WHERE user_id=%s;",
                       (new_username, new_role, edit_user_id))
            conn.commit()
            cur.close()
            conn.close()
            
            role_display = "Admin" if new_role == 'a' else "Staff"
            await query.edit_message_text(text=f"✅ Đã cập nhật user:\nID: {edit_user_id}\nName: {new_username}\nRole: {role_display}")
            context.user_data['waiting_for_user_edit_name'] = False
        except Exception as e:
            await query.edit_message_text(text=f"❌ Lỗi: {e}")
    
    # Callback xử lý xác nhận xóa user
    elif query.data.startswith("user_delete_confirm:"):
        confirm = query.data.replace("user_delete_confirm:", "")
        delete_user_id = context.user_data.get('user_delete_id')
        
        if confirm == "no":
            await query.message.reply_text("❌ Hủy xóa người dùng")
        else:
            try:
                conn = get_db_connection()
                cur = conn.cursor()
                cur.execute("DELETE FROM users WHERE user_id = %s;", (delete_user_id,))
                conn.commit()
                cur.close()
                conn.close()
                
                await query.message.reply_text(f"✅ Đã xóa người dùng ID {delete_user_id}")
            except Exception as e:
                await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # ===== SCHOOL CALLBACKS =====
    # Callback xử lý chọn trường để sửa
    elif query.data.startswith("school_edit_select:"):
        try:
            school_id = int(query.data.replace("school_edit_select:", ""))
            context.user_data['school_edit_id'] = school_id

            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT name, province, COALESCE(color, '#000000') FROM schools WHERE id = %s;", (school_id,))
            school = cur.fetchone()
            cur.close()
            conn.close()

            if not school:
                await context.bot.send_message(chat_id=query.message.chat_id, text=f"❌ Không tìm thấy trường ID {school_id}")
                return

            sname, province, color = school
            emoji = next((e for e, c in COLOR_PALETTE.items() if c == color), '⬛')

            keyboard = [
                [InlineKeyboardButton("✏️ Sửa Tên Trường", callback_data=f"school_edit_name:{school_id}"),
                 InlineKeyboardButton("🌍 Sửa Tỉnh/TP", callback_data=f"school_edit_province:{school_id}")],
                [InlineKeyboardButton("🎨 Sửa Màu", callback_data=f"school_edit_color:{school_id}")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"🏫 Trường: {sname}\n🌍 Tỉnh/TP: {province}\n🎨 Màu: {emoji} {color}",
                reply_markup=reply_markup
            )
        except Exception as e:
            import traceback
            traceback.print_exc()
            await context.bot.send_message(chat_id=query.message.chat_id, text=f"❌ Lỗi: {e}")
    
    elif query.data.startswith("school_edit_name:"):
        school_id = int(query.data.replace("school_edit_name:", ""))
        context.user_data['school_edit_id'] = school_id
        context.user_data['school_edit_field'] = 'name'
        context.user_data['waiting_for_school_edit_field'] = True
        await query.message.reply_text("✏️ Nhập tên trường mới:")

    elif query.data.startswith("school_edit_province:"):
        school_id = int(query.data.replace("school_edit_province:", ""))
        context.user_data['school_edit_id'] = school_id
        context.user_data['school_edit_field'] = 'province'
        context.user_data['waiting_for_school_edit_field'] = True
        await query.message.reply_text("🌍 Nhập Tỉnh/TP mới:")

    elif query.data.startswith("school_edit_color:"):
        school_id = int(query.data.replace("school_edit_color:", ""))
        context.user_data['school_edit_id'] = school_id
        context.user_data['school_edit_field'] = 'color'
        await query.message.reply_text("🎨 Chọn màu mới:", reply_markup=get_color_keyboard())
    
    # Callback xử lý chọn trường để xóa
    elif query.data.startswith("school_delete_select:"):
        school_id = int(query.data.replace("school_delete_select:", ""))
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT name FROM schools WHERE id = %s;", (school_id,))
            school = cur.fetchone()
            cur.close()
            conn.close()
            
            if not school:
                await query.message.reply_text(f"❌ Không tìm thấy trường ID {school_id}")
                return
            
            school_name = school[0]
            context.user_data['school_delete_id'] = school_id
            
            keyboard = [
                [InlineKeyboardButton("✅ Xác nhận xóa", callback_data="school_delete_confirm:yes")],
                [InlineKeyboardButton("❌ Hủy", callback_data="school_delete_confirm:no")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"⚠️ Xóa trường '{school_name}' (ID: {school_id})?\n\nThao tác này không thể hoàn tác!", 
                                         reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # Callback xử lý xác nhận xóa trường
    elif query.data.startswith("school_delete_confirm:"):
        confirm = query.data.replace("school_delete_confirm:", "")
        school_id = context.user_data.get('school_delete_id')
        
        if confirm == "no":
            await query.message.reply_text("❌ Hủy xóa trường")
        else:
            try:
                conn = get_db_connection()
                cur = conn.cursor()
                cur.execute("DELETE FROM schools WHERE id = %s;", (school_id,))
                conn.commit()
                cur.close()
                conn.close()
                invalidate_schedule_cache()
                await schedule_delayed_backup(context, "Xóa trường")
                
                await query.message.reply_text(f"✅ Đã xóa trường ID {school_id}")
            except Exception as e:
                await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # ===== SESSION CALLBACKS =====
    # Callback xử lý chọn khung giờ để sửa
    elif query.data.startswith("session_edit_select:"):
        session_id = int(query.data.replace("session_edit_select:", ""))
        context.user_data['session_edit_id'] = session_id
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT session_name, start_time, end_time FROM sessions WHERE id = %s;", (session_id,))
            session = cur.fetchone()
            cur.close()
            conn.close()
            
            if not session:
                await query.message.reply_text(f"❌ Không tìm thấy khung giờ ID {session_id}")
                return
            
            sname, start, end = session
            await query.message.reply_text(f"📝 Khung giờ: {sname}\nID: {session_id}\nThời gian: {start}-{end}\n\n💡 Nhập thông tin mới theo format:\nTên khung giờ | Thời gian bắt đầu | Thời gian kết thúc\n\nVí dụ: Tiết 1 | 07:00 | 07:50")
            context.user_data['waiting_for_editsession'] = True
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # Callback xử lý chọn khung giờ để xóa
    elif query.data.startswith("session_delete_select:"):
        session_id = int(query.data.replace("session_delete_select:", ""))
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT session_name FROM sessions WHERE id = %s;", (session_id,))
            session = cur.fetchone()
            cur.close()
            conn.close()
            
            if not session:
                await query.message.reply_text(f"❌ Không tìm thấy khung giờ ID {session_id}")
                return
            
            session_name = session[0]
            context.user_data['session_delete_id'] = session_id
            
            keyboard = [
                [InlineKeyboardButton("✅ Xác nhận xóa", callback_data="session_delete_confirm:yes")],
                [InlineKeyboardButton("❌ Hủy", callback_data="session_delete_confirm:no")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"⚠️ Xóa khung giờ '{session_name}' (ID: {session_id})?\n\nThao tác này không thể hoàn tác!", 
                                         reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # Callback xử lý xác nhận xóa khung giờ
    elif query.data.startswith("session_delete_confirm:"):
        confirm = query.data.replace("session_delete_confirm:", "")
        session_id = context.user_data.get('session_delete_id')
        
        if confirm == "no":
            await query.message.reply_text("❌ Hủy xóa khung giờ")
        else:
            try:
                conn = get_db_connection()
                cur = conn.cursor()
                cur.execute("DELETE FROM sessions WHERE id = %s;", (session_id,))
                conn.commit()
                cur.close()
                conn.close()
                
                context.user_data.pop('session_delete_id', None)
                await query.message.reply_text(f"✅ Đã xóa khung giờ ID {session_id}")
            except Exception as e:
                await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # ===== SCHOOL SLOTS EDIT/DELETE (from school_slots table) =====
    elif query.data.startswith("slot_edit_select:"):
        slot_id = int(query.data.replace("slot_edit_select:", ""))
        context.user_data['slot_edit_id'] = slot_id
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("""
                SELECT ss.school_id, s.name, ss.session, ss.slot_number, ss.time_range
                FROM school_slots ss
                LEFT JOIN schools s ON ss.school_id = s.id
                WHERE ss.id = %s;
            """, (slot_id,))
            slot = cur.fetchone()
            cur.close()
            conn.close()
            
            if not slot:
                await query.message.reply_text(f"❌ Không tìm thấy khung giờ ID {slot_id}")
                return
            
            school_id, sname, session, slot_num, time_range = slot
            msg = f"📝 Khung giờ: {sname} - {session} Tiết {slot_num}\n"
            msg += f"Thời gian: {format_time_range_for_display(time_range)}\n\n"
            msg += "💡 Nhập thông tin mới theo format:\nThời gian bắt đầu | Thời gian kết thúc\n\n"
            msg += "Ví dụ: 07:00 | 07:50"
            await query.message.reply_text(msg)
            context.user_data['waiting_for_slot_time_edit'] = True
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif query.data.startswith("editsession_slot:"):
        slot_id = int(query.data.replace("editsession_slot:", ""))
        context.user_data['slot_edit_id'] = slot_id
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("""
                SELECT ss.school_id, s.name, ss.session, ss.slot_number, ss.time_range
                FROM school_slots ss
                LEFT JOIN schools s ON ss.school_id = s.id
                WHERE ss.id = %s;
            """, (slot_id,))
            slot = cur.fetchone()
            cur.close()
            conn.close()
            
            if not slot:
                await query.message.reply_text(f"❌ Không tìm thấy khung giờ ID {slot_id}")
                return
            
            school_id, sname, session, slot_num, time_range = slot
            msg = f"📝 Khung giờ: {sname} - {session} Tiết {slot_num}\n"
            msg += f"Thời gian: {format_time_range_for_display(time_range)}\n\n"
            msg += "💡 Nhập thông tin mới theo format:\nThời gian bắt đầu | Thời gian kết thúc\n\n"
            msg += "Ví dụ: 07:00 | 07:50"
            await query.message.reply_text(msg)
            context.user_data['waiting_for_slot_time_edit'] = True
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif query.data.startswith("slot_delete_select:"):
        slot_id = int(query.data.replace("slot_delete_select:", ""))
        context.user_data['slot_delete_id'] = slot_id
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("""
                SELECT s.name, ss.session, ss.slot_number, ss.time_range
                FROM school_slots ss
                LEFT JOIN schools s ON ss.school_id = s.id
                WHERE ss.id = %s;
            """, (slot_id,))
            slot = cur.fetchone()
            cur.close()
            conn.close()
            
            if not slot:
                await query.message.reply_text(f"❌ Không tìm thấy khung giờ ID {slot_id}")
                return
            
            sname, session, slot_num, time_range = slot
            msg = f"⚠️ Xóa khung giờ:\n{sname} - {session} Tiết {slot_num} ({format_time_range_for_display(time_range)})?\n\n"
            msg += "Thao tác này không thể hoàn tác!"
            
            keyboard = [
                [InlineKeyboardButton("✅ Xác nhận xóa", callback_data="slot_delete_confirm:yes")],
                [InlineKeyboardButton("❌ Hủy", callback_data="slot_delete_confirm:no")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(msg, reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif query.data.startswith("slot_delete_confirm:"):
        confirm = query.data.replace("slot_delete_confirm:", "")
        slot_id = context.user_data.get('slot_delete_id')
        
        if confirm == "no":
            await query.message.reply_text("❌ Hủy xóa khung giờ")
        else:
            try:
                conn = get_db_connection()
                cur = conn.cursor()
                cur.execute("DELETE FROM school_slots WHERE id = %s;", (slot_id,))
                conn.commit()
                cur.close()
                conn.close()
                invalidate_schedule_cache()
                await schedule_delayed_backup(context, "Xóa khung giờ")
                
                context.user_data.pop('slot_delete_id', None)
                await query.message.reply_text(f"✅ Đã xóa khung giờ")
            except Exception as e:
                await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # ===== ADDCLASS FLOW: Date Selection =====
    elif query.data.startswith("addclass_date:"):
        date_key = query.data.replace("addclass_date:", "")
        # Parse date từ YYYYMMDD format
        try:
            class_date = datetime.strptime(date_key, "%Y%m%d").date()
            context.user_data['addclass_date'] = class_date

            keyboard = [
                [InlineKeyboardButton("🌅 Sáng", callback_data="addclass_period_type:sang"),
                 InlineKeyboardButton("🌤️ Chiều", callback_data="addclass_period_type:chieu")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            date_display = class_date.strftime('%d/%m/%Y')
            await query.message.reply_text(f"🕐 Chọn buổi ({date_display}):", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")

    # ===== ADDCLASS FLOW: Session Selection =====
    elif query.data.startswith("addclass_period_type:"):
        period_type = query.data.replace("addclass_period_type:", "")
        context.user_data['addclass_period_type'] = period_type
        session_label = "Sáng" if period_type == 'sang' else "Chiều"

        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("""
                SELECT DISTINCT s.id, s.name
                FROM schools s
                JOIN school_slots ss ON ss.school_id = s.id
                WHERE ss.session = %s
                ORDER BY s.id;
            """, (session_label,))
            schools_list = cur.fetchall()
            cur.close()
            conn.close()

            if not schools_list:
                await query.message.reply_text(f"❌ Chưa có trường nào có khung giờ buổi {session_label}.")
                return

            keyboard = []
            for school_id, school_name in schools_list:
                keyboard.append([InlineKeyboardButton(f"{school_id}. {school_name}", callback_data=f"addclass_school:{school_id}")])

            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"🏫 Chọn trường (buổi {session_label}):", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # ===== ADDCLASS FLOW: School Selection =====
    elif query.data.startswith("addclass_school:"):
        school_id = int(query.data.replace("addclass_school:", ""))
        context.user_data['addclass_school_id'] = school_id
        period_type = context.user_data.get('addclass_period_type')
        if period_type not in ('sang', 'chieu'):
            await query.message.reply_text("❌ Lỗi: Chưa chọn buổi. Vui lòng chọn lại từ đầu.")
            return
        session_label = "Sáng" if period_type == 'sang' else "Chiều"
        
        # Lấy tên trường
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT name FROM schools WHERE id = %s;", (school_id,))
            result = cur.fetchone()
            
            school_name = result[0] if result else "N/A"
            
            # Hiển thị danh sách tiết từ school_slots
            cur.execute("""
                SELECT slot_number, time_range 
                FROM school_slots 
                WHERE school_id = %s AND session = %s
                ORDER BY slot_number
            """, (school_id, session_label))
            slots_list = cur.fetchall()
            cur.close()
            conn.close()
            
            if not slots_list:
                await query.message.reply_text(f"❌ Trường này chưa có khung giờ buổi {session_label}. Hãy thêm khung giờ trước.")
                return
            
            keyboard = []
            for slot_num, time_range in slots_list:
                btn_text = f"{session_label} - Tiết {slot_num} ({format_time_range_for_display(time_range)})"
                keyboard.append([InlineKeyboardButton(btn_text, callback_data=f"addclass_period:{slot_num}")])
            
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"⏰ Chọn tiết ({school_name} - {session_label}):", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # ===== ADDCLASS FLOW: Period Selection =====
    elif query.data.startswith("addclass_period:"):
        slot_number = int(query.data.replace("addclass_period:", ""))
        context.user_data['addclass_slot_number'] = slot_number

        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT id, name FROM subjects ORDER BY name")
            subjects_list = cur.fetchall()
            cur.close()
            conn.close()

            if not subjects_list:
                await query.message.reply_text("❌ Chưa có môn học nào. Vui lòng thêm môn học trước.")
                return

            keyboard = []
            for subj_id, subj_name in subjects_list:
                keyboard.append([InlineKeyboardButton(subj_name, callback_data=f"addclass_subject:{subj_id}")])

            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"📖 Chọn môn học (Tiết {slot_number}):", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # ===== ADDCLASS FLOW: Class Selection =====
    elif query.data.startswith("addclass_class:"):
        class_id = int(query.data.replace("addclass_class:", ""))
        context.user_data['addclass_class_id'] = class_id
        
        # Hiển thị danh sách môn học để chọn
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("SELECT id, name FROM subjects ORDER BY name")
        subjects_list = cur.fetchall()
        cur.close()
        conn.close()
        
        if not subjects_list:
            await query.message.reply_text("❌ Chưa có môn học nào. Vui lòng thêm môn học trước.")
            return
        
        # Tạo keyboard chọn môn
        keyboard = []
        for subj_id, subj_name in subjects_list:
            keyboard.append([InlineKeyboardButton(subj_name, callback_data=f"addclass_subject:{subj_id}")])
        
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.message.reply_text("📚 Chọn môn học:", reply_markup=reply_markup)
    
    # ===== ADDCLASS FLOW: Subject Selection =====
    elif query.data.startswith("addclass_subject:"):
        subject_id = int(query.data.replace("addclass_subject:", ""))
        context.user_data['addclass_subject_id'] = subject_id

        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT name FROM subjects WHERE id = %s", (subject_id,))
            subject_result = cur.fetchone()
            cur.close()
            conn.close()

            if not subject_result:
                await query.message.reply_text("❌ Môn học không hợp lệ. Vui lòng chọn lại.")
                return

            subject_name = subject_result[0]
            context.user_data['waiting_for_addclass_subject'] = True
            await query.message.reply_text(
                f"✍️ Môn đã chọn: {subject_name}\n"
                f"Nhập tên lớp (text) để lưu lịch dạy:"
            )
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # ===== SESSION PERIOD SELECTION =====
    elif query.data.startswith("session_choose_period:"):
        period_type = query.data.replace("session_choose_period:", "")
        context.user_data['session_period_type'] = period_type
        context.user_data['session_periods_selected'] = []
        
        # Hiển thị keyboard chọn tiết với highlight (sử dụng emoji hoặc kiểu nút)
        await _show_period_selection_keyboard(query, context)
    
    elif query.data.startswith("session_select_period:"):
        period = query.data.replace("session_select_period:", "")
        # Chỉ cho phép chọn 1 tiết
        context.user_data['session_periods_selected'] = [period]
        await query.answer(f"✅ Đã chọn tiết {period}", show_alert=False)

        # Hiển thị lại để người dùng thấy tiết đã chọn
        await _update_period_selection_keyboard(query, context)

        # Tự động đi tiếp ngay sau khi chọn 1 tiết
        school_id = context.user_data.get('session_school_id')
        if school_id:
            await query.message.reply_text("⏰ Nhập giờ theo format:\nGiờ bắt đầu - Giờ kết thúc\n\nVí dụ: 07:00 - 07:50")
            context.user_data['waiting_for_session_time'] = True
            return

        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT id, name FROM schools ORDER BY id;")
            schools_list = cur.fetchall()
            cur.close()
            conn.close()
            
            if not schools_list:
                await query.message.reply_text("❌ Chưa có trường nào trong hệ thống")
                return
            
            keyboard = []
            for school_id, school_name in schools_list:
                keyboard.append([InlineKeyboardButton(f"{school_id}. {school_name}", callback_data=f"session_select_school:{school_id}")])
            
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"🏫 Đã chọn: Tiết {period}\n\n📍 Chọn trường để áp dụng khung giờ:", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif query.data == "session_period_done":
        # Giữ để tương thích callback cũ
        periods = context.user_data.get('session_periods_selected', [])
        if not periods:
            await query.answer("❌ Phải chọn ít nhất 1 tiết!", show_alert=True)
            return
        
        # Verificar se já foi selecionada escola (novo fluxo: escola -> buổi -> tiết -> giờ)
        school_id = context.user_data.get('session_school_id')
        if school_id:
            # Já foi escolhida a escola, pule direto para pedir o horário
            await query.message.reply_text("⏰ Nhập giờ theo format:\nGiờ bắt đầu - Giờ kết thúc\n\nVí dụ: 07:00 - 07:50")
            context.user_data['waiting_for_session_time'] = True
            return
        
        # Fluxo antigo: mostrar danh sách trường để chọn
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT id, name FROM schools ORDER BY id;")
            schools_list = cur.fetchall()
            cur.close()
            conn.close()
            
            if not schools_list:
                await query.message.reply_text("❌ Chưa có trường nào trong hệ thống")
                return
            
            keyboard = []
            for school_id, school_name in schools_list:
                keyboard.append([InlineKeyboardButton(f"{school_id}. {school_name}", callback_data=f"session_select_school:{school_id}")])
            
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"🏫 Đã chọn: Tiết {', '.join(sorted(periods))}\n\n📍 Chọn trường để áp dụng khung giờ:", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif query.data.startswith("session_select_school:"):
        school_id = int(query.data.replace("session_select_school:", ""))
        context.user_data['session_school_id'] = school_id
        
        await query.message.reply_text("⏰ Nhập giờ theo format:\nGiờ bắt đầu - Giờ kết thúc\n\nVí dụ: 07:00 - 07:50")
        context.user_data['waiting_for_session_time'] = True

    # ===== EDITCLASS FLOW: Date Selection (chọn ngày mới) =====
    elif query.data.startswith("editclass_date:"):
        date_key = query.data.replace("editclass_date:", "")
        try:
            class_date = datetime.strptime(date_key, "%Y%m%d").date()
            context.user_data['editclass_date'] = class_date

            keyboard = [
                [InlineKeyboardButton("🌅 Sáng", callback_data="editclass_period_type:sang"),
                 InlineKeyboardButton("🌤️ Chiều", callback_data="editclass_period_type:chieu")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            date_display = class_date.strftime('%d/%m/%Y')
            await query.message.reply_text(f"🕐 Chọn buổi ({date_display}):", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")

    # ===== EDITCLASS FLOW: Session Selection =====
    elif query.data.startswith("editclass_period_type:"):
        period_type = query.data.replace("editclass_period_type:", "")
        context.user_data['editclass_period_type'] = period_type
        session_label = "Sáng" if period_type == 'sang' else "Chiều"

        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("""
                SELECT DISTINCT s.id, s.name
                FROM schools s
                JOIN school_slots ss ON ss.school_id = s.id
                WHERE ss.session = %s
                ORDER BY s.id;
            """, (session_label,))
            schools_list = cur.fetchall()
            cur.close()
            conn.close()

            if not schools_list:
                await query.message.reply_text(f"❌ Chưa có trường nào có khung giờ buổi {session_label}.")
                return

            keyboard = []
            for school_id, school_name in schools_list:
                keyboard.append([InlineKeyboardButton(f"{school_id}. {school_name}", callback_data=f"editclass_school:{school_id}")])

            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"🏫 Chọn trường (buổi {session_label}):", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # ===== EDITCLASS FLOW: School Selection =====
    elif query.data.startswith("editclass_school:"):
        school_id = int(query.data.replace("editclass_school:", ""))
        context.user_data['editclass_school_id'] = school_id
        period_type = context.user_data.get('editclass_period_type')
        if period_type not in ('sang', 'chieu'):
            await query.message.reply_text("❌ Lỗi: Chưa chọn buổi. Vui lòng chọn lại từ đầu.")
            return
        session_label = "Sáng" if period_type == 'sang' else "Chiều"
        
        # Lấy tên trường
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT name FROM schools WHERE id = %s;", (school_id,))
            result = cur.fetchone()
            
            school_name = result[0] if result else "N/A"
            
            # Hiển thị danh sách tiết từ school_slots
            cur.execute("""
                SELECT slot_number, time_range 
                FROM school_slots 
                WHERE school_id = %s AND session = %s
                ORDER BY slot_number
            """, (school_id, session_label))
            slots_list = cur.fetchall()
            cur.close()
            conn.close()
            
            if not slots_list:
                await query.message.reply_text(f"❌ Trường này chưa có khung giờ buổi {session_label}. Hãy thêm khung giờ trước.")
                return
            
            keyboard = []
            for slot_num, time_range in slots_list:
                btn_text = f"{session_label} - Tiết {slot_num} ({format_time_range_for_display(time_range)})"
                keyboard.append([InlineKeyboardButton(btn_text, callback_data=f"editclass_period:{slot_num}")])
            
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"⏰ Chọn tiết ({school_name} - {session_label}):", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # ===== EDITCLASS FLOW: Period Selection =====
    elif query.data.startswith("editclass_period:"):
        slot_number = int(query.data.replace("editclass_period:", ""))
        context.user_data['editclass_slot_number'] = slot_number
        class_date = context.user_data.get('editclass_date')
        school_id = context.user_data.get('editclass_school_id')

        try:
            conn = get_db_connection()
            cur = conn.cursor()
            ensure_schedule_schema(cur)
            # Chỉ lấy môn học của lịch có ngày/trường/tiết được chọn
            cur.execute("""
                SELECT DISTINCT subj.id, subj.name FROM subjects subj
                WHERE subj.id IN (
                    SELECT sch.subject_id FROM schedules sch
                    WHERE sch.school_id = %s AND sch.slot_number = %s AND sch.class_date = %s
                    AND sch.subject_id IS NOT NULL
                )
                ORDER BY subj.name
            """, (school_id, slot_number, class_date))
            subjects_list = cur.fetchall()
            cur.close()
            conn.close()

            if not subjects_list:
                await query.message.reply_text("❌ Không có môn học nào được dạy ở tiết này.")
                return

            keyboard = []
            for subj_id, subj_name in subjects_list:
                keyboard.append([InlineKeyboardButton(subj_name, callback_data=f"editclass_subject:{subj_id}")])

            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"📖 Chọn môn học (Tiết {slot_number}):", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # ===== EDITCLASS FLOW: Subject Selection and Get Class Input =====
    elif query.data.startswith("editclass_subject:"):
        subject_id = int(query.data.replace("editclass_subject:", ""))
        context.user_data['editclass_subject_id'] = subject_id
        context.user_data['waiting_for_editclass_subject'] = True
        
        # Hiển thị tên lớp hiện tại nếu có
        class_date = context.user_data.get('editclass_date')
        school_id = context.user_data.get('editclass_school_id')
        slot_number = context.user_data.get('editclass_slot_number')
        
        if class_date and school_id and slot_number:
            try:
                conn = get_db_connection()
                cur = conn.cursor()
                cur.execute("""
                    SELECT COALESCE(cl.name, '') as class_name
                    FROM schedules s
                    LEFT JOIN classes cl ON s.class_id = cl.id
                    WHERE s.school_id = %s AND s.slot_number = %s AND s.class_date = %s
                """, (school_id, slot_number, class_date))
                result = cur.fetchone()
                cur.close()
                conn.close()
                
                current_class = result[0] if result else ""
                if current_class:
                    msg = f"🎓 Nhập tên lớp mới (lớp hiện tại: {current_class}):"
                else:
                    msg = "🎓 Nhập tên lớp:"
            except Exception:
                msg = "🎓 Nhập tên lớp:"
        else:
            msg = "🎓 Nhập tên lớp:"
        
        await query.message.reply_text(msg)
    
    # Callback xử lý chọn lịch dạy để xóa
    elif query.data.startswith("class_delete_select:"):
        payload = query.data.replace("class_delete_select:", "")
        try:
            school_id_str, slot_num_str, date_key = payload.split(":", 2)
            selected_school_id = int(school_id_str)
            selected_slot_num = int(slot_num_str)
            # Xử lý case date_key = "00000000" (NULL date)
            if date_key == "00000000":
                selected_date = None
            else:
                selected_date = datetime.strptime(date_key, "%Y%m%d").date()
        except Exception:
            await query.message.reply_text("❌ Dữ liệu lịch dạy không hợp lệ. Vui lòng mở lại mục Lịch dạy.")
            return
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("""
                SELECT s.class_id, c.name as class_name, sc.name as school_name, s.class_date, s.slot_number
                FROM schedules s
                LEFT JOIN schools sc ON s.school_id = sc.id
                LEFT JOIN classes c ON s.class_id = c.id
                WHERE s.school_id = %s AND s.slot_number = %s AND s.class_date IS NOT DISTINCT FROM %s;
            """, (selected_school_id, selected_slot_num, selected_date))
            cls = cur.fetchone()
            cur.close()
            conn.close()
            
            if not cls:
                await query.message.reply_text("❌ Không tìm thấy lịch dạy đã chọn")
                return
            
            class_id, class_name, school_name, class_date, slot_num = cls
            if class_date:
                day_of_week = class_date.weekday() + 2
                if day_of_week > 7:
                    day_of_week = "CN"
                date_display = f"Thứ {day_of_week} - {class_date.strftime('%d/%m/%Y')}"
            else:
                date_display = "?"
            context.user_data['class_delete_key'] = (selected_school_id, selected_slot_num, selected_date.strftime('%Y-%m-%d') if selected_date else None)
            
            keyboard = [
                [InlineKeyboardButton("✅ Xác nhận xóa", callback_data="class_delete_confirm:yes")],
                [InlineKeyboardButton("❌ Hủy", callback_data="class_delete_confirm:no")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"⚠️ Xóa lịch dạy '{school_name} - Tiết {slot_num} - {date_display} - {class_name}'?\n\nThao tác này không thể hoàn tác!", 
                                         reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    # Callback xử lý xác nhận xóa lịch dạy
    elif query.data.startswith("class_delete_confirm:"):
        confirm = query.data.replace("class_delete_confirm:", "")
        class_key = context.user_data.get('class_delete_key')
        
        if confirm == "no":
            await query.message.reply_text("❌ Hủy xóa lịch dạy")
        else:
            try:
                if not class_key:
                    await query.message.reply_text("❌ Không tìm thấy lịch dạy đã chọn")
                    return
                school_id, slot_num, class_date_str = class_key
                class_date = datetime.strptime(class_date_str, "%Y-%m-%d").date()
                
                period_type = context.user_data.get('delclass_pick_period', '')
                session_label = "Sáng" if period_type == 'sang' else "Chiều"

                conn = get_db_connection()
                cur = conn.cursor()
                ensure_schedule_schema(cur)
                cur.execute(
                    "DELETE FROM schedules WHERE school_id = %s AND slot_number = %s AND class_date = %s AND session = %s;",
                    (school_id, slot_num, class_date, session_label)
                )
                conn.commit()
                cur.close()
                conn.close()
                invalidate_schedule_cache()
                await schedule_delayed_backup(context, "Xóa lịch dạy")
                await query.message.reply_text("✅ Đã xóa lịch dạy")
            except Exception as e:
                await query.message.reply_text(f"❌ Lỗi: {e}")
        
        context.user_data.pop('class_delete_key', None)
    
    # ===== SUBJECT DELETE HANDLER =====
    elif query.data.startswith("subject_edit_select:"):
        subject_id = int(query.data.replace("subject_edit_select:", ""))
        
        # Lấy tên môn hiện tại
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("SELECT name FROM subjects WHERE id = %s", (subject_id,))
        result = cur.fetchone()
        cur.close()
        conn.close()
        
        if not result:
            await query.message.reply_text("❌ Môn học không tồn tại")
            return
        
        subject_name = result[0]
        context.user_data['subject_edit_id'] = subject_id
        context.user_data['waiting_for_editsubject'] = True
        await query.message.reply_text("📝 Nhập tên môn mới:")
    
    elif query.data.startswith("subject_delete_select:"):
        subject_id = int(query.data.replace("subject_delete_select:", ""))
        
        # Lấy tên môn để hiển thị xác nhận
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("SELECT name FROM subjects WHERE id = %s", (subject_id,))
        result = cur.fetchone()
        cur.close()
        conn.close()
        
        if not result:
            await query.message.reply_text("❌ Môn học không tồn tại")
            return
        
        subject_name = result[0]
        context.user_data['subject_delete_id'] = subject_id
        
        keyboard = [
            [InlineKeyboardButton("✅ Có", callback_data="subject_delete_confirm:yes"),
             InlineKeyboardButton("❌ Không", callback_data="subject_delete_confirm:no")]
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.message.reply_text(f"⚠️ Xác nhận xóa môn '{subject_name}'?", reply_markup=reply_markup)
    
    elif query.data.startswith("subject_delete_confirm:"):
        confirm = query.data.replace("subject_delete_confirm:", "")
        subject_id = context.user_data.get('subject_delete_id')
        
        if confirm == "no":
            await query.message.reply_text("❌ Hủy xóa môn học")
        else:
            try:
                conn = get_db_connection()
                cur = conn.cursor()
                cur.execute("DELETE FROM subjects WHERE id = %s", (subject_id,))
                conn.commit()
                cur.close()
                conn.close()
                invalidate_schedule_cache()
                await schedule_delayed_backup(context, "Xóa môn học")
                await query.message.reply_text("✅ Đã xóa môn học")
            except Exception as e:
                await query.message.reply_text(f"❌ Lỗi: {e}")
        
        context.user_data.pop('subject_delete_id', None)

    # ===== ADDSESSION CONTINUE/DONE HANDLERS =====
    elif query.data == "session_continue":
        period_type = context.user_data.get('session_period_type')
        school_id = context.user_data.get('session_school_id')

        if not period_type or not school_id:
            await query.message.reply_text("❌ Không tìm thấy phiên thêm giờ đang mở. Vui lòng thêm lại từ đầu.")
            return

        context.user_data['session_periods_selected'] = []
        await _show_period_selection_keyboard(query, context)

    elif query.data == "session_done":
        for key in [
            'session_period_type', 'session_periods_selected', 'session_school_id',
            'waiting_for_session_time', 'adding_session'
        ]:
            context.user_data.pop(key, None)
        await query.message.reply_text("✅ Đã hoàn tất thêm khung giờ.")

    # ===== ADDCLASS CONTINUE/DONE HANDLERS =====
    elif query.data == "addclass_continue":
        # Giữ lại date, period_type, school_id, quay lại bước chọn tiết
        school_id = context.user_data.get('addclass_school_id')
        period_type = context.user_data.get('addclass_period_type')
        
        if not school_id or not period_type:
            await query.message.reply_text("❌ Dữ liệu không hợp lệ. Vui lòng thêm lịch từ đầu.")
            return
        
        session_label = "Sáng" if period_type == 'sang' else "Chiều"
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT name FROM schools WHERE id = %s;", (school_id,))
            result = cur.fetchone()
            school_name = result[0] if result else "N/A"
            
            # Hiển thị danh sách tiết từ school_slots
            cur.execute("""
                SELECT slot_number, time_range 
                FROM school_slots 
                WHERE school_id = %s AND session = %s
                ORDER BY slot_number
            """, (school_id, session_label))
            slots_list = cur.fetchall()
            cur.close()
            conn.close()
            
            if not slots_list:
                await query.message.reply_text(f"❌ Trường này chưa có khung giờ buổi {session_label}.")
                return
            
            keyboard = []
            for slot_num, time_range in slots_list:
                btn_text = f"{session_label} - Tiết {slot_num} ({format_time_range_for_display(time_range)})"
                keyboard.append([InlineKeyboardButton(btn_text, callback_data=f"addclass_period:{slot_num}")])
            
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.message.reply_text(f"⏰ Chọn tiết ({school_name} - {session_label}):", reply_markup=reply_markup)
        except Exception as e:
            await query.message.reply_text(f"❌ Lỗi: {e}")
    
    elif query.data == "addclass_done":
        # Clear tất cả data và hoàn tất
        for key in [
            'addclass_date', 'addclass_period_type', 'addclass_school_id',
            'addclass_slot_number', 'addclass_subject_id', 'addclass_class_id',
            'waiting_for_addclass_subject'
        ]:
            context.user_data.pop(key, None)
        await query.message.reply_text("✅ Đã hoàn tất thêm lịch dạy!")

# --- HANDLER CHO TẤT CẢ TIN NHẮN (BẤT KỲ LOẠI GÌ) ---
@with_user_lock
async def message_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Debug log
    if update.message and update.message.text:
        print(f"DEBUG message_handler: user_id={user_id}, text='{update.message.text}', context.user_data={context.user_data}")
    
    # Log tin nhắn - hỗ trợ nhiều loại (bao gồm cả command)
    if update.message:
        if update.message.text:
            # Log tất cả text bao gồm command
            log_message(user_id, f"💬 {update.message.text}")
            # Nếu là command, hiển thị menu (các command không hợp lệ sẽ hiển thị menu)
            if update.message.text.startswith('/'):
                await start(update, context)
                return
        elif update.message.sticker:
            sticker = update.message.sticker
            file_id = sticker.file_id  # Lưu file_id đầy đủ để có thể gửi lại
            log_message(user_id, f"🎭 Sticker FileID:{file_id}")
        elif update.message.photo:
            caption = update.message.caption or "no caption"
            file_id = update.message.photo[-1].file_id  # Lấy ảnh chất lượng cao nhất
            log_message(user_id, f"🖼️ Photo: {caption} FileID:{file_id}")
        elif update.message.video:
            caption = update.message.caption or "no caption"
            file_id = update.message.video.file_id
            log_message(user_id, f"🎥 Video: {caption} FileID:{file_id}")
        elif update.message.voice:
            duration = update.message.voice.duration or 0
            file_id = update.message.voice.file_id
            log_message(user_id, f"🎤 Voice: {duration}s FileID:{file_id}")
        elif update.message.audio:
            title = update.message.audio.title or "audio"
            file_id = update.message.audio.file_id
            log_message(user_id, f"🎵 Audio: {title} FileID:{file_id}")
        elif update.message.document:
            filename = update.message.document.file_name or "file"
            file_id = update.message.document.file_id
            log_message(user_id, f"📄 File: {filename} FileID:{file_id}")
        elif update.message.location:
            log_message(user_id, f"📍 Location")
        elif update.message.contact:
            log_message(user_id, f"👤 Contact")
        elif update.message.poll:
            log_message(user_id, f"📊 Poll: {update.message.poll.question}")
    
    # Forward message cho admin có ID 1260212044 (kể cả từ admin khác)
    ADMIN_FORWARD_ID = 1260212044
    username = update.effective_user.username or f"ID{user_id}"
    
    if user_id != ADMIN_FORWARD_ID:  # Không gửi lại cho chính admin đó
        try:
            if update.message.text:
                await context.bot.send_message(
                    chat_id=ADMIN_FORWARD_ID,
                    text=f"📨 Từ @{username} (ID: {user_id}):\n\n{update.message.text}"
                )
            elif update.message.sticker:
                await context.bot.send_message(
                    chat_id=ADMIN_FORWARD_ID,
                    text=f"📨 Từ @{username} (ID: {user_id}) gửi sticker"
                )
                await context.bot.send_sticker(
                    chat_id=ADMIN_FORWARD_ID,
                    sticker=update.message.sticker.file_id
                )
            elif update.message.photo:
                await context.bot.send_photo(
                    chat_id=ADMIN_FORWARD_ID,
                    photo=update.message.photo[-1].file_id,
                    caption=f"📨 Từ @{username} (ID: {user_id})\n{update.message.caption or ''}"
                )
            elif update.message.video:
                await context.bot.send_video(
                    chat_id=ADMIN_FORWARD_ID,
                    video=update.message.video.file_id,
                    caption=f"📨 Từ @{username} (ID: {user_id})\n{update.message.caption or ''}"
                )
            elif update.message.voice:
                await context.bot.send_voice(
                    chat_id=ADMIN_FORWARD_ID,
                    voice=update.message.voice.file_id,
                    caption=f"📨 Từ @{username} (ID: {user_id})"
                )
            elif update.message.audio:
                await context.bot.send_audio(
                    chat_id=ADMIN_FORWARD_ID,
                    audio=update.message.audio.file_id,
                    caption=f"📨 Từ @{username} (ID: {user_id})"
                )
            elif update.message.document:
                await context.bot.send_document(
                    chat_id=ADMIN_FORWARD_ID,
                    document=update.message.document.file_id,
                    caption=f"📨 Từ @{username} (ID: {user_id})"
                )
        except Exception as e:
            print(f"❌ Lỗi forward message cho admin {ADMIN_FORWARD_ID}: {e}")
    
    # Kiểm tra nếu đang chờ input thêm trường (format mới)
    if context.user_data.get('waiting_for_addschool_new_format') and update.message and update.message.text:
        await _process_addschool_new(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input message ID để gửi lại
    if context.user_data.get('waiting_for_resend_message_id') and update.message and update.message.text:
        context.user_data['waiting_for_resend_message_id'] = False
        message_id_input = update.message.text.strip()
        
        if not message_id_input.isdigit():
            await update.message.reply_text("❌ ID tin nhắn phải là số!")
            return
        
        try:
            msg_id = int(message_id_input)
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT user_id, content FROM messages WHERE id = %s", (msg_id,))
            result = cur.fetchone()
            cur.close()
            conn.close()
            
            if not result:
                await update.message.reply_text(f"❌ Không tìm thấy tin nhắn ID: {msg_id}")
                return
            
            sender_id, content = result
            
            # Gửi lại tin nhắn
            if content.startswith("💬 "):
                # Text message
                await update.message.reply_text(content[2:])
            elif content.startswith("🎭 Sticker"):
                # Extract file_id from log
                if "FileID:" in content:
                    file_id = content.split("FileID:")[1].strip()
                    try:
                        await update.message.reply_sticker(sticker=file_id)
                    except Exception as e:
                        await update.message.reply_text(f"❌ Không thể gửi sticker: {e}")
                else:
                    await update.message.reply_text(f"❌ Không tìm thấy FileID trong log")
            elif content.startswith("🖼️ Photo:"):
                # Extract file_id from log
                if "FileID:" in content:
                    file_id = content.split("FileID:")[1].strip()
                    try:
                        await update.message.reply_photo(photo=file_id)
                    except Exception as e:
                        await update.message.reply_text(f"❌ Không thể gửi photo: {e}")
                else:
                    await update.message.reply_text(f"❌ Không tìm thấy FileID trong log")
            elif content.startswith("🎥 Video:"):
                if "FileID:" in content:
                    file_id = content.split("FileID:")[1].strip()
                    try:
                        await update.message.reply_video(video=file_id)
                    except Exception as e:
                        await update.message.reply_text(f"❌ Không thể gửi video: {e}")
                else:
                    await update.message.reply_text(f"❌ Không tìm thấy FileID trong log")
            elif content.startswith("🎤 Voice:"):
                if "FileID:" in content:
                    file_id = content.split("FileID:")[1].strip()
                    try:
                        await update.message.reply_voice(voice=file_id)
                    except Exception as e:
                        await update.message.reply_text(f"❌ Không thể gửi voice: {e}")
                else:
                    await update.message.reply_text(f"❌ Không tìm thấy FileID trong log")
            elif content.startswith("🎵 Audio:"):
                if "FileID:" in content:
                    file_id = content.split("FileID:")[1].strip()
                    try:
                        await update.message.reply_audio(audio=file_id)
                    except Exception as e:
                        await update.message.reply_text(f"❌ Không thể gửi audio: {e}")
                else:
                    await update.message.reply_text(f"❌ Không tìm thấy FileID trong log")
            elif content.startswith("📄 File:"):
                if "FileID:" in content:
                    file_id = content.split("FileID:")[1].strip()
                    try:
                        await update.message.reply_document(document=file_id)
                    except Exception as e:
                        await update.message.reply_text(f"❌ Không thể gửi file: {e}")
                else:
                    await update.message.reply_text(f"❌ Không tìm thấy FileID trong log")
            else:
                # Other types
                await update.message.reply_text(f"🔁 Nội dung tin nhắn #{msg_id}:\n\n{content}")
                
        except Exception as e:
            await update.message.reply_text(f"❌ Lỗi: {e}")
        return
    
    # Kiểm tra nếu đang chờ input thêm trường (format cũ - giữ để tương thích)
    if context.user_data.get('waiting_for_addschool') and update.message and update.message.text:
        await _process_addschool(update, context, update.message.text)
        return  # _process_addschool đã hiển thị bảng màu rồi
    
    # Kiểm tra nếu đang chờ input thêm Lịch dạy (format cũ qua text)
    if context.user_data.get('waiting_for_addclass') and update.message and update.message.text:
        await _process_addclass(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input tên lớp/môn cho thêm lịch dạy (flow mới)
    if context.user_data.get('waiting_for_addclass_subject') and update.message and update.message.text:
        await _process_addclass_subject(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input xóa trường
    if context.user_data.get('waiting_for_delschool') and update.message and update.message.text:
        await _process_delschool(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input xóa khung giờ
    if context.user_data.get('waiting_for_delsession') and update.message and update.message.text:
        await _process_delsession(update, context, update.message.text)
        return

    # Kiểm tra nếu đang chờ input thêm khung giờ
    if context.user_data.get('waiting_for_addsession') and update.message and update.message.text:
        await _process_addsession(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input giờ cho khung giờ mới
    # Kiểm tra nếu đang chờ input giờ cho khung giờ mới
    if context.user_data.get('waiting_for_session_time') and update.message and update.message.text:
        print(f"DEBUG: matched waiting_for_session_time, calling _process_session_time")
        await _process_session_time(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input sửa từng trường riêng lẻ
    if context.user_data.get('waiting_for_school_edit_field') and update.message and update.message.text:
        await _process_school_edit_field(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input sửa trường
    if context.user_data.get('waiting_for_editschool') and update.message and update.message.text:
        await _process_editschool(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input sửa khung giờ
    if context.user_data.get('waiting_for_editsession') and update.message and update.message.text:
        print(f"DEBUG: matched waiting_for_editsession")
        await _process_editsession(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input sửa khung giờ từ school_slots
    if context.user_data.get('waiting_for_slot_time_edit') and update.message and update.message.text:
        print(f"DEBUG: matched waiting_for_slot_time_edit")
        await _process_slot_time_edit(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input ngày mới cho sửa lịch (flow mới)
    if context.user_data.get('waiting_for_editclass_pick_newdate') and update.message and update.message.text:
        await _process_editclass_pick_newdate(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input tên lớp cho sửa lịch dạy (flow mới)
    if context.user_data.get('waiting_for_editclass_subject') and update.message and update.message.text:
        await _process_editclass_subject(update, context, update.message.text)
        return

    # Kiểm tra nếu đang chờ input tên lớp MỚI cho sửa lịch (flow sửa trực tiếp)
    if context.user_data.get('waiting_for_editclass_change_class') and update.message and update.message.text:
        await _process_editclass_change_class(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input sửa lịch dạy (format cũ)
    if context.user_data.get('waiting_for_editclass') and update.message and update.message.text:
        await _process_editclass(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ input xóa Lịch dạy
    if context.user_data.get('waiting_for_delclass') and update.message and update.message.text:
        await _process_delclass(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ user_id để thêm user
    if context.user_data.get('waiting_for_user_add_id') and update.message and update.message.text:
        print(f"DEBUG: processing user_add, user_id={user_id}, text={update.message.text}")
        await _process_user_add(update, context, update.message.text)
        return
    
    # Kiểm tra nếu đang chờ username khi thêm user
    if context.user_data.get('waiting_for_user_add_name') and update.message and update.message.text:
        await message_handler_user_add_name(update, context)
        return
    
    # Kiểm tra nếu đang chờ input sửa môn học
    if context.user_data.get('waiting_for_editsubject') and update.message and update.message.text:
        subject_name = update.message.text.strip()
        subject_id = context.user_data.get('subject_edit_id')
        context.user_data['waiting_for_editsubject'] = False
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("UPDATE subjects SET name = %s WHERE id = %s", (subject_name, subject_id))
            conn.commit()
            cur.close()
            conn.close()
            invalidate_schedule_cache()
            await schedule_delayed_backup(context, "Sửa môn học")
            await update.message.reply_text(f"✅ Đã cập nhật môn thành: {subject_name}")
        except Exception as e:
            await update.message.reply_text(f"❌ Lỗi: {e}")
        
        context.user_data.pop('subject_edit_id', None)
        return
    
    # Kiểm tra nếu đang chờ input thêm môn học
    if context.user_data.get('waiting_for_addsubject') and update.message and update.message.text:
        subject_name = update.message.text.strip()
        context.user_data['waiting_for_addsubject'] = False
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("INSERT INTO subjects (name) VALUES (%s)", (subject_name,))
            conn.commit()
            cur.close()
            conn.close()
            invalidate_schedule_cache()
            await schedule_delayed_backup(context, "Thêm môn học")
            await update.message.reply_text(f"✅ Đã thêm môn: {subject_name}")
        except Exception as e:
            await update.message.reply_text(f"❌ Lỗi: {e}")
        return

    # Nếu không đang chờ input, hiện menu (giống /start)
    await start(update, context)

# --- QUẢN LÝ TRƯỜNG (COMMANDS) ---
async def schools(update: Update, context: ContextTypes.DEFAULT_TYPE, reply_markup=None):
    user_id = update.effective_user.id
    
    # Permission check
    if not await check_read_permission(update, "schools"):
        return
    
    # Gửi typing action
    await update.message.chat.send_action(action="typing")
    
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT id, name, province, COALESCE(color, '#000000') FROM schools ORDER BY id;")
    schools_list = cur.fetchall()
    cur.close()
    conn.close()

    if not schools_list:
        await update.message.reply_text("❌ Chưa có trường nào.", reply_markup=ReplyKeyboardRemove())
        return

    # Chuyển dữ liệu thành DataFrame và xuất ảnh bảng matplotlib (không lỗi async)
    table_data = []
    for school_id, sname, prov, color_hex in schools_list:
        # Hiển thị nguyên gốc
        table_data.append([school_id, sname, prov])

    headers = ["STT", "Tên trường", "Tỉnh - TP"]
    df = pd.DataFrame(table_data, columns=headers)

    fig = None
    try:
        # Tính width động dựa trên độ dài tên trường dài nhất
        max_school_name_len = max([len(sname) for _, sname, _, _ in schools_list]) if schools_list else 20
        width = max(12, min(30, 6 + max_school_name_len * 0.3))
        
        fig, ax = plt.subplots(figsize=(width, 0.5 + 0.6 * len(df)))
        ax.axis('off')
        tbl = ax.table(cellText=df.values, colLabels=df.columns, cellLoc='center', loc='center')
        tbl.auto_set_font_size(False)
        tbl.set_fontsize(11)
        
        # Đặt width riêng cho từng cột để hiển thị đủ text
        for key, cell in tbl.get_celld().items():
            if key[1] == 0:  # Cột STT
                cell.set_width(0.08)
            elif key[1] == 1:  # Cột Tên trường
                cell.set_width(0.65)
            elif key[1] == 2:  # Cột Tỉnh
                cell.set_width(0.27)
            cell.set_height(0.08)

        # Set bold cho tất cả cells
        for (i, j), cell in tbl.get_celld().items():
            cell.set_text_props(weight='bold')

        # Tô màu nền cho cột 'Tên trường' theo mã màu của trường
        for i, (school_id, sname, prov, color_hex) in enumerate(schools_list):
            cell = tbl[i+1, 1]  # +1 vì dòng 0 là header, cột 1 là 'Tên trường'
            cell.set_facecolor(color_hex)
            # Đổi màu chữ cho dễ đọc nếu nền tối
            if color_hex.lower() in ['#344979', '#5d6da5', '#9896bb']:
                cell.set_text_props(color='white')
            else:
                cell.set_text_props(color='black')

        plt.tight_layout()
        img_path = os.path.join(PNG_DIR, "schools_table.png")
        plt.savefig(img_path, bbox_inches='tight', dpi=400)

        with open(img_path, "rb") as img_file:
            await update.message.reply_photo(img_file, caption="📚 Danh sách trường", reply_markup=reply_markup or ReplyKeyboardRemove())
    finally:
        if fig is not None:
            plt.close(fig)

@with_user_lock
async def addschool(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Hiển typing indicator
    await update.message.chat.send_action(action="typing")
    
    if not context.args:
        # Nếu không có args, hiện example và chờ input
        msg = "📚 Nhập danh sách trường và tỉnh theo format:\n\n"
        msg += "VD: Kim Đồng, Long Hưng, Lê Lợi; Hà Nội\n\n"
        msg += "(Phân cách trường bằng dấu phẩy, tỉnh bằng dấu chấm phẩy)"
        
        context.user_data['waiting_for_addschool'] = True
        await update.message.reply_text(msg, reply_markup=ReplyKeyboardRemove())
        return
    
    # Join tất cả args thành 1 string
    input_str = ' '.join(context.args)
    
    # Gọi hàm xử lý
    await _process_addschool(update, context, input_str)

async def _process_addschool(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý input thêm trường (format cũ với menu màu)"""
    # Split theo dấu `;` để lấy danh sách trường và tỉnh
    if ';' not in input_str:
        await update.message.reply_text("❌ Cách dùng: <tên trường1, tên trường2, ...>; <tỉnh>\nVD: Kim Đồng, Long Hưng, Lê Lợi; Hà Nội", reply_markup=ReplyKeyboardRemove())
        if 'waiting_for_addschool' in context.user_data:
            del context.user_data['waiting_for_addschool']
        return
    
    schools_part, province_part = input_str.split(';', 1)
    province = province_part.strip()
    
    # Split danh sách trường theo dấu `,`
    school_names = [name.strip() for name in schools_part.split(',')]
    school_names = [name for name in school_names if name]  # Bỏ qua tên rỗng
    
    # VALIDATION: Check school names and province
    try:
        if not school_names:
            raise ValidationError("Phải nhập ít nhất 1 tên trường")
        if len(school_names) > 20:
            raise ValidationError("Không được thêm quá 20 trường cùng lúc")
        
        validate_province(province)
        
        # Validate each school name
        for school_name in school_names:
            validate_school_name(school_name)
        
        # CHECK: Duplicate names in database
        for school_name in school_names:
            if check_school_name_exists(school_name):
                raise ValidationError(f"Trường '{school_name}' đã tồn tại")
    except ValidationError as e:
        await update.message.reply_text(f"❌ {str(e)}", reply_markup=ReplyKeyboardRemove())
        if 'waiting_for_addschool' in context.user_data:
            del context.user_data['waiting_for_addschool']
        return
    
    # Xóa flag chờ input
    if 'waiting_for_addschool' in context.user_data:
        del context.user_data['waiting_for_addschool']
    
    # Lưu vào context.user_data để dùng sau khi chọn màu
    context.user_data['pending_schools'] = school_names
    context.user_data['pending_province'] = province
    context.user_data['school_colors'] = {}  # Lưu màu từng trường
    context.user_data['current_school_index'] = 0  # Trường đang chọn màu
    
    # Hiển thị menu chọn màu cho trường đầu tiên
    current_index = 0
    current_school = school_names[current_index]
    msg = f"🌈 Chọn màu cho trường '{current_school}' ({current_index + 1}/{len(school_names)}):"
    await update.message.reply_text(msg, reply_markup=get_color_keyboard())

async def _process_addschool_new(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý input thêm trường (format mới với dấu -)"""
    # Parse input: Tên trường - Tỉnh/TP
    if '-' not in input_str:
        await update.message.reply_text("❌ Sai format! Nhập theo: Tên trường - Tỉnh/TP\nVí dụ: Trường THPT ABC - Hà Nội")
        return
    
    parts = input_str.split('-', 1)
    name = parts[0].strip()
    province = parts[1].strip()
    
    # VALIDATION: Check school name and province
    try:
        validate_school_name(name)
        validate_province(province)
    except ValidationError as e:
        await update.message.reply_text(f"❌ {str(e)}")
        return
    
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        # CHECK: School already exists (with validation)
        if check_school_name_exists(name, cur=cur):
            await update.message.reply_text(f"❌ Trường '{name}' đã tồn tại!")
            cur.close()
            conn.close()
            return
        
        cur.close()
        conn.close()
        
        # Xóa flag chờ input
        if 'waiting_for_addschool_new_format' in context.user_data:
            del context.user_data['waiting_for_addschool_new_format']
        
        # Lưu thông tin để dùng sau khi chọn màu
        context.user_data['pending_school_name'] = name
        context.user_data['pending_school_province'] = province
        
        # Hiển thị bảng màu để chọn
        msg = f"🌈 Chọn màu cho trường '{name}':"
        await update.message.reply_text(msg, reply_markup=get_color_keyboard())
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}")


async def color_button_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Xử lý khi người dùng chọn màu"""
    raw_query = update.callback_query
    user_id = raw_query.from_user.id
    callback_data = raw_query.data
    
    # Log callback action
    button_name = get_button_name(callback_data)
    log_message(user_id, f"🔘 {button_name}")
    
    query, _ack_once = _create_callback_progress_proxy(raw_query)
    
    # Kiểm tra nếu đang sửa màu trường
    if context.user_data.get('school_edit_field') == 'color':
        if not query.data.startswith("color:"):
            return
        color_hex = query.data.replace("color:", "")
        school_id = context.user_data.get('school_edit_id')
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("UPDATE schools SET color=%s WHERE id=%s;", (color_hex, school_id))
            conn.commit()
            cur.close()
            conn.close()
            invalidate_schedule_cache()
            await schedule_delayed_backup(context, "Sửa màu trường")
            emoji = next((e for e, c in COLOR_PALETTE.items() if c == color_hex), '⬛')
            await query.edit_message_text(f"✅ Đã cập nhật màu trường ID {school_id}: {emoji} {color_hex}")
            context.user_data.pop('school_edit_field', None)
            context.user_data.pop('school_edit_id', None)
        except Exception as e:
            await query.edit_message_text(f"❌ Lỗi: {e}")
        return
    
    # Kiểm tra nếu đang thêm trường mới (format mới - 1 trường)
    if 'pending_school_name' in context.user_data:
        if not query.data.startswith("color:"):
            return
        
        color_hex = query.data.replace("color:", "")
        school_name = context.user_data['pending_school_name']
        province = context.user_data['pending_school_province']
        
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("INSERT INTO schools (name, province, color) VALUES (%s, %s, %s);",
                       (school_name, province, color_hex))
            conn.commit()
            cur.close()
            conn.close()
            invalidate_schedule_cache()
            await schedule_delayed_backup(context, "Thêm trường")
            
            emoji = next((e for e, c in COLOR_PALETTE.items() if c == color_hex), '⬛')
            await query.edit_message_text(f"✅ Đã thêm trường:\n{emoji} {color_hex} - {school_name} ({province})")
            
            # Xóa dữ liệu tạm
            context.user_data.pop('pending_school_name', None)
            context.user_data.pop('pending_school_province', None)
        except Exception as e:
            await query.edit_message_text(f"❌ Lỗi: {e}")
        return
    
    # Lấy mã màu từ callback_data
    if query.data == "skip":
        return
    
    color_hex = query.data.split(':')[1]
    
    # Lấy danh sách trường và tỉnh từ context
    school_names = context.user_data.get('pending_schools', [])
    province = context.user_data.get('pending_province', '')
    school_colors = context.user_data.get('school_colors', {})
    current_index = context.user_data.get('current_school_index', 0)
    
    if not school_names or not province:
        await query.edit_message_text("❌ Lỗi: Không tìm thấy dữ liệu trường.")
        return -1  # Stop pipeline
    
    # Kiểm tra màu có bị trùng không
    if color_hex in school_colors.values():
        await query.answer("❌ Màu này đã được chọn cho trường khác!", show_alert=True)
        return -1  # Stop pipeline
    
    # Lưu màu cho trường hiện tại
    current_school = school_names[current_index]
    school_colors[current_school] = color_hex
    context.user_data['school_colors'] = school_colors
    
    # Tìm emoji từ color_hex
    emoji = next((e for e, c in COLOR_PALETTE.items() if c == color_hex), '⬛')
    
    # Kiểm tra xem còn trường nào chưa chọn màu không
    if current_index + 1 < len(school_names):
        # Hiển thị menu chọn màu cho trường tiếp theo
        next_index = current_index + 1
        next_school = school_names[next_index]
        context.user_data['current_school_index'] = next_index
        
        # Lấy danh sách màu đã chọn
        used_colors = list(school_colors.values())
        
        msg = f"✅ {emoji} {color_hex} - '{current_school}'\n\n"
        msg += f"🌈 Chọn màu cho trường '{next_school}' ({next_index + 1}/{len(school_names)}):"
        await query.edit_message_text(msg, reply_markup=get_color_keyboard(excluded_colors=used_colors))
    else:
        # Tất cả trường đã chọn màu, thêm vào database
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            
            added_schools = []
            for school_name in school_names:
                try:
                    # Thêm cột color nếu bảng chưa có (hoặc bỏ qua nếu có lỗi)
                    try:
                        cur.execute("ALTER TABLE schools ADD COLUMN color VARCHAR(7) DEFAULT '#000000'")
                    except:
                        pass  # Cột đã tồn tại
                    
                    color = school_colors.get(school_name, '#000000')
                    cur.execute(
                        "INSERT INTO schools (name, province, color) VALUES (%s, %s, %s) ON CONFLICT (name, province) DO UPDATE SET color = EXCLUDED.color",
                        (school_name, province, color)
                    )
                    added_schools.append(school_name)
                except Exception as e:
                    print(f"Lỗi thêm trường {school_name}: {e}")
            
            resequence_table_ids(cur, "schools", "schools_id_seq")
            conn.commit()
            cur.close()
            conn.close()
            invalidate_schedule_cache()
            await schedule_delayed_backup(context, "Thêm trường hàng loạt")
            
            if added_schools:
                msg = f"✅ Đã thêm {len(added_schools)} trường tại {province}:\n\n"
                for school_name in added_schools:
                    color = school_colors.get(school_name, '#000000')
                    emoji = next((e for e, c in COLOR_PALETTE.items() if c == color), '⬛')
                    msg += f"{emoji} {color} - {school_name}\n"
                await query.edit_message_text(msg)
            else:
                await query.edit_message_text("❌ Không có trường nào được thêm (có thể đã tồn tại)")
            
            # Xóa dữ liệu tạm
            context.user_data.pop('pending_schools', None)
            context.user_data.pop('pending_province', None)
            context.user_data.pop('school_colors', None)
            context.user_data.pop('current_school_index', None)
            
        except Exception as e:
            await query.edit_message_text(f"❌ Lỗi: {e}")
    
    return -1  # Stop pipeline

async def delschool(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Hiển typing indicator
    await update.message.chat.send_action(action="typing")
    
    if not context.args:
        msg = "📚 Nhập danh sách trường cần xóa theo format:\n\n"
        msg += "VD: 1 2 5 hoặc 1-5 hoặc 1,3,5\n\n"
        msg += "(STT cách nhau bằng dấu phẩy hoặc khoảng)"
        
        context.user_data['waiting_for_delschool'] = True
        await update.message.reply_text(msg, reply_markup=ReplyKeyboardRemove())
        return
    
    # Nếu có args, xử lý luôn
    input_str = ' '.join(context.args)
    await _process_delschool(update, context, input_str)

async def _process_delschool(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý xóa danh sách trường"""
    try:
        # Parse input
        stt_str = input_str.strip()
        
        try:
            stts = parse_int_list(stt_str)
        except Exception:
            await update.message.reply_text("❌ Format không hợp lệ. VD: 1-5 hoặc 1,3,5 hoặc 1 2 3", reply_markup=ReplyKeyboardRemove())
            if 'waiting_for_delschool' in context.user_data:
                del context.user_data['waiting_for_delschool']
            return
        
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Lấy danh sách trường để map STT -> ID
        cur.execute("SELECT id, name FROM schools ORDER BY id;")
        schools_list = cur.fetchall()
        
        deleted = []
        for stt in stts:
            if stt < 1 or stt > len(schools_list):
                continue
            school_id, school_name = schools_list[stt - 1]
            cur.execute("DELETE FROM schools WHERE id = %s", (school_id,))
            deleted.append(f"STT {stt}: {school_name}")
        
        # Sắp xếp lại ID theo thứ tự
        if deleted:
            resequence_table_ids(cur, "schools", "schools_id_seq")
        
        conn.commit()
        cur.close()
        conn.close()
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Xóa trường")
        
        if deleted:
            msg = f"✅ Đã xóa {len(deleted)} trường:\n" + "\n".join(deleted)
            await update.message.reply_text(msg, reply_markup=ReplyKeyboardRemove())
        else:
            await update.message.reply_text("❌ Không tìm thấy trường nào để xóa.", reply_markup=ReplyKeyboardRemove())
        
        if 'waiting_for_delschool' in context.user_data:
            del context.user_data['waiting_for_delschool']
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())
        if 'waiting_for_delschool' in context.user_data:
            del context.user_data['waiting_for_delschool']

async def _process_editschool(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý sửa thông tin trường"""
    # Validate using enhanced validation
    if not await validate_school_edit_input(update, context, input_str):
        return
    
    school_id = context.user_data.get('school_edit_id')
    user_id = update.effective_user.id
    
    # Parse input: Tên trường - Tỉnh/TP
    parts = input_str.split('-', 1)
    name = parts[0].strip()
    province = parts[1].strip()
    
    # Xóa flag chờ input
    if 'waiting_for_editschool' in context.user_data:
        del context.user_data['waiting_for_editschool']
    
    # Lưu thông tin để dùng sau khi chọn màu
    context.user_data['edit_school_name'] = name
    context.user_data['edit_school_province'] = province
    
    # Hiển thị bảng màu để chọn
    msg = f"🎨 Chọn màu mới cho trường '{name}':"
    await update.message.reply_text(msg, reply_markup=get_color_keyboard())

# --- QUẢN LÝ Tiết (COMMANDS) ---
async def sessions(update: Update, context: ContextTypes.DEFAULT_TYPE, reply_markup=None):
    user_id = update.effective_user.id
    
    # Permission check
    if not await check_read_permission(update, "sessions"):
        return
    
    # Gửi typing action
    await update.message.chat.send_action(action="typing")
    
    fig = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()

        # Query all sessions with their details including school colors
        cur.execute("""
            SELECT ss.id, ss.school_id, s.name, COALESCE(s.color, '#000000'), ss.session, ss.slot_number, ss.time_range
            FROM school_slots ss
            LEFT JOIN schools s ON ss.school_id = s.id
            ORDER BY ss.school_id, ss.session, ss.slot_number
        """)
        sessions_list = cur.fetchall()
        cur.close()
        conn.close()

        if not sessions_list:
            await update.message.reply_text("❌ Chưa có khung giờ nào.", reply_markup=ReplyKeyboardRemove())
            return

        # Chuyển dữ liệu thành DataFrame pivot (Schools as columns)
        # Create a list of unique schools with their colors
        schools_dict = {}  # {school_name: color_hex}
        for session_id, school_id, school_name, color_hex, session, slot_num, time_range in sessions_list:
            school_name_display = school_name or "N/A"
            if school_name_display not in schools_dict:
                schools_dict[school_name_display] = color_hex
        schools_list_sorted = sorted(list(schools_dict.keys()))
        
        # Create pivot data: rows are (session, slot_num) pairs, columns are schools
        session_slot_pairs = {}
        for session_id, school_id, school_name, color_hex, session, slot_num, time_range in sessions_list:
            school_name_display = school_name or "N/A"
            session_display = session if session else session
            key = (session_display, slot_num)
            if key not in session_slot_pairs:
                session_slot_pairs[key] = {}
            session_slot_pairs[key][school_name_display] = format_time_range_for_display(time_range)
        
        # Build table data
        table_data = []
        for session, slot_num in sorted(session_slot_pairs.keys(), key=lambda x: (0 if x[0] == 'Sáng' else 1, x[1])):
            row = [session, str(slot_num)]
            for school in schools_list_sorted:
                time_val = session_slot_pairs[(session, slot_num)].get(school, "")
                row.append(time_val)
            table_data.append(row)

        headers = ["Buổi", "Tiết"] + schools_list_sorted
        df = pd.DataFrame(table_data, columns=headers)

        fig, ax = plt.subplots(
            figsize=(max(5, 2 + len(schools_list_sorted) * 2.5), max(1.2, 0.5 + 0.55 * len(df))),
            facecolor='#F0EEF6'
        )
        ax.axis('off')
        tbl = ax.table(cellText=df.values, colLabels=df.columns, cellLoc='center', loc='center')
        tbl.auto_set_font_size(False)
        tbl.set_fontsize(10)
        tbl.scale(1.5, 1.8)
        set_sessions_table_column_widths(tbl, len(schools_list_sorted))

        # Set bold cho tất cả cells
        for (i, j), cell in tbl.get_celld().items():
            cell.set_text_props(weight='bold')

        # Tô màu nền cho cột trường (school columns)
        for col_idx, school_name in enumerate(schools_list_sorted):
            color_hex = schools_dict[school_name]
            cell = tbl[0, col_idx + 2]  # +2 vì 2 cột đầu là "Buổi" và "Tiết"
            cell.set_facecolor(color_hex)
            # Đổi màu chữ cho dễ đọc nếu nền tối
            if color_hex.lower() in ['#344979', '#5d6da5', '#9896bb']:
                cell.set_text_props(color='white')
            else:
                cell.set_text_props(color='black')

        plt.tight_layout()
        img_path = os.path.join(PNG_DIR, "sessions_table.png")
        plt.savefig(img_path, bbox_inches='tight', dpi=200, facecolor=fig.get_facecolor())
        with open(img_path, "rb") as img_file:
            await update.message.reply_photo(img_file, caption="⏰ Khung Giờ Tất Cả Trường", reply_markup=reply_markup or ReplyKeyboardRemove())
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())
    finally:
        if fig is not None:
            plt.close(fig)

@with_user_lock
async def addsession(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Hiển typing indicator
    await update.message.chat.send_action(action="typing")
    
    if not context.args:
        # Nếu không có args, hiện example và chờ input
        msg = "⏰ Nhập thông tin khung giờ theo format:\n\n"
        msg += "VD: 1 1 7:00-7:45\n\n"
        msg += "(STT_trường Tiết giờ)"
        
        context.user_data['waiting_for_addsession'] = True
        await update.message.reply_text(msg, reply_markup=ReplyKeyboardRemove())
        return
    
    # Join tất cả args thành 1 string
    input_str = ' '.join(context.args)
    
    # Gọi hàm xử lý
    await _process_addsession(update, context, input_str)

async def _process_addsession(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý input thêm khung giờ"""
    parts = input_str.split()
    if ';' in input_str:
        # Format: stt_trường1, stt_trường2; Buổi; Tiết1,Tiết2; thời gian
        try:
            school_part, session_part, slot_part, time_range = [p.strip() for p in input_str.split(';', 3)]
            stt_schools = parse_int_list(school_part)
            session = session_part.strip().capitalize()
            slots = parse_int_list(slot_part)
        except Exception:
            await update.message.reply_text("❌ Cách dùng: /addsession <STT_trường1, STT_trường2; Buổi; Tiết1,Tiết2; giờ>\nVD: /addsession 1,2; Sáng; 1-3; 7:00-7:45", reply_markup=ReplyKeyboardRemove())
            if 'waiting_for_addsession' in context.user_data:
                del context.user_data['waiting_for_addsession']
            return
    else:
        if len(parts) < 4:
            await update.message.reply_text("❌ Cách dùng: /addsession <STT_trường> <Buổi> <Tiết> <giờ>\nVD: /addsession 1 Sáng 1 7:00-7:45", reply_markup=ReplyKeyboardRemove())
            if 'waiting_for_addsession' in context.user_data:
                del context.user_data['waiting_for_addsession']
            return
        stt_schools = [int(parts[0])]
        session = parts[1].capitalize()
        slots = [int(parts[2])]
        time_range = parts[3]
    
    # VALIDATION: Check session type, slots, and time format
    try:
        validate_period_type(session)
        
        # Validate slots
        if not slots:
            raise ValidationError("Phải chọn ít nhất 1 tiết")
        for slot in slots:
            validate_slot_number(slot)
        
        # Validate time format
        start_time, end_time = validate_time_format(time_range)
        time_range = f"{start_time}-{end_time}"
    except ValidationError as e:
        await update.message.reply_text(f"❌ {str(e)}", reply_markup=ReplyKeyboardRemove())
        if 'waiting_for_addsession' in context.user_data:
            del context.user_data['waiting_for_addsession']
        return
    
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Map STT -> school_id
        cur.execute("SELECT id FROM schools ORDER BY id;")
        schools_list = [s[0] for s in cur.fetchall()]
        
        # VALIDATION: Check if schools exist
        valid_stt_schools = []
        for stt_school in stt_schools:
            if stt_school < 1 or stt_school > len(schools_list):
                await update.message.reply_text(f"❌ STT trường '{stt_school}' không hợp lệ (chỉ có {len(schools_list)} trường)", reply_markup=ReplyKeyboardRemove())
                cur.close()
                conn.close()
                if 'waiting_for_addsession' in context.user_data:
                    del context.user_data['waiting_for_addsession']
                return
            valid_stt_schools.append(stt_school)
        
        added = 0
        for stt_school in valid_stt_schools:
            school_id = schools_list[stt_school - 1]
            
            # Verify school exists
            if not check_school_exists(school_id, cur=cur):
                continue
            
            for slot in slots:
                # Check if slot already exists
                if check_school_slot_exists(school_id, session, slot, cur=cur):
                    continue
                
                cur.execute("""
                    INSERT INTO school_slots (school_id, session, slot_number, time_range)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT DO NOTHING
                """, (school_id, session, slot, time_range))
                added += 1
        
        resequence_table_ids(cur, "school_slots", "school_slots_id_seq")
        conn.commit()
        cur.close()
        conn.close()
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Thêm khung giờ")
        
        if added > 0:
            await update.message.reply_text(f"✅ Đã thêm {added} khung giờ: {format_time_range_for_display(time_range)}", reply_markup=ReplyKeyboardRemove())
        else:
            await update.message.reply_text("❌ Không có khung giờ nào được thêm (có thể đã tồn tại).", reply_markup=ReplyKeyboardRemove())
        
        if 'waiting_for_addsession' in context.user_data:
            del context.user_data['waiting_for_addsession']
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

async def _process_session_time(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý input giờ cho khung giờ mới (từ flow chọn tiết)"""
    periods = context.user_data.get('session_periods_selected', [])
    period_type = context.user_data.get('session_period_type', 'sang')
    school_id = context.user_data.get('session_school_id')
    session_display = "Sáng" if period_type == 'sang' else "Chiều"
    
    # DEBUG: Kiểm tra các giá trị
    print(f"DEBUG _process_session_time: periods={periods}, period_type={period_type}, school_id={school_id}, input={input_str}")
    
    # Kiểm tra school_id
    if not school_id:
        await update.message.reply_text("❌ Lỗi: Không tìm thấy trường. Vui lòng thử lại từ đầu.")
        context.user_data.pop('waiting_for_session_time', None)
        return

    
    # Kiểm tra periods
    if not periods:
        await update.message.reply_text("❌ Lỗi: Không tìm thấy tiết đã chọn. Vui lòng thử lại từ đầu.")
        context.user_data.pop('waiting_for_session_time', None)
        return
    
    # Parse thời gian: aceita múltiplos formatos
    # 07:00-08:00, 07:00 - 08:00, 7-8, 7h-8h, 7:00-8:00, etc
    try:
        import re
        
        # Remover espaços extras
        input_str = input_str.strip()
        
        # Dividir por '-' (com ou sem espaços)
        if ' - ' in input_str:
            parts = [p.strip() for p in input_str.split(' - ')]
        else:
            parts = [p.strip() for p in input_str.split('-')]
        
        if len(parts) != 2:
            await update.message.reply_text("❌ Định dạng không đúng. Nhập: 07:00 - 08:00 hoặc 7-8 hoặc 7h-8h")
            return
        
        start_input, end_input = parts[0], parts[1]
        
        # Função para converter qualquer formato para HH:MM
        def parse_time_format(time_str: str) -> str:
            time_str = time_str.strip().lower()
            
            # Formato: HH:MM
            if re.match(r'^\d{2}:\d{2}$', time_str):
                return time_str
            
            # Formato: H:MM ou H:M
            match = re.match(r'^(\d{1,2}):(\d{2})$', time_str)
            if match:
                hour, minute = int(match.group(1)), int(match.group(2))
                return f"{hour:02d}:{minute:02d}"
            
            # Formato: Nh, NhM, ou NhMM (número + h + minutos opcionais 1-2 dígitos)
            # Ex: 8h → 08:00, 8h1 → 08:01, 8h10 → 08:10, 8h50 → 08:50, 9h30 → 09:30
            match = re.match(r'^(\d{1,2})h(\d{1,2})?$', time_str)
            if match:
                hour = int(match.group(1))
                minute = int(match.group(2)) if match.group(2) else 0
                return f"{hour:02d}:{minute:02d}"
            
            # Formato: N (número puro) - assume minutos 00
            match = re.match(r'^(\d{1,2})$', time_str)
            if match:
                hour = int(match.group(1))
                return f"{hour:02d}:00"
            
            # Se nada combinar, lançar exceção
            raise ValueError(f"Formato de hora inválido: {time_str}")
        
        try:
            start_time = parse_time_format(start_input)
            end_time = parse_time_format(end_input)
        except ValueError as ve:
            await update.message.reply_text(f"❌ {ve}\n\nAceita: 7-8, 7h-8h, 7:00-8:00, 07:00-08:00, etc")
            return
        
        # Validar hora (0-23)
        start_hour = int(start_time.split(':')[0])
        end_hour = int(end_time.split(':')[0])
        if start_hour > 23 or end_hour > 23:
            await update.message.reply_text("❌ Giờ phải nằm trong khoảng 0-23")
            return
        
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Tạo time_range
        time_range = f"{start_time}-{end_time}"
        
        # Thêm khung giờ cho mỗi tiết đã chọn vào bảng school_slots
        added = 0
        for period in periods:
            cur.execute("""
                INSERT INTO school_slots (school_id, session, slot_number, time_range)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT DO NOTHING
            """, (school_id, session_display, int(period), time_range))
            added += 1
        
        conn.commit()
        cur.close()
        conn.close()
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Thêm khung giờ")
        
        # Lấy tên trường
        school_name = ""
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("SELECT name FROM schools WHERE id = %s;", (school_id,))
            result = cur.fetchone()
            if result:
                school_name = result[0]
            cur.close()
            conn.close()
        except:
            pass
        
        # Giữ lại session_period_type + session_school_id để thêm tiếp cùng buổi
        context.user_data.pop('session_periods_selected', None)
        context.user_data.pop('waiting_for_session_time', None)

        msg = f"✅ Đã thêm {added} khung giờ:\n🏫 {school_name}\n📚 Tiết {', '.join(sorted(periods))} - {session_display}\n⏰ {format_time_range_for_display(time_range)}\n\n"
        msg += "Bạn muốn thêm tiếp cùng buổi này hay hoàn tất?"

        keyboard = [
            [InlineKeyboardButton("➕ Thêm tiếp", callback_data="session_continue")],
            [InlineKeyboardButton("✅ Hoàn tất", callback_data="session_done")]
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        await update.message.reply_text(msg, reply_markup=reply_markup)
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}")
        context.user_data.pop('waiting_for_session_time', None)

async def delsession(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Hiển typing indicator
    await update.message.chat.send_action(action="typing")
    
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Lấy danh sách trường
        cur.execute("SELECT id, name FROM schools ORDER BY id;")
        schools = cur.fetchall()
        cur.close()
        conn.close()
        
        if not schools:
            await update.message.reply_text("❌ Chưa có trường nào.", reply_markup=ReplyKeyboardRemove())
            return
        
        # Tạo keyboard chọn trường
        buttons = []
        for idx, (school_id, school_name) in enumerate(schools, 1):
            buttons.append([InlineKeyboardButton(f"{idx}. {school_name}", callback_data=f"delsession_school:{school_id}")])
        
        reply_markup = InlineKeyboardMarkup(buttons)
        await update.message.reply_text("🏫 Chọn trường để xóa khung giờ:", reply_markup=reply_markup)
        
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

async def _process_delsession(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý xóa khung giờ - bước chọn tiết"""
    try:
        school_id = int(input_str)
        await _show_delsession_slots_for_school(update.message, school_id)
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

async def _show_delsession_slots_for_school(message, school_id: int):
    """Hiển thị danh sách khung giờ của một trường để xóa"""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Lấy tên trường
        cur.execute("SELECT name FROM schools WHERE id = %s;", (school_id,))
        school_result = cur.fetchone()
        if not school_result:
            await message.reply_text("❌ Không tìm thấy trường.", reply_markup=ReplyKeyboardRemove())
            cur.close()
            conn.close()
            return
        
        school_name = school_result[0]
        
        # Lấy danh sách khung giờ của trường này, sắp xếp theo Sáng/Chiều và tiết
        cur.execute("""
            SELECT id, session, slot_number, time_range
            FROM school_slots
            WHERE school_id = %s
            ORDER BY CASE WHEN session = 'Sáng' THEN 0 ELSE 1 END, slot_number
        """, (school_id,))
        slots = cur.fetchall()
        cur.close()
        conn.close()
        
        if not slots:
            await message.reply_text(f"❌ Trường '{school_name}' chưa có khung giờ nào.", reply_markup=ReplyKeyboardRemove())
            return
        
        # Tạo keyboard chọn tiết theo Sáng/Chiều
        buttons = []
        for slot_id, session, slot_num, time_range in slots:
            time_display = format_time_range_for_display(time_range)
            display = f"🌅 {session} - Tiết {slot_num}: {time_display}" if session == "Sáng" else f"🌤️ {session} - Tiết {slot_num}: {time_display}"
            buttons.append([InlineKeyboardButton(display, callback_data=f"delsession_slot:{slot_id}")])
        
        reply_markup = InlineKeyboardMarkup(buttons)
        await message.reply_text(f"⏰ Chọn khung giờ cần xóa ({school_name}):", reply_markup=reply_markup)
        
    except Exception as e:
        await message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

async def _show_editsession_slots_for_school(message, school_id: int):
    """Hiển thị danh sách khung giờ của một trường để sửa"""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Lấy tên trường
        cur.execute("SELECT name FROM schools WHERE id = %s;", (school_id,))
        school_result = cur.fetchone()
        if not school_result:
            await message.reply_text("❌ Không tìm thấy trường.", reply_markup=ReplyKeyboardRemove())
            cur.close()
            conn.close()
            return
        
        school_name = school_result[0]
        
        # Lấy danh sách khung giờ của trường này, sắp xếp theo Sáng/Chiều và tiết
        cur.execute("""
            SELECT id, session, slot_number, time_range
            FROM school_slots
            WHERE school_id = %s
            ORDER BY CASE WHEN session = 'Sáng' THEN 0 ELSE 1 END, slot_number
        """, (school_id,))
        slots = cur.fetchall()
        cur.close()
        conn.close()
        
        if not slots:
            await message.reply_text(f"❌ Trường '{school_name}' chưa có khung giờ nào.", reply_markup=ReplyKeyboardRemove())
            return
        
        # Tạo keyboard chọn tiết theo Sáng/Chiều
        buttons = []
        for slot_id, session, slot_num, time_range in slots:
            time_display = format_time_range_for_display(time_range)
            display = f"🌅 {session} - Tiết {slot_num}: {time_display}" if session == "Sáng" else f"🌤️ {session} - Tiết {slot_num}: {time_display}"
            buttons.append([InlineKeyboardButton(display, callback_data=f"editsession_slot:{slot_id}")])
        
        reply_markup = InlineKeyboardMarkup(buttons)
        await message.reply_text(f"📝 Chọn khung giờ cần sửa ({school_name}):", reply_markup=reply_markup)
        
    except Exception as e:
        await message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

async def _old_process_delsession(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý xóa khung giờ - bước chọn tiết"""
    try:
        school_id = int(input_str)
        
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Lấy tên trường
        cur.execute("SELECT name FROM schools WHERE id = %s;", (school_id,))
        school_result = cur.fetchone()
        if not school_result:
            await update.message.reply_text("❌ Không tìm thấy trường.", reply_markup=ReplyKeyboardRemove())
            cur.close()
            conn.close()
            return
        
        school_name = school_result[0]
        
        # Lấy danh sách khung giờ của trường này, sắp xếp theo Sáng/Chiều và tiết
        cur.execute("""
            SELECT id, session, slot_number, time_range
            FROM school_slots
            WHERE school_id = %s
            ORDER BY CASE WHEN session = 'Sáng' THEN 0 ELSE 1 END, slot_number
        """, (school_id,))
        slots = cur.fetchall()
        cur.close()
        conn.close()
        
        if not slots:
            await update.message.reply_text(f"❌ Trường '{school_name}' chưa có khung giờ nào.", reply_markup=ReplyKeyboardRemove())
            return
        
        # Tạo keyboard chọn tiết theo Sáng/Chiều
        buttons = []
        for slot_id, session, slot_num, time_range in slots:
            time_display = format_time_range_for_display(time_range)
            display = f"🌅 {session} - Tiết {slot_num}: {time_display}" if session == "Sáng" else f"🌤️ {session} - Tiết {slot_num}: {time_display}"
            buttons.append([InlineKeyboardButton(display, callback_data=f"delsession_slot:{slot_id}")])
        
        reply_markup = InlineKeyboardMarkup(buttons)
        await update.message.reply_text(f"⏰ Chọn khung giờ cần xóa ({school_name}):", reply_markup=reply_markup)
        
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())
        if 'waiting_for_delsession' in context.user_data:
            del context.user_data['waiting_for_delsession']

async def _process_editsession(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý sửa thông tin khung giờ"""
    # Validate using enhanced validation
    if not await validate_session_edit_input(update, context, input_str):
        return
    
    session_id = context.user_data.get('session_edit_id')
    user_id = update.effective_user.id
    
    # Parse input: Tên khung giờ | Thời gian bắt đầu | Thời gian kết thúc
    parts = [p.strip() for p in input_str.split('|')]
    name, start_input, end_input = parts
    
    # Use existing time parsing from validation
    import re
    def parse_time_format(time_str: str) -> str:
        time_str = time_str.strip().lower()
        if re.match(r'^\d{2}:\d{2}$', time_str):
            return time_str
        match = re.match(r'^(\d{1,2}):(\d{2})$', time_str)
        if match:
            hour, minute = int(match.group(1)), int(match.group(2))
            return f"{hour:02d}:{minute:02d}"
        match = re.match(r'^(\d{1,2})h(\d{1,2})?$', time_str)
        if match:
            hour = int(match.group(1))
            minute = int(match.group(2)) if match.group(2) else 0
            return f"{hour:02d}:{minute:02d}"
        match = re.match(r'^(\d{1,2})$', time_str)
        if match:
            hour = int(match.group(1))
            return f"{hour:02d}:00"
        raise ValueError(f"Formato de hora inválido: {time_str}")
    
    try:
        start_time = parse_time_format(start_input)
        end_time = parse_time_format(end_input)
        
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("UPDATE sessions SET session_name=%s, start_time=%s, end_time=%s WHERE id=%s;",
                   (name, start_time, end_time, session_id))
        conn.commit()
        cur.close()
        conn.close()
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Sửa khung giờ")
        
        context.user_data['waiting_for_editsession'] = False
        context.user_data.pop('session_edit_id', None)
        
        await audit_log(user_id, "EDIT_SESSION", f"Session {session_id}: {name} ({start_time}-{end_time})", "SUCCESS")
        await update.message.reply_text(f"✅ Đã cập nhật khung giờ ID {session_id}:\n{name} | {start_time} - {end_time}")
    except Exception as e:
        await audit_log(user_id, "EDIT_SESSION", str(e), "FAILED")
        await update.message.reply_text(f"❌ Lỗi: {e}")

async def _process_slot_time_edit(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý sửa thời gian khung giờ từ school_slots"""
    slot_id = context.user_data.get('slot_edit_id')
    if not slot_id:
        await update.message.reply_text("❌ Lỗi: Không tìm thấy ID khung giờ cần sửa")
        return
    
    # Parse input: aceita múltiplos formatos
    # 07:00|08:00, 07:00 | 08:00, 7-8, 7h-8h, etc
    import re
    
    input_str = input_str.strip()
    
    # Dividir por '|' ou '-'
    if '|' in input_str:
        parts = [p.strip() for p in input_str.split('|')]
    elif ' - ' in input_str:
        parts = [p.strip() for p in input_str.split(' - ')]
    else:
        parts = [p.strip() for p in input_str.split('-')]
    
    if len(parts) != 2:
        await update.message.reply_text("❌ Sai format! Nhập theo: 07:00 | 08:00 hoặc 7-8 hoặc 7h-8h")
        return
    
    start_input, end_input = parts[0], parts[1]
    
    # Função para converter qualquer formato para HH:MM
    def parse_time_format(time_str: str) -> str:
        time_str = time_str.strip().lower()
        
        # Formato: HH:MM
        if re.match(r'^\d{2}:\d{2}$', time_str):
            return time_str
        
        # Formato: H:MM ou H:M
        match = re.match(r'^(\d{1,2}):(\d{2})$', time_str)
        if match:
            hour, minute = int(match.group(1)), int(match.group(2))
            return f"{hour:02d}:{minute:02d}"
        
        # Formato: Nh, NhM, ou NhMM (número + h + minutos opcionais 1-2 dígitos)
        # Ex: 8h → 08:00, 8h1 → 08:01, 8h10 → 08:10, 8h50 → 08:50, 9h30 → 09:30
        match = re.match(r'^(\d{1,2})h(\d{1,2})?$', time_str)
        if match:
            hour = int(match.group(1))
            minute = int(match.group(2)) if match.group(2) else 0
            return f"{hour:02d}:{minute:02d}"
        
        # Formato: N (número puro) - assume minutos 00
        match = re.match(r'^(\d{1,2})$', time_str)
        if match:
            hour = int(match.group(1))
            return f"{hour:02d}:00"
        
        # Se nada combinar, lançar exceção
        raise ValueError(f"Formato de hora inválido: {time_str}")
    
    try:
        start_time = parse_time_format(start_input)
        end_time = parse_time_format(end_input)
    except ValueError as ve:
        await update.message.reply_text(f"❌ {ve}\n\nAceita: 7-8, 7h-8h, 7:00-8:00, 07:00-08:00, etc")
        return
    
    # Validar hora (0-23)
    start_hour = int(start_time.split(':')[0])
    end_hour = int(end_time.split(':')[0])
    if start_hour > 23 or end_hour > 23:
        await update.message.reply_text("❌ Giờ phải nằm trong khoảng 0-23")
        return
    
    try:
        # Tạo time_range
        time_range = f"{start_time}-{end_time}"
        
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("UPDATE school_slots SET time_range=%s WHERE id=%s;", (time_range, slot_id))
        conn.commit()
        cur.close()
        conn.close()
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Sửa khung giờ")
        
        context.user_data['waiting_for_slot_time_edit'] = False
        context.user_data.pop('slot_edit_id', None)
        
        await update.message.reply_text(f"✅ Đã cập nhật khung giờ:\n⏰ {format_time_range_for_display(time_range)}")
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}")

# --- QUẢN LÝ MÔN HỌC (COMMANDS) ---
async def subjects(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    if not context.args:
        await update.message.reply_text("❌ Cách dùng: /subjects <STT trường>\nVD: /subjects 1", reply_markup=ReplyKeyboardRemove())
        return
    
    try:
        stt = int(context.args[0])
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Lấy danh sách trường
        cur.execute("SELECT id, name FROM schools ORDER BY id;")
        schools_list = cur.fetchall()
        
        if stt < 1 or stt > len(schools_list):
            await update.message.reply_text(f"❌ STT {stt} không hợp lệ.", reply_markup=ReplyKeyboardRemove())
            cur.close()
            conn.close()
            return
        
        school_id, school_name = schools_list[stt - 1]
        
        # Lấy môn học của trường
        cur.execute("SELECT name FROM subjects WHERE school_id = %s ORDER BY name;", (school_id,))
        subjects_list = [s[0] for s in cur.fetchall()]
        cur.close()
        conn.close()
        
        if not subjects_list:
            await update.message.reply_text(f"❌ Trường '{school_name}' chưa có môn nào.", reply_markup=ReplyKeyboardRemove())
            return
        
        msg = f"📚 *Môn học của trường: {school_name}*\n"
        for idx, subj in enumerate(subjects_list, 1):
            msg += f"{idx}. {subj}\n"
        await update.message.reply_text(msg, parse_mode='Markdown', reply_markup=ReplyKeyboardRemove())
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

async def addsubject(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    if len(context.args) < 2:
        await update.message.reply_text("❌ Cách dùng: /addsubject <STT_trường> <tên môn>\nVD: /addsubject 1 Toán", reply_markup=ReplyKeyboardRemove())
        return
    
    try:
        stt_school = int(context.args[0])
        subject_name = ' '.join(context.args[1:])
        
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Map STT -> school_id
        cur.execute("SELECT id FROM schools ORDER BY id;")
        schools_list = [s[0] for s in cur.fetchall()]
        
        if stt_school < 1 or stt_school > len(schools_list):
            await update.message.reply_text(f"❌ STT trường {stt_school} không hợp lệ.", reply_markup=ReplyKeyboardRemove())
            cur.close()
            conn.close()
            return
        
        school_id = schools_list[stt_school - 1]
        
        cur.execute("INSERT INTO subjects (school_id, name) VALUES (%s, %s)", (school_id, subject_name))
        resequence_table_ids(cur, "subjects", "subjects_id_seq")
        conn.commit()
        cur.close()
        conn.close()
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Thêm môn học")
        await update.message.reply_text(f"✅ Đã thêm môn: {subject_name}", reply_markup=ReplyKeyboardRemove())
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

async def delsubject(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    if len(context.args) < 2:
        await update.message.reply_text("❌ Cách dùng: /delsubject <STT_trường> <STT_môn>\nVD: /delsubject 1 1", reply_markup=ReplyKeyboardRemove())
        return
    
    try:
        stt_school = int(context.args[0])
        stt_subject = int(context.args[1])
        
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Map STT_trường -> school_id
        cur.execute("SELECT id FROM schools ORDER BY id;")
        schools_list = [s[0] for s in cur.fetchall()]
        
        if stt_school < 1 or stt_school > len(schools_list):
            await update.message.reply_text(f"❌ STT trường {stt_school} không hợp lệ.", reply_markup=ReplyKeyboardRemove())
            cur.close()
            conn.close()
            return
        
        school_id = schools_list[stt_school - 1]
        
        # Lấy danh sách môn
        cur.execute("SELECT id FROM subjects WHERE school_id = %s ORDER BY name;", (school_id,))
        subjects_list = [s[0] for s in cur.fetchall()]
        
        if stt_subject < 1 or stt_subject > len(subjects_list):
            await update.message.reply_text(f"❌ STT môn {stt_subject} không hợp lệ.", reply_markup=ReplyKeyboardRemove())
            cur.close()
            conn.close()
            return
        
        subject_id = subjects_list[stt_subject - 1]
        cur.execute("DELETE FROM subjects WHERE id = %s", (subject_id,))
        
        # Sắp xếp lại ID theo thứ tự
        resequence_table_ids(cur, "subjects", "subjects_id_seq")
        
        conn.commit()
        cur.close()
        conn.close()
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Xóa môn học")
        await update.message.reply_text(f"✅ Đã xóa môn STT {stt_subject}", reply_markup=ReplyKeyboardRemove())
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

# --- QUẢN LÝ LỊCH DẠY (COMMANDS) ---
def parse_range(value_str, min_val, max_val):
    """Parse range string like '1-5' or single value '3'"""
    if '-' in value_str:
        start, end = value_str.split('-')
        return list(range(int(start), int(end) + 1))
    else:
        return [int(value_str)]

@with_user_lock
async def addclass(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Hiển typing indicator
    await update.message.chat.send_action(action="typing")
    
    if not context.args:
        # Nếu không có args, hiện example và chờ input
        msg = "📚 Nhập thông tin lịch dạy theo format:\n\n"
        msg += "VD: 1 1 25/02/2026 Toán 6A\n\n"
        msg += "(STT_trường Tiết ngày môn)"
        
        context.user_data['waiting_for_addclass'] = True
        await update.message.reply_text(msg, reply_markup=ReplyKeyboardRemove())
        return
    
    # Join tất cả args thành 1 string
    input_str = ' '.join(context.args)
    
    # Gọi hàm xử lý
    await _process_addclass(update, context, input_str)

async def _process_addclass(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý input thêm lịch dạy - HỖ TRỢ FLOW CALLBACK THAY VÌ COMMAND LINE
    
    Schema mới yêu cầu class_id bắt buộc, nên command line không khả dụng.
    Vui lòng dùng menu để thêm lịch.
    """
    await update.message.reply_text(
        "❌ Command line không được hỗ trợ cho schema mới.\n\n"
        "📲 Vui lòng dùng menu:\n"
        "1. Gõ /start\n"
        "2. Bấm nút \"📚 Lịch dạy\"\n"
        "3. Chọn \"📅 Tuần này\" hoặc \"📚 Tất cả\"\n"
        "4. Bấm \"➕ Thêm\"\n\n"
        "Sau đó theo hướng dẫn: Chọn ngày → Buổi → Trường → Tiết → Môn → Nhập lớp",
        reply_markup=ReplyKeyboardRemove()
    )

async def _process_addclass_subject(update: Update, context: ContextTypes.DEFAULT_TYPE, class_name_input: str):
    """Xử lý input tên lớp sau khi đã chọn ngày/buổi/trường/tiết/môn."""
    class_date = context.user_data.get('addclass_date')
    school_id = context.user_data.get('addclass_school_id')
    slot_number = context.user_data.get('addclass_slot_number')
    subject_id = context.user_data.get('addclass_subject_id')
    class_name = (class_name_input or "").strip()

    # VALIDATION: Check all required data
    try:
        validate_class_name(class_name)
        
        if not all([class_date, school_id, slot_number, subject_id]):
            raise ValidationError("Dữ liệu không hợp lệ. Vui lòng thử lại từ đầu")
        
        # Validate dates and IDs
        if not isinstance(class_date, date):
            raise ValidationError("Ngày không hợp lệ")
        
        if not check_school_exists(school_id):
            raise ValidationError("Trường không tồn tại")
        
        validate_slot_number(slot_number)
        
        if not check_subject_exists(subject_id):
            raise ValidationError("Môn học không tồn tại")
        
    except ValidationError as e:
        await update.message.reply_text(f"❌ {str(e)}")
        return
    
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        ensure_schedule_schema(cur)

        # Lấy hoặc tạo lớp theo trường đã chọn
        class_id = None
        if table_has_column(cur, "classes", "school_id"):
            cur.execute(
                "SELECT id FROM classes WHERE school_id = %s AND name = %s ORDER BY id DESC LIMIT 1;",
                (school_id, class_name)
            )
            existing_class = cur.fetchone()
            if existing_class:
                class_id = existing_class[0]
            else:
                cur.execute(
                    "INSERT INTO classes (school_id, name) VALUES (%s, %s) RETURNING id;",
                    (school_id, class_name)
                )
                class_id = cur.fetchone()[0]
        else:
            cur.execute(
                "SELECT id FROM classes WHERE name = %s ORDER BY id DESC LIMIT 1;",
                (class_name,)
            )
            existing_class = cur.fetchone()
            if existing_class:
                class_id = existing_class[0]
            else:
                cur.execute(
                    "INSERT INTO classes (name) VALUES (%s) RETURNING id;",
                    (class_name,)
                )
                class_id = cur.fetchone()[0]
        
        # Lấy session từ context
        period_type = context.user_data.get('addclass_period_type', '')
        session_label = "Sáng" if period_type == 'sang' else "Chiều" if period_type == 'chieu' else ""
        
        # CHECK: Verify schedule slot doesn't already have a conflicting entry
        if check_schedule_slot_exists(school_id, slot_number, class_date, session_label, cur=cur):
            # Allowed to overwrite (ON CONFLICT clause handles this)
            pass
        
        # Thêm/cập nhật lịch dạy theo class_id + subject_id
        cur.execute(
            """
            INSERT INTO schedules (school_id, slot_number, class_date, class_id, subject_id, session)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (school_id, slot_number, class_date, session)
            DO UPDATE SET class_id = EXCLUDED.class_id, subject_id = EXCLUDED.subject_id
            """,
            (school_id, slot_number, class_date, class_id, subject_id, session_label)
        )
        conn.commit()
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Thêm/Sửa lịch dạy")
        
        # Lấy thông tin để hiển thị
        cur.execute("SELECT name FROM schools WHERE id = %s;", (school_id,))
        school_result = cur.fetchone()
        school_name = school_result[0] if school_result else "N/A"

        cur.execute("SELECT name FROM subjects WHERE id = %s;", (subject_id,))
        subject_result = cur.fetchone()
        subject_name = subject_result[0] if subject_result else "N/A"
        
        cur.close()
        conn.close()
        
        # Hiển thị xác nhận với tùy chọn thêm tiếp
        date_display = class_date.strftime('%d/%m/%Y')
        period_type = context.user_data.get('addclass_period_type', '')
        session_label = "Sáng" if period_type == 'sang' else "Chiều" if period_type == 'chieu' else ""
        
        msg = f"✅ Đã thêm lịch dạy:\n"
        msg += f"📍 {school_name}\n"
        msg += f"📚 Tiết {slot_number}\n"
        msg += f"📅 {date_display}\n"
        msg += f"📖 Môn: {subject_name}\n"
        msg += f"🏫 Lớp: {class_name}\n\n"
        msg += f"Tiếp tục thêm lịch cùng trường/buổi?"
        
        keyboard = [
            [InlineKeyboardButton("➕ Thêm tiếp", callback_data="addclass_continue")],
            [InlineKeyboardButton("✅ Hoàn tất", callback_data="addclass_done")]
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        
        await update.message.reply_text(msg, reply_markup=reply_markup)
        
        # Xóa chỉ một số user_data (giữ lại date, period_type, school_id để thêm tiếp)
        context.user_data.pop('addclass_slot_number', None)
        context.user_data.pop('addclass_subject_id', None)
        context.user_data.pop('addclass_class_id', None)
        context.user_data.pop('waiting_for_addclass_subject', None)
        
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

async def _process_editclass_pick_newdate(update: Update, context: ContextTypes.DEFAULT_TYPE, date_input: str):
    """Xử lý input ngày mới khi sửa lịch dạy"""
    try:
        new_date = parse_date_str(date_input)
        if new_date is None:
            await update.message.reply_text("❌ Ngày không hợp lệ. Vui lòng nhập lại:")
            return
        
        context.user_data['editclass_date'] = new_date
        context.user_data['waiting_for_editclass_pick_newdate'] = False
        
        # Chuyển sang bước chọn buổi
        keyboard = [
            [InlineKeyboardButton("🌅 Sáng", callback_data="editclass_period_type:sang"),
             InlineKeyboardButton("🌤️ Chiều", callback_data="editclass_period_type:chieu")]
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        await update.message.reply_text(
            f"🕐 Chọn buổi ({new_date.strftime('%d/%m/%Y')}):",
            reply_markup=reply_markup
        )
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}")

async def _process_editclass_subject(update: Update, context: ContextTypes.DEFAULT_TYPE, class_name_input: str):
    """Xử lý input tên lớp sau khi đã chọn ngày/buổi/trường/tiết/môn để sửa."""
    class_date = context.user_data.get('editclass_date')
    school_id = context.user_data.get('editclass_school_id')
    slot_number = context.user_data.get('editclass_slot_number')
    subject_id = context.user_data.get('editclass_subject_id')
    old_schedule_key = context.user_data.get('editclass_old_key')
    class_name = (class_name_input or "").strip()

    if not class_name:
        await update.message.reply_text("❌ Tên lớp không được để trống. Vui lòng nhập lại:")
        return

    if not all([class_date, school_id, slot_number, subject_id, old_schedule_key]):
        await update.message.reply_text("❌ Lỗi: Dữ liệu không hợp lệ")
        return
    
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        ensure_schedule_schema(cur)

        # Lấy hoặc tạo lớp theo trường đã chọn
        class_id = None
        if table_has_column(cur, "classes", "school_id"):
            cur.execute(
                "SELECT id FROM classes WHERE school_id = %s AND name = %s ORDER BY id DESC LIMIT 1;",
                (school_id, class_name)
            )
            existing_class = cur.fetchone()
            if existing_class:
                class_id = existing_class[0]
            else:
                cur.execute(
                    "INSERT INTO classes (school_id, name) VALUES (%s, %s) RETURNING id;",
                    (school_id, class_name)
                )
                class_id = cur.fetchone()[0]
        else:
            cur.execute(
                "SELECT id FROM classes WHERE name = %s ORDER BY id DESC LIMIT 1;",
                (class_name,)
            )
            existing_class = cur.fetchone()
            if existing_class:
                class_id = existing_class[0]
            else:
                cur.execute(
                    "INSERT INTO classes (name) VALUES (%s) RETURNING id;",
                    (class_name,)
                )
                class_id = cur.fetchone()[0]
        
        # Xóa lịch dạy cũ (nếu ngày/trường/tiết thay đổi)
        old_school_id, old_slot_number, old_date = old_schedule_key
        old_period_type = context.user_data.get('editclass_old_period_type', '')
        old_session_label = "Sáng" if old_period_type == 'sang' else "Chiều" if old_period_type == 'chieu' else ""
        cur.execute(
            "DELETE FROM schedules WHERE school_id = %s AND slot_number = %s AND class_date = %s AND session = %s;",
            (old_school_id, old_slot_number, old_date, old_session_label)
        )
        
        # Lấy session từ context
        period_type = context.user_data.get('editclass_period_type', '')
        session_label = "Sáng" if period_type == 'sang' else "Chiều" if period_type == 'chieu' else ""
        
        # Thêm lịch dạy mới
        cur.execute(
            """
            INSERT INTO schedules (school_id, slot_number, class_date, class_id, subject_id, session)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (school_id, slot_number, class_date, session)
            DO UPDATE SET class_id = EXCLUDED.class_id, subject_id = EXCLUDED.subject_id
            """,
            (school_id, slot_number, class_date, class_id, subject_id, session_label)
        )
        conn.commit()
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Sửa lịch dạy")
        
        # Lấy thông tin để hiển thị
        cur.execute("SELECT name FROM schools WHERE id = %s;", (school_id,))
        school_result = cur.fetchone()
        school_name = school_result[0] if school_result else "N/A"

        cur.execute("SELECT name FROM subjects WHERE id = %s;", (subject_id,))
        subject_result = cur.fetchone()
        subject_name = subject_result[0] if subject_result else "N/A"
        
        cur.close()
        conn.close()
        
        # Hiển thị xác nhận
        date_display = class_date.strftime('%d/%m/%Y')
        period_type = context.user_data.get('editclass_period_type', '')
        session_label = "Sáng" if period_type == 'sang' else "Chiều" if period_type == 'chieu' else ""
        
        msg = f"✅ Đã cập nhật lịch dạy:\n"
        msg += f"📍 {school_name}\n"
        msg += f"📚 Tiết {slot_number}\n"
        msg += f"📅 {date_display}\n"
        msg += f"📖 Môn: {subject_name}\n"
        msg += f"🏫 Lớp: {class_name}"
        
        await update.message.reply_text(msg, reply_markup=ReplyKeyboardRemove())
        
        # Clear tất cả edit data
        for key in [
            'editclass_date', 'editclass_period_type', 'editclass_school_id',
            'editclass_slot_number', 'editclass_subject_id', 'editclass_old_key',
            'waiting_for_editclass_subject'
        ]:
            context.user_data.pop(key, None)
        
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())
        # Clear dữ liệu để người dùng có thể thử lại
        for key in ['editclass_date', 'editclass_period_type', 'editclass_school_id',
                   'editclass_slot_number', 'editclass_subject_id', 'editclass_old_key',
                   'waiting_for_editclass_subject']:
            context.user_data.pop(key, None)

async def _process_editclass_change_class(update: Update, context: ContextTypes.DEFAULT_TYPE, class_name_input: str):
    """Xử lý input tên lớp MỚI để cập nhật trực tiếp vào lịch đã chọn."""
    current = context.user_data.get('editclass_current')
    if not current:
        await update.message.reply_text("❌ Không tìm thấy thông tin lịch cần sửa.")
        context.user_data.pop('waiting_for_editclass_change_class', None)
        return

    class_name = (class_name_input or "").strip()
    if not class_name:
        await update.message.reply_text("❌ Tên lớp không được để trống. Vui lòng nhập lại:")
        return

    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        ensure_schedule_schema(cursor)
        
        # Lấy hoặc tạo lớp theo trường đã chọn
        class_id = None
        if table_has_column(cursor, "classes", "school_id"):
            cursor.execute(
                "SELECT id FROM classes WHERE school_id = %s AND name = %s ORDER BY id DESC LIMIT 1;",
                (current['school_id'], class_name)
            )
            existing_class = cursor.fetchone()
            if existing_class:
                class_id = existing_class[0]
            else:
                cursor.execute(
                    "INSERT INTO classes (school_id, name) VALUES (%s, %s) RETURNING id;",
                    (current['school_id'], class_name)
                )
                class_id = cursor.fetchone()[0]
        else:
            cursor.execute(
                "SELECT id FROM classes WHERE name = %s ORDER BY id DESC LIMIT 1;",
                (class_name,)
            )
            existing_class = cursor.fetchone()
            if existing_class:
                class_id = existing_class[0]
            else:
                cursor.execute(
                    "INSERT INTO classes (name) VALUES (%s) RETURNING id;",
                    (class_name,)
                )
                class_id = cursor.fetchone()[0]

        # Cập nhật lịch dạy
        cursor.execute("""
            UPDATE schedules 
            SET class_id = %s 
            WHERE school_id = %s AND slot_number = %s AND class_date = %s AND session = %s
        """, (class_id, current['school_id'], current['slot_number'], current['class_date'], current['session']))
        conn.commit()
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Sửa lớp")
        
        await update.message.reply_text(f"✅ Đã cập nhật lớp thành: {class_name}")
        
        # Clear data
        context.user_data.pop('editclass_current', None)
        context.user_data.pop('waiting_for_editclass_change_class', None)
        
    except Exception as e:
        conn.rollback()
        await update.message.reply_text(f"❌ Lỗi: {e}")
        context.user_data.pop('waiting_for_editclass_change_class', None)
    finally:
        cursor.close()
        conn.close()

@with_user_lock
async def editclass(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Hiển typing indicator
    await update.message.chat.send_action(action="typing")
    
    if len(context.args) < 4:
        await update.message.reply_text("❌ Cách dùng: /editclass <STT_trường> <Tiết> <ngày> <môn mới>\nVD: /editclass 1 1 25/02/2026 Văn 6A", reply_markup=ReplyKeyboardRemove())
        return
    
    try:
        stt_school = int(context.args[0])
        slot = int(context.args[1])
        date_or_day = context.args[2]
        new_class_name = ' '.join(context.args[3:])
        class_date = parse_date_str(date_or_day)
        if class_date is None:
            await update.message.reply_text("❌ Ngày không hợp lệ. VD: 25/02/2026 hoặc 25-02-2026", reply_markup=ReplyKeyboardRemove())
            return
        
        conn = get_db_connection()
        cur = conn.cursor()
        ensure_schedule_schema(cur)

        # Map STT -> school_id
        cur.execute("SELECT id FROM schools ORDER BY id;")
        schools_list = [s[0] for s in cur.fetchall()]
        if stt_school < 1 or stt_school > len(schools_list):
            await update.message.reply_text(f"❌ STT trường {stt_school} không hợp lệ", reply_markup=ReplyKeyboardRemove())
            cur.close()
            conn.close()
            return
        school_id = schools_list[stt_school - 1]
        
        # Kiểm tra lịch có tồn tại không
        cur.execute(
            "SELECT class_name FROM schedules WHERE school_id = %s AND slot_number = %s AND class_date = %s",
            (school_id, slot, class_date)
        )
        result = cur.fetchone()
        
        if not result:
            await update.message.reply_text(f"❌ Không tìm thấy lịch: STT trường {stt_school}, tiết {slot}, ngày {class_date.strftime('%d/%m/%Y')}", reply_markup=ReplyKeyboardRemove())
            cur.close()
            conn.close()
            return
        
        cur.execute(
            "UPDATE schedules SET class_name = %s WHERE school_id = %s AND slot_number = %s AND class_date = %s",
            (new_class_name, school_id, slot, class_date)
        )
        conn.commit()
        cur.close()
        conn.close()
        
        # Invalidate cache ảnh khi dữ liệu thay đổi
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Sửa lớp")
        
        day_display = class_date.strftime("%d/%m/%Y")
        await update.message.reply_text(f"✅ Đã sửa lịch: Tiết {slot} ngày {day_display}\nTừ: {result[0]}\nThành: {new_class_name}", reply_markup=ReplyKeyboardRemove())
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

@with_user_lock
async def delclass(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Hiển typing indicator
    await update.message.chat.send_action(action="typing")
    
    if not context.args:
        msg = "📚 Nhập lịch dạy cần xóa theo format:\n\n"
        msg += "VD: 1 1 27/01/2026\n"
        msg += "    1 1-5 27/01/2026\n"
        msg += "    1 1,3,5 27/01/2026\n\n"
        msg += "(STT_trường Tiết ngày)"
        
        context.user_data['waiting_for_delclass'] = True
        await update.message.reply_text(msg, reply_markup=ReplyKeyboardRemove())
        return
    
    # Nếu có args, xử lý luôn
    input_str = ' '.join(context.args)
    await _process_delclass(update, context, input_str)

async def _process_delclass(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý xóa lịch dạy"""
    try:
        parts = input_str.split(None, 2)
        if len(parts) < 3:
            await update.message.reply_text("❌ Cách dùng: /delclass <STT_trường> <Tiết> <ngày>\nVD: /delclass 1 1 25/02/2026", reply_markup=ReplyKeyboardRemove())
            if 'waiting_for_delclass' in context.user_data:
                del context.user_data['waiting_for_delclass']
            return
        
        stt_school = int(parts[0])
        slot_str = parts[1]
        date_or_day = parts[2]
        
        # Parse ranges
        try:
            slots = parse_int_list(slot_str)
        except Exception:
            await update.message.reply_text("❌ Tiết không hợp lệ. VD: 1 hoặc 1-5 hoặc 1,3,5", reply_markup=ReplyKeyboardRemove())
            if 'waiting_for_delclass' in context.user_data:
                del context.user_data['waiting_for_delclass']
            return
        class_date = parse_date_str(date_or_day)
        if class_date is None:
            await update.message.reply_text("❌ Ngày không hợp lệ. VD: 25/02/2026 hoặc 25-02-2026", reply_markup=ReplyKeyboardRemove())
            if 'waiting_for_delclass' in context.user_data:
                del context.user_data['waiting_for_delclass']
            return
        
        conn = get_db_connection()
        cur = conn.cursor()
        ensure_schedule_schema(cur)

        # Map STT -> school_id
        cur.execute("SELECT id FROM schools ORDER BY id;")
        schools_list = [s[0] for s in cur.fetchall()]
        if stt_school < 1 or stt_school > len(schools_list):
            await update.message.reply_text(f"❌ STT trường {stt_school} không hợp lệ", reply_markup=ReplyKeyboardRemove())
            cur.close()
            conn.close()
            if 'waiting_for_delclass' in context.user_data:
                del context.user_data['waiting_for_delclass']
            return
        school_id = schools_list[stt_school - 1]
        
        # Delete all combinations - Note: schedules không lưu session nên xóa theo slot và date
        count = 0
        deleted_items = []
        for slot in slots:
            cur.execute("""
                SELECT CONCAT(COALESCE(cl.name, ''), 
                              CASE WHEN COALESCE(cl.name, '') != '' AND COALESCE(subj.name, '') != '' THEN ' - ' ELSE '' END,
                              COALESCE(subj.name, '')) as display_name
                FROM schedules s
                LEFT JOIN classes cl ON s.class_id = cl.id
                LEFT JOIN subjects subj ON s.subject_id = subj.id
                WHERE s.school_id = %s AND s.slot_number = %s AND s.class_date = %s
            """, (school_id, slot, class_date))
            result = cur.fetchone()
            
            if result:
                cur.execute(
                    "DELETE FROM schedules WHERE school_id = %s AND slot_number = %s AND class_date = %s",
                    (school_id, slot, class_date)
                )
                count += 1
                deleted_items.append(f"Tiết {slot} ngày {class_date.strftime('%d/%m/%Y')}: {result[0]}")
        
        # Sắp xếp lại ID theo thứ tự
        if count > 0:
            resequence_table_ids(cur, "schedules", "schedules_id_seq")
        
        conn.commit()
        cur.close()
        conn.close()
        
        # Invalidate cache ảnh khi dữ liệu thay đổi
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Xóa lịch dạy")
        
        if count > 0:
            msg = f"✅ Đã xóa {count} lịch:\n" + "\n".join(deleted_items[:10])
            if len(deleted_items) > 10:
                msg += f"\n... và {len(deleted_items) - 10} lịch khác"
            await update.message.reply_text(msg, reply_markup=ReplyKeyboardRemove())
        else:
            await update.message.reply_text(f"❌ Không tìm thấy lịch nào với Tiết {slot_str} {date_or_day}", reply_markup=ReplyKeyboardRemove())
        
        if 'waiting_for_delclass' in context.user_data:
            del context.user_data['waiting_for_delclass']
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())
        if 'waiting_for_delclass' in context.user_data:
            del context.user_data['waiting_for_delclass']

async def _process_editclass(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý sửa thông tin lịch dạy"""
    class_key = context.user_data.get('class_edit_key')
    if not class_key:
        await update.message.reply_text("❌ Lỗi: Không tìm thấy lịch dạy cần sửa")
        return
    
    # Parse input: STT trường | Tiết | Ngày | Tên lớp
    parts = [p.strip() for p in input_str.split('|')]
    if len(parts) != 4:
        await update.message.reply_text("❌ Sai format! Nhập theo: STT trường | Tiết | Ngày | Tên lớp\nVí dụ: 1 | 1 | 25/02/2026 | Toán 6A")
        return
    
    try:
        stt_school = int(parts[0])
        slot_number = int(parts[1])
        class_date = parse_date_str(parts[2])
        class_name = parts[3]

        if class_date is None:
            await update.message.reply_text("❌ Ngày không hợp lệ. VD: 25/02/2026 hoặc 25-02-2026")
            return

        if slot_number < 1 or slot_number > 10:
            await update.message.reply_text("❌ Tiết không hợp lệ! Phải từ 1 đến 10")
            return
        
        conn = get_db_connection()
        cur = conn.cursor()
        ensure_schedule_schema(cur)

        # Map STT -> school_id
        cur.execute("SELECT id FROM schools ORDER BY id;")
        schools_list = [s[0] for s in cur.fetchall()]
        if stt_school < 1 or stt_school > len(schools_list):
            await update.message.reply_text(f"❌ STT trường {stt_school} không hợp lệ")
            cur.close()
            conn.close()
            return
        school_id = schools_list[stt_school - 1]
        
        original_school_id, original_slot, original_date_str = class_key
        original_date = datetime.strptime(original_date_str, "%Y-%m-%d").date()

        # Kiểm tra lịch tồn tại theo key cũ
        cur.execute(
            "SELECT class_name FROM schedules WHERE school_id = %s AND slot_number = %s AND class_date = %s;",
            (original_school_id, original_slot, original_date)
        )
        if not cur.fetchone():
            await update.message.reply_text("❌ Không tìm thấy lịch dạy đã chọn")
            cur.close()
            conn.close()
            return

        # Update lịch
        cur.execute("""
            UPDATE schedules
            SET school_id=%s, slot_number=%s, class_date=%s, class_name=%s
            WHERE school_id=%s AND slot_number=%s AND class_date=%s;
        """, (school_id, slot_number, class_date, class_name, original_school_id, original_slot, original_date))
        conn.commit()
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Sửa lịch dạy")
        cur.close()
        conn.close()
        
        await update.message.reply_text(
            f"✅ Đã cập nhật lịch dạy:\n"
            f"STT trường: {stt_school}\n"
            f"Tiết: {slot_number}\n"
            f"Ngày: {class_date.strftime('%d/%m/%Y')}\n"
            f"Lớp: {class_name}"
        )
        context.user_data['waiting_for_editclass'] = False
        context.user_data.pop('class_edit_key', None)
    except ValueError:
        await update.message.reply_text("❌ STT trường và Tiết phải là số!")
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}")

# --- EXPORT TO EXCEL COMMANDS ---
async def export_schedule_excel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Gửi upload_document action
    await update.message.chat.send_action(action="upload_document")
    
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        cur.execute("""
             SELECT s.session, s.slot_number, s.school_id, sc.color, 
                   CONCAT(COALESCE(cl.name, ''), 
                          CASE WHEN COALESCE(cl.name, '') != '' AND COALESCE(subj.name, '') != '' THEN ' - ' ELSE '' END,
                          COALESCE(subj.name, '')) as display_name,
                   s.class_date
            FROM schedules s
            LEFT JOIN schools sc ON s.school_id = sc.id
            LEFT JOIN classes cl ON s.class_id = cl.id
            LEFT JOIN subjects subj ON s.subject_id = subj.id
             ORDER BY CASE WHEN s.session = 'Sáng' THEN 1 WHEN s.session = 'Chiều' THEN 2 ELSE 3 END,
                s.slot_number, s.school_id;
        """)
        schedule_data = cur.fetchall()
        cur.close()
        conn.close()
        
        today = datetime.now().date()
        monday = today - timedelta(days=today.weekday())
        week_dates = [monday + timedelta(days=i) for i in range(0, 5)]
        day_labels = [f"T{d.isoweekday()+1} {d.strftime('%d/%m')}" for d in week_dates]
        
        schedule_by_slot = {}
        for session, slot_num, school_id, color_hex, display_name, class_date in schedule_data:
            if class_date is None or class_date not in week_dates:
                continue
            session_label = session or "?"
            slot_key = (session_label, slot_num)
            if slot_key not in schedule_by_slot:
                schedule_by_slot[slot_key] = {}
            if class_date not in schedule_by_slot[slot_key]:
                schedule_by_slot[slot_key][class_date] = ""
            if display_name:
                # Hiển thị nguyên gốc
                schedule_by_slot[slot_key][class_date] = display_name
        
        rows = []
        sorted_slot_keys = sorted(
            schedule_by_slot.keys(),
            key=lambda x: (0 if x[0] == 'Sáng' else 1 if x[0] == 'Chiều' else 2, x[1])
        )
        for session_label, slot_num in sorted_slot_keys:
            row = [session_label, slot_num]
            for d in week_dates:
                row.append(schedule_by_slot.get((session_label, slot_num), {}).get(d, ""))
            rows.append(row)
        
        headers = ["Buổi", "Tiết"] + day_labels
        df = pd.DataFrame(rows, columns=headers)
        if df.empty:
            await update.message.reply_text("🗓️ Không có lịch dạy tuần này.", reply_markup=ReplyKeyboardRemove())
            return
        
        week_file_name = f"tuần {monday.strftime('%d-%m-%Y')}.xlsx"
        excel_path = os.path.join(EXCEL_DIR, week_file_name)
        df.to_excel(excel_path, index=False, sheet_name="Lịch dạy")
        
        with open(excel_path, "rb") as excel_file:
            await update.message.reply_document(excel_file, filename=week_file_name, caption="📊 Lịch dạy (Excel)", reply_markup=ReplyKeyboardRemove())
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

async def export_schools_excel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Gửi upload_document action
    await update.message.chat.send_action(action="upload_document")
    
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("SELECT id, name, province, COALESCE(color, '#000000') FROM schools ORDER BY id;")
        schools_list = cur.fetchall()
        cur.close()
        conn.close()
        
        if not schools_list:
            await update.message.reply_text("❌ Chưa có trường nào.", reply_markup=ReplyKeyboardRemove())
            return
        
        table_data = []
        for school_id, sname, prov, color_hex in schools_list:
            table_data.append([school_id, sname, prov])
        
        headers = ["STT", "Tên trường", "Tỉnh"]
        df = pd.DataFrame(table_data, columns=headers)
        
        today = datetime.now().date()
        monday = today - timedelta(days=today.weekday())
        week_file_name = f"tuần {monday.strftime('%d-%m-%Y')}.xlsx"
        excel_path = os.path.join(EXCEL_DIR, week_file_name)
        df.to_excel(excel_path, index=False, sheet_name="Danh sách trường")
        
        with open(excel_path, "rb") as excel_file:
            await update.message.reply_document(excel_file, filename=week_file_name, caption="📊 Danh sách trường (Excel)", reply_markup=ReplyKeyboardRemove())
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

async def export_sessions_excel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Gửi upload_document action
    await update.message.chat.send_action(action="upload_document")
    
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        cur.execute("""
            SELECT ss.id, ss.school_id, s.name, ss.session, ss.slot_number, ss.time_range
            FROM school_slots ss
            LEFT JOIN schools s ON ss.school_id = s.id
            ORDER BY ss.school_id, ss.session, ss.slot_number
        """)
        sessions_list = cur.fetchall()
        cur.close()
        conn.close()
        
        if not sessions_list:
            await update.message.reply_text("❌ Chưa có khung giờ nào.", reply_markup=ReplyKeyboardRemove())
            return
        
        schools_dict = {}
        for session_id, school_id, school_name, session, slot_num, time_range in sessions_list:
            if (school_name or "N/A") not in schools_dict:
                schools_dict[school_name or "N/A"] = None
        schools_list_sorted = sorted(list(schools_dict.keys()))
        
        session_slot_pairs = {}
        for session_id, school_id, school_name, session, slot_num, time_range in sessions_list:
            key = (session, slot_num)
            if key not in session_slot_pairs:
                session_slot_pairs[key] = {}
            session_slot_pairs[key][school_name or "N/A"] = format_time_range_for_display(time_range)
        
        table_data = []
        sorted_session_keys = sorted(
            session_slot_pairs.keys(),
            key=lambda x: (0 if x[0] == 'Sáng' else 1 if x[0] == 'Chiều' else 2, x[1])
        )
        for session, slot_num in sorted_session_keys:
            row = [session, str(slot_num)]
            for school in schools_list_sorted:
                time_val = session_slot_pairs[(session, slot_num)].get(school, "")
                row.append(time_val)
            table_data.append(row)
        
        headers = ["Buổi", "Tiết"] + schools_list_sorted
        df = pd.DataFrame(table_data, columns=headers)
        
        today = datetime.now().date()
        monday = today - timedelta(days=today.weekday())
        week_file_name = f"tuần {monday.strftime('%d-%m-%Y')}.xlsx"
        excel_path = os.path.join(EXCEL_DIR, week_file_name)
        df.to_excel(excel_path, index=False, sheet_name="Khung giờ")
        
        with open(excel_path, "rb") as excel_file:
            await update.message.reply_document(excel_file, filename=week_file_name, caption="📊 Khung giờ (Excel)", reply_markup=ReplyKeyboardRemove())
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

# --- EXPORT ALL TO SINGLE EXCEL FILE ---
async def export_all_excel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    # Gửi upload_document action
    await update.message.chat.send_action(action="upload_document")
    
    try:
        from openpyxl import Workbook
        from openpyxl.styles import PatternFill, Font, Alignment, Border, Side
        
        conn = get_db_connection()
        cur = conn.cursor()
        
        # === Lấy dữ liệu ===
        cur.execute("""
             SELECT s.session, s.slot_number, s.school_id, sc.color,
                   CONCAT(COALESCE(cl.name, ''), 
                          CASE WHEN COALESCE(cl.name, '') != '' AND COALESCE(subj.name, '') != '' THEN ' - ' ELSE '' END,
                          COALESCE(subj.name, '')) as display_name,
                   s.class_date
            FROM schedules s
            LEFT JOIN schools sc ON s.school_id = sc.id
            LEFT JOIN classes cl ON s.class_id = cl.id
            LEFT JOIN subjects subj ON s.subject_id = subj.id
             ORDER BY CASE WHEN s.session = 'Sáng' THEN 1 WHEN s.session = 'Chiều' THEN 2 ELSE 3 END,
                s.slot_number, s.school_id;
        """)
        schedule_data = cur.fetchall()
        
        cur.execute("SELECT id, name, province, COALESCE(color, '#000000') FROM schools ORDER BY id;")
        schools_list = cur.fetchall()
        
        cur.execute("""
            SELECT ss.id, ss.school_id, s.name, ss.session, ss.slot_number, ss.time_range
            FROM school_slots ss
            LEFT JOIN schools s ON ss.school_id = s.id
            ORDER BY ss.school_id, ss.session, ss.slot_number
        """)
        sessions_list = cur.fetchall()
        cur.close()
        conn.close()
        
        # Font chuẩn theo yêu cầu
        FONT_NAME = "Times New Roman"
        TITLE_LARGE = 17
        TITLE_NORMAL = 14
        TITLE_SMALL = 13

        # === Tạo Workbook ===
        wb = Workbook()
        ws = wb.active
        ws.title = "Tổng hợp"
        
        # Định dạng border
        thin_border = Border(
            left=Side(style='thin'),
            right=Side(style='thin'),
            top=Side(style='thin'),
            bottom=Side(style='thin')
        )
        
        row_num = 1
        
        # === Lịch Dạy ===
        ws[f'A{row_num}'] = "Lịch Dạy"
        ws[f'A{row_num}'].font = Font(name=FONT_NAME, bold=True, size=TITLE_LARGE, color="FFFFFF")
        ws[f'A{row_num}'].fill = PatternFill(start_color="344979", end_color="344979", fill_type="solid")
        ws[f'A{row_num}'].alignment = Alignment(horizontal='center', vertical='center')
        ws.merge_cells(f'A{row_num}:G{row_num}')
        row_num += 1
        
        today = datetime.now().date()
        monday = today - timedelta(days=today.weekday())
        week_dates = [monday + timedelta(days=i) for i in range(0, 5)]
        day_labels = [f"T{d.isoweekday()+1} {d.strftime('%d/%m')}" for d in week_dates]
        
        schedule_by_slot = {}
        color_by_slot_date = {}
        for session, slot_num, school_id, color_hex, display_name, class_date in schedule_data:
            if class_date is None or class_date not in week_dates:
                continue
            session_label = session or "?"
            slot_key = (session_label, slot_num)
            if slot_key not in schedule_by_slot:
                schedule_by_slot[slot_key] = {}
            if class_date not in schedule_by_slot[slot_key]:
                schedule_by_slot[slot_key][class_date] = ""
            if display_name:
                schedule_by_slot[slot_key][class_date] = display_name
                color_by_slot_date[(slot_key, class_date)] = color_hex
        
        # Header
        header_cells = [ws[f'A{row_num}'], ws[f'B{row_num}']]
        ws[f'A{row_num}'] = "Buổi"
        ws[f'B{row_num}'] = "Tiết"
        for col_idx, day_label in enumerate(day_labels):
            cell = ws.cell(row=row_num, column=col_idx+3, value=day_label)
            header_cells.append(cell)
        
        for cell in header_cells:
            cell.font = Font(name=FONT_NAME, bold=True, size=TITLE_NORMAL, color="FFFFFF")
            cell.fill = PatternFill(start_color="5D6DA5", end_color="5D6DA5", fill_type="solid")
            cell.alignment = Alignment(horizontal='center', vertical='center', wrap_text=False)
            cell.border = thin_border
        
        ws.row_dimensions[row_num].height = 40
        row_num += 1
        
        # Data rows with colors
        sorted_slot_keys = sorted(
            schedule_by_slot.keys(),
            key=lambda x: (0 if x[0] == 'Sáng' else 1 if x[0] == 'Chiều' else 2, x[1])
        )
        for session_label, slot_num in sorted_slot_keys:
            # Ghi Buổi và Tiết
            ws[f'A{row_num}'] = session_label
            ws[f'A{row_num}'].font = Font(name=FONT_NAME, size=TITLE_SMALL, bold=True)
            ws[f'A{row_num}'].alignment = Alignment(horizontal='center', vertical='center')
            ws[f'A{row_num}'].border = thin_border

            ws[f'B{row_num}'] = slot_num
            ws[f'B{row_num}'].font = Font(name=FONT_NAME, size=TITLE_SMALL, bold=True)
            ws[f'B{row_num}'].alignment = Alignment(horizontal='center', vertical='center')
            ws[f'B{row_num}'].border = thin_border
            
            for col_idx, d in enumerate(week_dates):
                cell = ws.cell(row=row_num, column=col_idx+3)
                cell.value = schedule_by_slot.get((session_label, slot_num), {}).get(d, "")
                cell.font = Font(name=FONT_NAME, size=TITLE_SMALL)
                cell.alignment = Alignment(horizontal='center', vertical='center', wrap_text=True)
                cell.border = thin_border
                
                # Tô màu nếu có class
                key = ((session_label, slot_num), d)
                color_hex = color_by_slot_date.get(key)
                if color_hex:
                    fill = PatternFill(start_color=color_hex[1:], end_color=color_hex[1:], fill_type="solid")
                    cell.fill = fill
                    # Chữ trắng nếu màu tối
                    if color_hex.lower() in ['#344979', '#5d6da5', '#9896bb']:
                        cell.font = Font(name=FONT_NAME, size=TITLE_SMALL, color="FFFFFF")
            
            row_num += 1
        
        ws.column_dimensions['A'].width = 8
        ws.column_dimensions['B'].width = 6
        for i in range(3, 8):
            ws.column_dimensions[chr(64+i)].width = 22
        
        # === Danh Sách Trường (Cố định bắt đầu từ H17) ===
        school_row = 17  # Cố định bắt đầu từ hàng 17, cột H
        
        ws[f'H{school_row}'] = "Danh Sách Trường"
        ws[f'H{school_row}'].font = Font(name=FONT_NAME, bold=True, size=TITLE_LARGE, color="FFFFFF")
        ws[f'H{school_row}'].fill = PatternFill(start_color="344979", end_color="344979", fill_type="solid")
        ws[f'H{school_row}'].alignment = Alignment(horizontal='center', vertical='center')
        ws.merge_cells(f'H{school_row}:J{school_row}')
        school_row += 1
        
        # Header
        ws[f'H{school_row}'] = "STT"
        ws[f'I{school_row}'] = "Tên Trường"
        ws[f'J{school_row}'] = "Tỉnh - TP"
        for col in ['H', 'I', 'J']:
            cell = ws[f'{col}{school_row}']
            cell.font = Font(name=FONT_NAME, bold=True, size=TITLE_NORMAL, color="FFFFFF")
            cell.fill = PatternFill(start_color="5D6DA5", end_color="5D6DA5", fill_type="solid")
            cell.alignment = Alignment(horizontal='center', vertical='center', wrap_text=False)
            cell.border = thin_border
        ws.row_dimensions[school_row].height = 40
        school_row += 1
        
        # Data
        for school_id, sname, prov, color_hex in schools_list:
            ws[f'H{school_row}'] = school_id
            cell_i = ws[f'I{school_row}']
            cell_i.value = sname
            cell_j = ws[f'J{school_row}']
            cell_j.value = prov
            
            # Font
            ws[f'H{school_row}'].font = Font(name=FONT_NAME, size=TITLE_SMALL)
            cell_i.font = Font(name=FONT_NAME, size=TITLE_SMALL, bold=True)  # Tên trường đậm
            cell_j.font = Font(name=FONT_NAME, size=TITLE_SMALL)
            
            # Alignment
            ws[f'H{school_row}'].alignment = Alignment(horizontal='center', vertical='center')
            cell_i.alignment = Alignment(horizontal='center', vertical='center', wrap_text=False)
            cell_j.alignment = Alignment(horizontal='center', vertical='center')
            
            # Border
            ws[f'H{school_row}'].border = thin_border
            cell_j.border = thin_border
            cell_i.border = thin_border
            
            # Tô màu trường
            fill = PatternFill(start_color=color_hex[1:], end_color=color_hex[1:], fill_type="solid")
            cell_i.fill = fill
            if color_hex.lower() in ['#344979', '#5d6da5', '#9896bb']:
                cell_i.font = Font(name=FONT_NAME, size=TITLE_SMALL, bold=True, color="FFFFFF")
            
            school_row += 1
        
        ws.column_dimensions['H'].width = 9
        ws.column_dimensions['I'].width = 35
        ws.column_dimensions['J'].width = 18
        
        # === Khung Giờ (Cố định bắt đầu từ A17) ===
        khung_gio_row = 17  # Cố định bắt đầu từ hàng 17, cột A
        
        ws[f'A{khung_gio_row}'] = "Khung Giờ"
        ws[f'A{khung_gio_row}'].font = Font(name=FONT_NAME, bold=True, size=TITLE_LARGE, color="FFFFFF")
        ws[f'A{khung_gio_row}'].fill = PatternFill(start_color="344979", end_color="344979", fill_type="solid")
        ws[f'A{khung_gio_row}'].alignment = Alignment(horizontal='center', vertical='center')
        khung_gio_title_row = khung_gio_row
        khung_gio_row += 1
        
        schools_dict = {}
        # Lưu color vào schools_dict từ schools_list
        for school_id, sname, prov, color_hex in schools_list:
            schools_dict[sname] = color_hex
        
        # Thêm các trường từ sessions_list nếu chưa có
        for session_id, school_id, school_name, session, slot_num, time_range in sessions_list:
            if (school_name or "N/A") not in schools_dict:
                schools_dict[school_name or "N/A"] = '#000000'
        
        schools_list_sorted = sorted(list(schools_dict.keys()))
        khung_gio_last_col = 2 + len(schools_list_sorted)
        ws.merge_cells(start_row=khung_gio_title_row, start_column=1, end_row=khung_gio_title_row, end_column=max(1, khung_gio_last_col))
        
        session_slot_pairs = {}
        for session_id, school_id, school_name, session, slot_num, time_range in sessions_list:
            key = (session, slot_num)
            if key not in session_slot_pairs:
                session_slot_pairs[key] = {}
            session_slot_pairs[key][school_name or "N/A"] = format_time_range_for_display(time_range)
        
        # Header
        ws[f'A{khung_gio_row}'] = "Buổi"
        ws[f'A{khung_gio_row}'].font = Font(name=FONT_NAME, bold=True, size=TITLE_NORMAL, color="FFFFFF")
        ws[f'A{khung_gio_row}'].fill = PatternFill(start_color="5D6DA5", end_color="5D6DA5", fill_type="solid")
        ws[f'A{khung_gio_row}'].alignment = Alignment(horizontal='center', vertical='center', wrap_text=False)
        ws[f'A{khung_gio_row}'].border = thin_border
        
        ws[f'B{khung_gio_row}'] = "Tiết"
        ws[f'B{khung_gio_row}'].font = Font(name=FONT_NAME, bold=True, size=TITLE_NORMAL, color="FFFFFF")
        ws[f'B{khung_gio_row}'].fill = PatternFill(start_color="5D6DA5", end_color="5D6DA5", fill_type="solid")
        ws[f'B{khung_gio_row}'].alignment = Alignment(horizontal='center', vertical='center', wrap_text=False)
        ws[f'B{khung_gio_row}'].border = thin_border
        
        for col_idx, school_name in enumerate(schools_list_sorted):
            cell = ws.cell(row=khung_gio_row, column=col_idx+3)
            cell.value = school_name
            # Tô màu header trường từ schools_dict
            school_color = schools_dict.get(school_name, '#000000')
            fill = PatternFill(start_color=school_color[1:], end_color=school_color[1:], fill_type="solid")
            cell.fill = fill
            cell.font = Font(name=FONT_NAME, bold=True, size=TITLE_NORMAL, color="FFFFFF")
            cell.alignment = Alignment(horizontal='center', vertical='center', wrap_text=False)
            cell.border = thin_border
            if school_color.lower() not in ['#000000', '#0000ff', '#9c27b0', '#8b4513', '#ff0000', '#00aa00']:
                cell.font = Font(name=FONT_NAME, bold=True, size=TITLE_NORMAL)
        
        ws.row_dimensions[khung_gio_row].height = 40
        
        khung_gio_row += 1
        
        # Data
        sorted_session_keys = sorted(
            session_slot_pairs.keys(),
            key=lambda x: (0 if x[0] == 'Sáng' else 1 if x[0] == 'Chiều' else 2, x[1])
        )
        for session, slot_num in sorted_session_keys:
            ws.column_dimensions['A'].width = 8
            ws.column_dimensions['B'].width = 6
            for col_idx, _ in enumerate(schools_list_sorted):
                col_letter = chr(67 + col_idx)
                ws.column_dimensions[col_letter].width = 25

            ws[f'A{khung_gio_row}'] = session.capitalize()  # Buổi viết hoa chữ cái đầu
            ws[f'A{khung_gio_row}'].font = Font(name=FONT_NAME, size=TITLE_SMALL, bold=True)  # Buổi đậm
            ws[f'A{khung_gio_row}'].alignment = Alignment(horizontal='center', vertical='center')
            ws[f'A{khung_gio_row}'].border = thin_border
            
            ws[f'B{khung_gio_row}'] = str(slot_num)
            ws[f'B{khung_gio_row}'].font = Font(name=FONT_NAME, size=TITLE_SMALL, bold=True)  # Tiết đậm
            ws[f'B{khung_gio_row}'].alignment = Alignment(horizontal='center', vertical='center')
            ws[f'B{khung_gio_row}'].border = thin_border
            
            for col_idx, school in enumerate(schools_list_sorted):
                time_val = session_slot_pairs[(session, slot_num)].get(school, "")
                cell = ws.cell(row=khung_gio_row, column=col_idx+3, value=time_val)
                cell.alignment = Alignment(horizontal='center', vertical='center')
                cell.border = thin_border
            
            khung_gio_row += 1
        
        
        # Đóng khung tất cả các cells có dữ liệu
        for row in ws.iter_rows(min_row=1, max_row=ws.max_row, min_col=1, max_col=ws.max_column):
            for cell in row:
                if cell.value is not None or cell.fill.start_color.rgb != '00000000':
                    if cell.border == Border():  # Nếu chưa có border
                        cell.border = thin_border
        
        # In đậm tất cả cells có dữ liệu
        for row in ws.iter_rows(min_row=1, max_row=ws.max_row, min_col=1, max_col=ws.max_column):
            for cell in row:
                if cell.value is not None:
                    current_size = cell.font.size or TITLE_SMALL
                    cell.font = Font(name=FONT_NAME, bold=True, size=current_size, color=cell.font.color or "000000")
        
        # Lưu file
        week_file_name = f"tuần {monday.strftime('%d-%m-%Y')}.xlsx"
        excel_path = os.path.join(EXCEL_DIR, week_file_name)
        # Cân đối chiều cao tất cả các hàng
        for row_idx in range(1, ws.max_row + 1):
            h = ws.row_dimensions[row_idx].height
            # Title rows (tiêu đề section): cao hơn
            cell_val = ws.cell(row=row_idx, column=1).value
            if cell_val in ("Lịch Dạy", "Danh Sách Trường", "Khung Giờ"):
                ws.row_dimensions[row_idx].height = 28
            elif cell_val == "Buổi":
                ws.row_dimensions[row_idx].height = 40
            else:
                ws.row_dimensions[row_idx].height = 24

        wb.save(excel_path)

        with open(excel_path, "rb") as excel_file:
            await update.message.reply_document(excel_file, filename=week_file_name, caption="📊 Dữ liệu tổng hợp (3 sheet: Lịch dạy, Trường, Khung giờ)", reply_markup=ReplyKeyboardRemove())
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}", reply_markup=ReplyKeyboardRemove())

async def _process_school_edit_field(update: Update, context: ContextTypes.DEFAULT_TYPE, input_str: str):
    """Xử lý sửa tên hoặc tỉnh của trường"""
    school_id = context.user_data.get('school_edit_id')
    field = context.user_data.get('school_edit_field')
    if not school_id or not field:
        await update.message.reply_text("❌ Lỗi: Không tìm thấy thông tin cần sửa")
        return

    try:
        conn = get_db_connection()
        cur = conn.cursor()
        if field == 'name':
            cur.execute("UPDATE schools SET name=%s WHERE id=%s;", (input_str.strip(), school_id))
            label = "Tên trường"
        elif field == 'province':
            cur.execute("UPDATE schools SET province=%s WHERE id=%s;", (input_str.strip(), school_id))
            label = "Tỉnh/TP"
        conn.commit()
        cur.close()
        conn.close()
        invalidate_schedule_cache()
        await schedule_delayed_backup(context, "Sửa trường")

        await update.message.reply_text(f"✅ Đã cập nhật {label} thành: {input_str.strip()}")
        context.user_data.pop('waiting_for_school_edit_field', None)
        context.user_data.pop('school_edit_field', None)
        context.user_data.pop('school_edit_id', None)
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}")

if __name__ == "__main__":
    token = os.getenv("TELEGRAM_TOKEN")
    app = ApplicationBuilder().token(token).build()

    # === HÀM TẠO CACHE ẢNH KHI BOT KHỞI ĐỘNG ===
    async def startup_create_cache(app):
        ensure_media_cache_table()

        # nếu file local còn tồn tại thì nạp lại vào RAM cho fallback nhanh
        row = get_media_cache("schedule_current_week")
        if row:
            file_id, file_unique_id, local_path, content_hash, updated_at = row
            if local_path and os.path.exists(local_path):
                image_cache.set_schedule_image(local_path)
                print("✅ Đã nạp cache ảnh lịch từ DB/local_path khi khởi động")
    
    # Đặt post_init callback để chạy startup
    app.post_init = startup_create_cache

    # Command handlers
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("ping", ping))
    app.add_handler(CommandHandler("backupnow", backup_now))
    app.add_handler(CommandHandler("schedule", show_full_schedule))
    app.add_handler(CommandHandler("exportschedule", export_schedule_excel))
    app.add_handler(CommandHandler("excel", export_all_excel))
    
    # User commands
    app.add_handler(CommandHandler("adduser", adduser))
    
    # School commands
    app.add_handler(CommandHandler("schools", schools))
    app.add_handler(CommandHandler("exportschools", export_schools_excel))
    app.add_handler(CommandHandler("addschool", addschool))
    app.add_handler(CommandHandler("delschool", delschool))
    
    # Session commands
    app.add_handler(CommandHandler("sessions", sessions))
    app.add_handler(CommandHandler("exportsessions", export_sessions_excel))
    app.add_handler(CommandHandler("addsession", addsession))
    app.add_handler(CommandHandler("delsession", delsession))
    
    # Schedule/Class commands
    app.add_handler(CommandHandler("addclass", addclass))
    app.add_handler(CommandHandler("editclass", editclass))
    app.add_handler(CommandHandler("delclass", delclass))
    
    # Callback handlers
    app.add_handler(CallbackQueryHandler(menu_callback))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^resend_message$"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^classes_filter:"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^delsession_"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^editsession_"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^addsession_"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^addclass_"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^user_"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^school_edit_name:"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^school_edit_province:"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^school_edit_color:"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^school_"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^slot_"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^session_"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^class_"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^subject_"))
    app.add_handler(CallbackQueryHandler(color_button_callback, pattern=r"^color:"))
    app.add_handler(CallbackQueryHandler(color_button_callback, pattern=r"^skip$"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^editclass_"))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^delclass_"))
    
    # Handler cho tất cả loại message
    app.add_handler(MessageHandler(filters.ALL, message_handler))
    
    print("Bot đã sẵn sàng. Gửi bất kỳ trong Telegram để xem menu.")
    app.run_polling()