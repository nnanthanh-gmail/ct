# C✧T Bot - Hệ Thống Quản Lý Lịch Dạy

Bot Telegram tự động hóa quản lý lịch giảng dạy cho giáo viên và trường học, hỗ trợ đa trường với database PostgreSQL.

## Tính Năng Chính

### 📚 Quản Lý Trường Học
- Thêm/xóa/sửa thông tin trường học
- Phân biệt trường theo tỉnh/thành phố
- Gán mã màu riêng cho từng trường

### 📅 Quản Lý Lịch Dạy
- Xem lịch theo tuần/ngày
- Tạo lịch tự động từ tuần trước
- Export lịch dạng Excel và hình ảnh
- Hiển thị trực quan với bảng màu

### 🏫 Quản Lý Lớp & Môn Học
- Tổ chức lớp học theo từng trường
- Quản lý danh sách môn học chung
- Cấu hình khung giờ học linh hoạt (buổi sáng/chiều)

### 👥 Phân Quyền Người Dùng
- Admin: toàn quyền quản lý hệ thống
- User: xem lịch và thêm lịch dạy cá nhân

## Công Nghệ

- **Backend**: Python 3.10, python-telegram-bot
- **Database**: PostgreSQL 15
- **Container**: Docker, Docker Compose
- **Data Processing**: pandas, openpyxl, matplotlib
- **Connection Pool**: psycopg2-binary

## Cài Đặt

### Yêu Cầu
- Docker & Docker Compose
- Telegram Bot Token (từ [@BotFather](https://t.me/BotFather))

### Triển Khai

1. Clone repository và cấu hình:
```bash
git clone <repository-url>
cd ct_bot
cp .env.example .env
```

2. Cấu hình file `.env`:
```env
TELEGRAM_TOKEN=your_bot_token_here
DB_NAME=ct
DB_USER=ct
DB_PASSWORD=your_secure_password
DB_HOST=ct
DB_PORT=5432
```

3. Khởi động services:
```bash
docker-compose up -d --build
```

4. Kiểm tra trạng thái:
```bash
docker ps
docker logs -f ct_bot
```

## Quản Lý

### Backup Dữ Liệu
```bash
# Dừng service
docker-compose down

# Backup toàn bộ thư mục
tar -cvzf ct_bot_backup_$(date +%Y%m%d).tar.gz ct_bot/
```

### Restore Dữ Liệu
```bash
# Giải nén backup
tar -xvzf ct_bot_backup_*.tar.gz

# Khởi động lại
cd ct_bot
docker-compose up -d
```

### Khắc Phục Sự Cố

**Lỗi kết nối database:**
```bash
docker-compose restart bot
```

**Kiểm tra database:**
```bash
# Liệt kê bảng
docker exec -it ct psql -U ct -d ct -c "\dt"

# Xem dữ liệu
docker exec -it ct psql -U ct -d ct -c "SELECT * FROM schools;"
```

**Reset database hoàn toàn:**
```bash
docker-compose down
sudo rm -rf postgres_data/
docker-compose up -d
```

## Cấu Trúc Database

- `users`: Thông tin người dùng và phân quyền
- `schools`: Danh sách trường học
- `classes`: Lớp học theo từng trường
- `subjects`: Môn học dùng chung
- `school_slots`: Khung giờ học theo trường
- `schedules`: Lịch dạy chi tiết
- `messages`: Log tin nhắn người dùng

## Bảo Mật

⚠️ **Quan trọng**: 
- File `.env` chứa thông tin nhạy cảm, không commit lên repository
- Đổi mật khẩu database mặc định trong production
- File `init.sql` chứa user ID cá nhân, sử dụng `init.sql.example` làm template

## License

MIT License