"""Ambil file CSV/Excel stock dari topic Telegram (memakai akun Telegram Anda lewat Telethon), lalu simpan ke Neon.
Dijalankan terjadwal oleh GitHub Actions. Semua rahasia dibaca dari GitHub Secrets, tidak ada di kode ini.

  python main.py        -> proses file baru dari topic
  python main.py ids    -> tampilkan daftar grup dan topic beserta ID-nya
"""
import csv, io, math, os, re, sys
from datetime import date, datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import execute_values
from telethon.sessions import StringSession
from telethon.sync import TelegramClient

API_ID = int(os.environ.get('TELEGRAM_API_ID') or 0)
API_HASH = os.environ.get('TELEGRAM_API_HASH', '').strip()
SESSION = os.environ.get('TELEGRAM_SESSION', '').strip()
DB_URL = os.environ.get('DATABASE_URL', '').strip()
CHAT = os.environ.get('TELEGRAM_CHAT', '').strip()                 # ID grup (-100...) atau @username
TOPIC = os.environ.get('TELEGRAM_TOPIC_ID', '').strip()            # kosong = seluruh grup
ALLOWED = {x.strip() for x in os.environ.get('TELEGRAM_ALLOWED_USER_IDS', '').split(',') if x.strip()}
SHIFT = int(os.environ.get('DATE_SHIFT_DAYS') or 1)                # H+1
KEEP = int(os.environ.get('RETENTION_DAYS') or 30)                 # 0 = tidak dihapus
LOOKBACK = int(os.environ.get('LOOKBACK_DAYS') or 3)               # hanya cek pesan N hari terakhir
NOTIFY = os.environ.get('TELEGRAM_NOTIFY', '').strip() == '1'      # 1 = balas di topic sebagai akun Anda
MAX_BYTES = 50 * 1024 * 1024

SCHEMA = [
    """CREATE TABLE IF NOT EXISTS stock_raw (
        id SERIAL PRIMARY KEY, trx_id TEXT, tgl DATE NOT NULL,
        plant TEXT, site TEXT, sloc TEXT, sku TEXT NOT NULL,
        qty NUMERIC(15,3) NOT NULL DEFAULT 0, file_name TEXT,
        uploaded_at TIMESTAMPTZ DEFAULT now())""",
    'CREATE INDEX IF NOT EXISTS idx_stock_tgl ON stock_raw (tgl)',
    'CREATE INDEX IF NOT EXISTS idx_stock_tgl_sku ON stock_raw (tgl, sku)',
    """CREATE TABLE IF NOT EXISTS telegram_processed (
        chat TEXT NOT NULL, msg_id BIGINT NOT NULL, file_name TEXT, rows INT,
        processed_at TIMESTAMPTZ DEFAULT now(), PRIMARY KEY (chat, msg_id))""",
]


def clean(text):
    t = str(text)
    for secret in (SESSION, API_HASH, DB_URL):
        if secret:
            t = t.replace(secret, '***')
    return t


def decode(b):
    for enc in ('utf-8-sig', 'cp1252'):
        try:
            return b.decode(enc)
        except UnicodeDecodeError:
            pass
    return b.decode('latin-1')


def parse_date(s):
    """2026-12-09 atau 09/12/2026 00:00:00 (hari/bulan/tahun), lalu digeser SHIFT hari."""
    s = (s or '').strip()
    m = re.match(r'^(\d{4})-(\d{1,2})-(\d{1,2})', s)
    if m:
        y, mo, d = map(int, m.groups())
    else:
        m = re.match(r'^(\d{1,2})[/.\-](\d{1,2})[/.\-](\d{4})', s)
        if not m:
            return None
        d, mo, y = map(int, m.groups())
    try:
        return date(y, mo, d) + timedelta(days=SHIFT)
    except ValueError:
        return None


def cell_str(v):
    if v is None:
        return ''
    if isinstance(v, datetime):
        return v.strftime('%Y-%m-%d')
    if isinstance(v, date):
        return v.isoformat()
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def rows_from_csv(text):
    first = (text.splitlines() or [''])[0]
    delim = ';' if first.count(';') > first.count(',') else ','
    return csv.reader(io.StringIO(text), delimiter=delim)


def rows_from_xlsx(data):
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    try:
        for row in wb.worksheets[0].iter_rows(values_only=True):       # sheet pertama
            yield [cell_str(v) for v in row]
    finally:
        wb.close()


def extract(rows):
    """Kolom: 0 ID, 1 tanggal, 2 plant, 3 site, 4 storage, 5 SKU, 8 qty."""
    recs, dates = [], set()
    for c in rows:
        if len(c) < 9:
            continue
        try:
            qty = float(c[8].strip().replace(',', '.'))
        except ValueError:
            continue                                         # header / baris rusak
        tgl = parse_date(c[1])
        if not tgl or not math.isfinite(qty):
            continue
        recs.append((c[0].strip(), tgl, c[2].strip(), c[3].strip(), c[4].strip(), c[5].strip(), qty))
        dates.add(tgl)
    return recs, dates


def save(conn, chat, msg_id, name, recs, dates):
    with conn:                                               # satu transaksi: gagal = batal semua
        with conn.cursor() as cur:
            purged = 0
            if recs:
                cur.execute('DELETE FROM stock_raw WHERE tgl = ANY(%s)', (sorted(dates),))   # tanggal sama diganti
                execute_values(cur, 'INSERT INTO stock_raw (trx_id,tgl,plant,site,sloc,sku,qty,file_name) VALUES %s',
                               [r + (name,) for r in recs], page_size=2000)
                if KEEP > 0:
                    cur.execute('DELETE FROM stock_raw WHERE tgl < (SELECT MAX(tgl) FROM stock_raw) - %s', (KEEP - 1,))
                    purged = cur.rowcount
            cur.execute('INSERT INTO telegram_processed (chat, msg_id, file_name, rows) VALUES (%s,%s,%s,%s) '
                        'ON CONFLICT DO NOTHING', (chat, msg_id, name, len(recs)))
    return purged


def connect_db():
    conn = psycopg2.connect(DB_URL)
    with conn, conn.cursor() as cur:
        for q in SCHEMA:
            cur.execute(q)
    return conn


def get_entity(client):
    client.get_dialogs(limit=500)                            # mengisi cache supaya ID grup dikenali
    try:
        return client.get_entity(int(CHAT))
    except ValueError:
        return client.get_entity(CHAT)


def fetch_new(client, entity):
    """Pesan berisi file dalam LOOKBACK hari terakhir, urut dari yang terlama."""
    since = datetime.now(timezone.utc) - timedelta(days=LOOKBACK)
    kw = {'reply_to': int(TOPIC)} if TOPIC and TOPIC != '1' else {}
    out = []
    for m in client.iter_messages(entity, limit=500, **kw):
        if m.date < since:
            break
        if m.file:
            out.append(m)
    return list(reversed(out))


def handle(client, conn, entity, m):
    name = m.file.name or ''
    if not name.lower().endswith(('.csv', '.txt', '.xlsx')):
        return False                                         # bukan CSV: abaikan tanpa mencatat
    if ALLOWED and str(m.sender_id) not in ALLOWED:
        return False
    if (m.file.size or 0) > MAX_BYTES:
        print(f'Lewati {name}: lebih dari 50 MB')
        return False
    try:
        data = client.download_media(m, file=bytes)
        rows = rows_from_xlsx(data) if name.lower().endswith('.xlsx') else rows_from_csv(decode(data))
        recs, dates = extract(rows)
        purged = save(conn, CHAT, m.id, name, recs, dates)
        if recs:
            tgl = ', '.join(d.strftime('%d %b') for d in sorted(dates))
            note = f' ({purged} baris lama dihapus)' if purged else ''
            text = f'✅ {name}: {len(recs):,} baris tersimpan untuk {tgl}{note}'.replace(',', '.')
        else:
            text = f'⚠️ {name}: tidak ada baris data yang valid (qty harus di kolom ke-9, format CSV atau Excel .xlsx).'
        print(text)
    except Exception as e:
        print('ERROR', name, clean(e))
        text = None                                          # tidak dicatat, akan dicoba lagi di putaran berikutnya
    if NOTIFY and text:
        try:
            client.send_message(entity, text, reply_to=m.id)
        except Exception as e:
            print('Gagal membalas:', clean(e))
    return bool(text)


def show_ids(client):
    print('Grup dan channel pada akun ini:')
    for d in client.iter_dialogs(limit=500):
        if d.is_group or d.is_channel:
            forum = ' | punya topic' if getattr(d.entity, 'forum', False) else ''
            print(f'TELEGRAM_CHAT={d.id} | {d.name}{forum}')
    if CHAT:
        try:
            from telethon.tl.functions.channels import GetForumTopicsRequest
            r = client(GetForumTopicsRequest(channel=get_entity(client), offset_date=None,
                                             offset_id=0, offset_topic=0, limit=100))
            for t in r.topics:
                print(f'TELEGRAM_TOPIC_ID={t.id} | {t.title}')
        except Exception as e:
            print('Daftar topic tidak bisa diambil:', clean(e))


def run():
    need = [k for k, v in (('TELEGRAM_API_ID', API_ID), ('TELEGRAM_API_HASH', API_HASH), ('TELEGRAM_SESSION', SESSION)) if not v]
    if need:
        sys.exit('Secret belum diisi: ' + ', '.join(need))
    try:
        session = StringSession(SESSION)
    except ValueError:
        sys.exit('TELEGRAM_SESSION bukan string session Telethon (mungkin dibuat dengan Pyrogram atau salah tempel). Buat ulang dengan Telethon.')
    client = TelegramClient(session, API_ID, API_HASH)
    client.connect()
    try:
        if not client.is_user_authorized():
            sys.exit('Sesi Telegram tidak valid atau kedaluwarsa. Buat ulang TELEGRAM_SESSION.')
        if len(sys.argv) > 1 and sys.argv[1] == 'ids':
            return show_ids(client)
        need = [k for k, v in (('DATABASE_URL', DB_URL), ('TELEGRAM_CHAT', CHAT)) if not v]
        if need:
            sys.exit('Secret belum diisi: ' + ', '.join(need))
        entity = get_entity(client)
        msgs = fetch_new(client, entity)
        conn = connect_db()
        with conn.cursor() as cur:
            cur.execute('SELECT msg_id FROM telegram_processed WHERE chat = %s', (CHAT,))
            seen = {r[0] for r in cur.fetchall()}
        done = 0
        for m in msgs:
            if m.id not in seen:
                done += handle(client, conn, entity, m)
        print(f'Selesai. Pesan dicek: {len(msgs)}, file diproses: {done}')
    finally:
        client.disconnect()


if __name__ == '__main__':
    try:
        run()
    except SystemExit:
        raise
    except Exception as e:
        sys.exit(clean(e))
