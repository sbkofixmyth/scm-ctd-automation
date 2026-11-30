# ==============================================================================
# COOK-TO-DEMAND (CTD) ALL-IN-ONE PIPELINE (GITHUB ACTIONS EDITION)
# Single Spreadsheet Architecture: 02_CSY_DB_COOK_DEMAND
# Spreadsheet ID: 1S-OrWS_LmlNuE2K_THTmHwR51ITUfra0ViAATNdju18
# Fitur: Rolling 4-Week WAPE (Total Selisih / Total Aktual)
# ==============================================================================

import os
import json
import time
import random
import threading
from collections import deque, defaultdict
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
import gspread
from tqdm import tqdm

# ==============================================================================
# 1. KONFIGURASI UTAMA (ALL-IN-ONE SPREADSHEET)
# ==============================================================================
MAIN_SPREADSHEET_ID = "1S-OrWS_LmlNuE2K_THTmHwR51ITUfra0ViAATNdju18"  # 02_CSY_DB_COOK_DEMAND

RECIPE_SHEET_NAME   = "MASTER_RECIPE_CTD"
CTD_SHEET_NAME      = "CTD_RECIPE_ITEM"
MAPE_SHEET_NAME     = "CTD_MAPE_UPM"

SALES_ENDPOINT      = "https://api.runchise.com/api/public/sale_transactions/summaries"

# --- PENGATURAN RENTANG TANGGAL (OTOMATIS SENIN s.d. MINGGU PEKAN LALU) ---
WIB = timezone(timedelta(hours=7))
today_wib = datetime.now(WIB).date()

days_since_sunday = (today_wib.weekday() + 1) % 7
last_sunday       = today_wib - timedelta(days=7 if days_since_sunday == 0 else days_since_sunday)

END_DATE_OBJ      = last_sunday                      # Selalu hari MINGGU
START_DATE_OBJ    = END_DATE_OBJ - timedelta(days=6) # Selalu hari SENIN (7 hari penuh)

# --- PENGATURAN RATE LIMIT & BATCH WRITE ---
MAX_REQ_PER_MINUTE = 56
RATE_WINDOW_SEC    = 60.0
MAX_WORKERS        = 3
WRITE_CHUNK_SIZE   = 5000

LOCATIONS = [
    {"id": 6773,  "name": "Bakso Sedjahtera Antapani",       "default_brand": "Bakso Sedjahtera"},
    {"id": 6772,  "name": "Bakso Sedjahtera Arcamanik",      "default_brand": "Bakso Sedjahtera"},
    {"id": 6774,  "name": "Bakso Sedjahtera Cianjur",        "default_brand": "Bakso Sedjahtera"},
    {"id": 6776,  "name": "Bakso Sedjahtera Gedebage",       "default_brand": "Bakso Sedjahtera"},
    {"id": 6777,  "name": "Bakso Sedjahtera Cirebon",        "default_brand": "Bakso Sedjahtera"},
    {"id": 8772,  "name": "Bakso Sedjahtera Suci",           "default_brand": "Bakso Sedjahtera"},
    {"id": 8963,  "name": "Bakso Sedjahtera Kopo",           "default_brand": "Bakso Sedjahtera"},
    {"id": 10124, "name": "Bakso Sedjahtera Ciwastra",       "default_brand": "Bakso Sedjahtera"},
    {"id": 10405, "name": "Bakso Sedjahtera Batununggal",    "default_brand": "Bakso Sedjahtera"},
    {"id": 11406, "name": "Bakso Sedjahtera Tubagus Ismail", "default_brand": "Bakso Sedjahtera"},
    {"id": 11407, "name": "Bakso Sedjahtera Sarijadi",       "default_brand": "Bakso Sedjahtera"},
    {"id": 12224, "name": "Bakso Sedjahtera Mekarwangi",     "default_brand": "Bakso Sedjahtera"},
]

DAYS_INDONESIA = ["MINGGU", "SENIN", "SELASA", "RABU", "KAMIS", "JUMAT", "SABTU"]

# ==============================================================================
# 2. AUTENTIKASI GOOGLE SERVICE ACCOUNT (GITHUB SECRETS)
# ==============================================================================
print("🔐 [1/5] Melakukan autentikasi Google Service Account...")
gcp_sa_info = json.loads(os.environ["GCP_SA_KEY"])
gc = gspread.service_account_from_dict(gcp_sa_info)
API_KEY = os.environ["RUNCHISE_API_KEY"].strip()

HEADERS_API = {
    "Authorization": API_KEY,
    "Accept": "application/json",
    "Content-Type": "application/json",
}
print("   └─ ✅ Autentikasi berhasil!\n")

rate_lock = threading.Lock()
request_timestamps = deque()

def wait_for_rate_slot():
    while True:
        with rate_lock:
            now = time.monotonic()
            while request_timestamps and (now - request_timestamps[0]) >= RATE_WINDOW_SEC:
                request_timestamps.popleft()
            if len(request_timestamps) < MAX_REQ_PER_MINUTE:
                request_timestamps.append(now)
                return
            sleep_for = RATE_WINDOW_SEC - (now - request_timestamps[0]) + 0.15
        if sleep_for > 0:
            time.sleep(sleep_for)

def api_get_with_retry(url, max_retries=5):
    for attempt in range(max_retries):
        wait_for_rate_slot()
        try:
            resp = requests.get(url, headers=HEADERS_API, timeout=30)
            if resp.status_code == 200:
                return resp.json()
            elif resp.status_code == 429:
                retry_after = resp.headers.get("Retry-After")
                wait_s = float(retry_after) if (retry_after and retry_after.isdigit()) else (attempt + 1) * 12 + random.uniform(0.5, 2.0)
                print(f"   ⚠️ Runchise API 429. Tunggu {wait_s:.1f}s (Retry {attempt+1}/{max_retries})...", flush=True)
                time.sleep(wait_s)
            elif resp.status_code >= 500:
                wait_s = (2 ** attempt) + random.uniform(0.5, 1.5)
                time.sleep(wait_s)
            else:
                return None
        except Exception:
            if attempt == max_retries - 1:
                return None
            time.sleep((2 ** attempt) + random.uniform(0.5, 1.5))
    return None

def gspread_with_retry(func, *args, max_retries=5, **kwargs):
    for attempt in range(max_retries):
        try:
            return func(*args, **kwargs)
        except Exception as e:
            if attempt == max_retries - 1:
                raise e
            wait_s = (2 ** attempt) * 2 + random.uniform(0.5, 1.5)
            time.sleep(wait_s)

def norm_text(val):
    if val is None:
        return ""
    return " ".join(str(val).strip().lower().split())

def clean_num(val):
    if val is None or val == "":
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).strip()
    if s in ("-", "None", "null", "nan"):
        return 0.0
    if "." in s and "," in s:
        s = s.replace(".", "").replace(",", ".")
    elif "," in s:
        s = s.replace(",", ".")
    try:
        return float(s)
    except ValueError:
        return 0.0

# ==============================================================================
# 3. LOAD MASTER RECIPE DARI TAB 'MASTER_RECIPE_CTD'
# ==============================================================================
def load_master_recipe_map(sh_main):
    print(f"📖 [2/5] Memuat Master Recipe dari tab '{RECIPE_SHEET_NAME}'...")
    ws = sh_main.worksheet(RECIPE_SHEET_NAME)
    values = gspread_with_retry(ws.get_all_values)
    recipe_lookup = defaultdict(list)

    if len(values) < 2:
        return recipe_lookup

    headers = [str(h).strip().upper() for h in values[0]]
    required_cols = ["BRAND", "NAMA_MENU", "OPTION_SET", "ID_ITEM", "NAMA_ITEM", "GRAMASI", "SATUAN", "HPP_SATUAN"]
    missing = [c for c in required_cols if c not in headers]
    if missing:
        raise ValueError(f"❌ Kolom wajib tidak ditemukan di '{RECIPE_SHEET_NAME}': {missing}")

    idx = {col: headers.index(col) for col in required_cols}
    max_idx = max(idx.values())
    total_rows_loaded = 0

    for r in values[1:]:
        if len(r) <= max_idx:
            r = r + [""] * (max_idx + 1 - len(r))

        brand_raw  = str(r[idx["BRAND"]]).strip()
        menu_raw   = str(r[idx["NAMA_MENU"]]).strip()
        option_raw = str(r[idx["OPTION_SET"]]).strip() or "-"
        item_id    = str(r[idx["ID_ITEM"]]).strip()
        item_name  = str(r[idx["NAMA_ITEM"]]).strip()
        gramasi    = clean_num(r[idx["GRAMASI"]])
        satuan     = str(r[idx["SATUAN"]]).strip()
        hpp_unit   = clean_num(r[idx["HPP_SATUAN"]])

        if not brand_raw or not menu_raw or menu_raw == "-" or item_id in ("", "-"):
            continue

        key = (norm_text(brand_raw), norm_text(menu_raw), norm_text(option_raw))
        recipe_lookup[key].append({
            "item_id": item_id,
            "item_name": item_name,
            "gramasi": gramasi,
            "satuan": satuan,
            "hpp_unit": hpp_unit,
        })
        total_rows_loaded += 1

    print(f"   └─ ✅ Berhasil memuat {total_rows_loaded:,} baris resep.\n")
    return recipe_lookup

# ==============================================================================
# 4. TARIK TRANSAKSI PENJUALAN PER (OUTLET x HARI)
# ==============================================================================
def fetch_single_outlet_day(loc, date_str, live_counter, counter_lock):
    transactions = []
    last_id = None

    while True:
        url = (
            f"{SALES_ENDPOINT}?location_id={loc['id']}"
            f"&start_date={date_str}&end_date={date_str}"
            f"&show_sale_details=true&show_payments=false&show_sales_returns=true"
        )
        if last_id:
            url += f"&last_id={last_id}"

        res = api_get_with_retry(url)
        if not res:
            break

        data = res.get("data") or []
        if not data:
            break

        for trx in data:
            trx["_outlet_id"] = loc["id"]
            trx["_outlet_name"] = loc["name"]
            trx["_default_brand"] = loc["default_brand"]
            transactions.append(trx)

        with counter_lock:
            live_counter["trx"] += len(data)
            live_counter["req"] += 1

        new_last_id = data[-1].get("id")
        if not new_last_id or new_last_id == last_id:
            break
        last_id = new_last_id

    return loc["name"], date_str, transactions

# ==============================================================================
# 5. EVALUASI AKURASI UPM (ROLLING 4W WAPE TOTAL) -> TAB 'CTD_MAPE_UPM' (A:U)
# ==============================================================================
def _aggregate_upm_from_ctd_rows(rows):
    unique_hourly_sales = {}
    item_usage = defaultdict(float)
    item_meta = {}

    for r in rows:
        if len(r) < 17:
            continue
        tgl       = str(r[0]).strip()
        tipe_hari = str(r[1]).strip().upper()
        jam       = str(r[3]).strip()
        id_outlet = str(r[4]).strip()
        outlet    = str(r[5]).strip()
        id_item   = str(r[10]).strip()
        nama_item = str(r[11]).strip()
        tot_keb   = clean_num(r[13])
        satuan    = str(r[14]).strip()
        net_sales = clean_num(r[16])

        if not tgl or not id_outlet or not id_item or tipe_hari not in ("WEEKDAY", "WEEKEND"):
            continue

        sales_key = (id_outlet, tgl, jam)
        if sales_key not in unique_hourly_sales:
            unique_hourly_sales[sales_key] = (tipe_hari, net_sales)

        item_key = (id_outlet, tipe_hari, id_item)
        item_usage[item_key] += tot_keb
        item_meta[item_key] = (outlet, nama_item, satuan)

    sales_by_outlet_daytype = defaultdict(float)
    for (id_outlet, _, _), (tipe_hari, net_sales) in unique_hourly_sales.items():
        sales_by_outlet_daytype[(id_outlet, tipe_hari)] += net_sales

    upm_map = {}
    for item_key, total_keb in item_usage.items():
        id_outlet, tipe_hari, id_item = item_key
        total_sales = sales_by_outlet_daytype.get((id_outlet, tipe_hari), 0.0)
        upm_val = (total_keb / total_sales) * 1_000_000 if total_sales > 0 else 0.0
        outlet_name, nama_item, satuan = item_meta[item_key]
        upm_map[item_key] = {
            "upm": upm_val,
            "outlet": outlet_name,
            "nama_item": nama_item,
            "satuan": satuan,
        }

    return upm_map


def evaluate_and_save_mape_upm(sh_main, current_output_rows):
    print(f"📊 [4.5/5] Mengevaluasi akurasi UPM (Rolling 4W WAPE Total) -> '{MAPE_SHEET_NAME}'...")

    if not current_output_rows:
        return

    try:
        ws_prev = sh_main.worksheet(CTD_SHEET_NAME)
        prev_values = gspread_with_retry(ws_prev.get_all_values)
    except gspread.WorksheetNotFound:
        prev_values = []

    if len(prev_values) < 2:
        print(f"   └─ ℹ️ Belum ada data historis di '{CTD_SHEET_NAME}' sebagai baseline minggu lalu.\n")
        return

    prev_rows = prev_values[1:]
    prev_dates = sorted({str(r[0]).strip() for r in prev_rows if len(r) > 0 and str(r[0]).strip()})
    curr_dates = sorted({str(r[0]).strip() for r in current_output_rows if len(r) > 0 and str(r[0]).strip()})

    if not prev_dates or not curr_dates:
        return

    prev_period_str = f"{prev_dates[0]} s.d. {prev_dates[-1]}"
    curr_period_str = f"{curr_dates[0]} s.d. {curr_dates[-1]}"

    if prev_period_str == curr_period_str:
        print(f"   └─ ℹ️ Periode data sama ({curr_period_str}). Pergeseran Rolling 4W dilewati.\n")
        return

    prev_upm_map = _aggregate_upm_from_ctd_rows(prev_rows)
    curr_upm_map = _aggregate_upm_from_ctd_rows(current_output_rows)

    ape_results = {}

    for item_key, curr_info in curr_upm_map.items():
        upm_ini = curr_info["upm"]
        if upm_ini <= 0:
            continue

        prev_info = prev_upm_map.get(item_key)
        upm_lalu = prev_info["upm"] if prev_info else 0.0

        if upm_lalu <= 0:
            ape_val  = ""
            err_abs  = ""
            upm_base = ""
        else:
            err_abs  = round(abs(upm_ini - upm_lalu), 4)
            upm_base = round(upm_ini, 4)
            ape_val  = round((err_abs / upm_base) * 100, 2)

        ape_results[item_key] = {
            "ape": ape_val,
            "err_abs": err_abs,
            "upm_base": upm_base,
            "outlet": curr_info["outlet"],
            "nama_item": curr_info["nama_item"],
            "satuan": curr_info["satuan"],
        }

    try:
        ws_mape = sh_main.worksheet(MAPE_SHEET_NAME)
    except gspread.WorksheetNotFound:
        ws_mape = sh_main.add_worksheet(title=MAPE_SHEET_NAME, rows=2000, cols=26)

    existing_au = gspread_with_retry(ws_mape.get, "A1:U" + str(max(ws_mape.row_count, 2)))
    now_wib_str = datetime.now(WIB).strftime("%Y-%m-%d %H:%M:%S")

    headers_mape = [
        "LAST_UPDATED", "LATEST_PERIOD", "ID_OUTLET", "OUTLET", "TIPE_HARI",
        "ID_ITEM", "NAMA_ITEM", "SATUAN", "WAPE_4W",
        "CTD_MAPE_UPM_1", "CTD_MAPE_UPM_2", "CTD_MAPE_UPM_3", "CTD_MAPE_UPM_4",
        "ERR_1", "ERR_2", "ERR_3", "ERR_4",
        "UPM_1", "UPM_2", "UPM_3", "UPM_4"
    ]

    def _parse_optional_float(val):
        s = str(val).strip().replace("%", "")
        if s == "" or s.lower() in ("none", "null", "nan", "-"):
            return ""
        try:
            return float(s.replace(",", "."))
        except ValueError:
            return ""

    def _calc_wape_4w(errs, upms):
        pairs = [
            (e, u) for e, u in zip(errs, upms)
            if isinstance(e, (int, float)) and isinstance(u, (int, float)) and u > 0
        ]
        if not pairs:
            return ""
        tot_err = sum(p[0] for p in pairs)
        tot_upm = sum(p[1] for p in pairs)
        return round((tot_err / tot_upm) * 100, 2) if tot_upm > 0 else ""

    updated_rows = []
    seen_existing_keys = set()

    if len(existing_au) > 1:
        for row in existing_au[1:]:
            padded = (row + [""] * 21)[:21]
            if not any(str(c).strip() != "" for c in padded):
                continue

            row_latest_period = str(padded[1]).strip()
            id_outlet = str(padded[2]).strip()
            outlet    = str(padded[3]).strip()
            tipe_hari = str(padded[4]).strip().upper()
            id_item   = str(padded[5]).strip()
            nama_item = str(padded[6]).strip()
            satuan    = str(padded[7]).strip()

            m1_old = _parse_optional_float(padded[9])
            m2_old = _parse_optional_float(padded[10])
            m3_old = _parse_optional_float(padded[11])
            m4_old = _parse_optional_float(padded[12])

            e1_old = _parse_optional_float(padded[13])
            e2_old = _parse_optional_float(padded[14])
            e3_old = _parse_optional_float(padded[15])
            e4_old = _parse_optional_float(padded[16])

            u1_old = _parse_optional_float(padded[17])
            u2_old = _parse_optional_float(padded[18])
            u3_old = _parse_optional_float(padded[19])
            u4_old = _parse_optional_float(padded[20])

            item_key = (id_outlet, tipe_hari, id_item)
            seen_existing_keys.add(item_key)

            res_curr = ape_results.get(item_key)
            if res_curr:
                outlet    = res_curr["outlet"] or outlet
                nama_item = res_curr["nama_item"] or nama_item
                satuan    = res_curr["satuan"] or satuan
                ape_baru  = res_curr["ape"]
                err_baru  = res_curr["err_abs"]
                upm_baru  = res_curr["upm_base"]
            else:
                ape_baru, err_baru, upm_baru = "", "", ""

            if row_latest_period == curr_period_str:
                m1, m2, m3, m4 = ape_baru, m2_old, m3_old, m4_old
                e1, e2, e3, e4 = err_baru, e2_old, e3_old, e4_old
                u1, u2, u3, u4 = upm_baru, u2_old, u3_old, u4_old
            else:
                m1, m2, m3, m4 = ape_baru, m1_old, m2_old, m3_old
                e1, e2, e3, e4 = err_baru, e1_old, e2_old, e3_old
                u1, u2, u3, u4 = upm_baru, u1_old, u2_old, u3_old

            wape_4w = _calc_wape_4w((e1, e2, e3, e4), (u1, u2, u3, u4))

            updated_rows.append([
                now_wib_str, curr_period_str, id_outlet, outlet, tipe_hari,
                id_item, nama_item, satuan, wape_4w,
                m1, m2, m3, m4,
                e1, e2, e3, e4,
                u1, u2, u3, u4
            ])

    for item_key in sorted(ape_results.keys()):
        if item_key in seen_existing_keys:
            continue
        id_outlet, tipe_hari, id_item = item_key
        res_curr = ape_results[item_key]
        ape_baru = res_curr["ape"]
        err_baru = res_curr["err_abs"]
        upm_baru = res_curr["upm_base"]
        wape_4w  = ape_baru if isinstance(ape_baru, (int, float)) else ""

        updated_rows.append([
            now_wib_str, curr_period_str, id_outlet, res_curr["outlet"], tipe_hari,
            id_item, res_curr["nama_item"], res_curr["satuan"], wape_4w,
            ape_baru, "", "", "",
            err_baru, "", "", "",
            upm_baru, "", "", ""
        ])

    if ws_mape.row_count >= 2:
        gspread_with_retry(ws_mape.batch_clear, [f"A2:U{ws_mape.row_count}"])

    total_needed = len(updated_rows) + 1
    if total_needed > ws_mape.row_count:
        gspread_with_retry(ws_mape.add_rows, total_needed - ws_mape.row_count)

    gspread_with_retry(ws_mape.update, range_name="A1:U1", values=[headers_mape], value_input_option="USER_ENTERED")

    if updated_rows:
        total_chunks = (len(updated_rows) + WRITE_CHUNK_SIZE - 1) // WRITE_CHUNK_SIZE
        for chunk_idx in range(total_chunks):
            start_i = chunk_idx * WRITE_CHUNK_SIZE
            end_i   = min(start_i + WRITE_CHUNK_SIZE, len(updated_rows))
            gspread_with_retry(
                ws_mape.update,
                range_name=f"A{start_i + 2}:U{end_i + 1}",
                values=updated_rows[start_i:end_i],
                value_input_option="USER_ENTERED"
            )
            time.sleep(0.8)

    print(f"   └─ ✅ Evaluasi WAPE 4W tersimpan ke '{MAPE_SHEET_NAME}' ({prev_period_str} vs {curr_period_str}).\n")

# ==============================================================================
# 6. MAIN PIPELINE EXECUTION
# ==============================================================================
def run_ctd_pipeline():
    start_exec = time.time()
    start_str  = START_DATE_OBJ.strftime("%Y-%m-%d")
    end_str    = END_DATE_OBJ.strftime("%Y-%m-%d")

    print("🚀 ==================================================================")
    print("   COOK-TO-DEMAND (CTD) ALL-IN-ONE ENGINE")
    print(f"   Periode Tarik : {start_str} s.d. {end_str}")
    print("   ==================================================================\n")

    sh_main = gc.open_by_key(MAIN_SPREADSHEET_ID)
    recipe_lookup = load_master_recipe_map(sh_main)

    date_list = []
    cur_d = START_DATE_OBJ
    while cur_d <= END_DATE_OBJ:
        date_list.append(cur_d.strftime("%Y-%m-%d"))
        cur_d += timedelta(days=1)

    tasks = [(loc, d_str) for d_str in date_list for loc in LOCATIONS]
    print(f"📡 [3/5] Menarik data penjualan ({len(tasks)} batch)...")

    all_trx = []
    live_counter = {"trx": 0, "req": 0}
    counter_lock = threading.Lock()

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(fetch_single_outlet_day, loc, d_str, live_counter, counter_lock): (loc["name"], d_str)
            for loc, d_str in tasks
        }
        for fut in tqdm(as_completed(futures), total=len(futures), desc="Fetch Sales", unit="batch"):
            _, _, batch_trxs = fut.result()
            all_trx.extend(batch_trxs)

    print(f"   └─ ✅ Total {len(all_trx):,} struk transaksi berhasil ditarik.\n")

    print("🧮 [4/5] Mengagregasi data unik & menghitung kebutuhan resep + UPM...")
    hourly_net_sales = defaultdict(float)
    seen_trx_ids = set()
    unique_sales_qty = defaultdict(float)

    for trx in all_trx:
        status_trx = str(trx.get("status") or "").lower()
        if status_trx in ("void", "canceled", "cancelled", "refunded"):
            continue

        sales_time_raw = trx.get("sales_time")
        if not sales_time_raw:
            continue

        dt_obj = datetime.fromisoformat(sales_time_raw.replace("Z", "+00:00"))
        if dt_obj.tzinfo is not None:
            dt_obj = dt_obj.astimezone(WIB)

        tgl_str    = dt_obj.strftime("%Y-%m-%d")
        jam_bucket = dt_obj.strftime("%H:00")
        iso_idx    = dt_obj.isoweekday() % 7
        hari_str   = DAYS_INDONESIA[iso_idx]
        tipe_hari  = "WEEKEND" if iso_idx in (0, 6) else "WEEKDAY"

        outlet_id   = trx.get("_outlet_id", "")
        outlet_name = trx.get("_outlet_name", "")
        sub_brands  = trx.get("sub_brands") or []
        brand_name  = sub_brands[0].get("name") if sub_brands else trx.get("_default_brand", "Bakso Sedjahtera")

        trx_id = trx.get("id")
        if trx_id not in seen_trx_ids:
            seen_trx_ids.add(trx_id)
            hourly_net_sales[(tgl_str, jam_bucket, outlet_id)] += clean_num(trx.get("net_sales"))

        details = trx.get("sale_detail_transactions") or []
        for det in details:
            det_status = str(det.get("status") or "").lower()
            if det.get("is_void") is True or det_status in ("void", "canceled", "cancelled", "refunded"):
                continue

            menu_name = str(det.get("product_name") or "").strip()
            qty_menu  = clean_num(det.get("quantity"))
            if not menu_name or qty_menu <= 0:
                continue

            base_key = (tgl_str, tipe_hari, hari_str, jam_bucket, outlet_id, outlet_name, brand_name, menu_name, "-")
            unique_sales_qty[base_key] += qty_menu

            modifiers = det.get("sale_detail_modifiers") or []
            for mod in modifiers:
                opt_name = str(mod.get("product_name") or "").strip()
                mod_qty  = clean_num(mod.get("quantity"))
                if not opt_name or "tanpa" in opt_name.lower() or mod_qty <= 0:
                    continue

                total_opt_qty = qty_menu * mod_qty
                opt_key = (tgl_str, tipe_hari, hari_str, jam_bucket, outlet_id, outlet_name, brand_name, menu_name, opt_name)
                unique_sales_qty[opt_key] += total_opt_qty

    output_rows = []
    for key, qty_terjual in unique_sales_qty.items():
        tgl_str, tipe_hari, hari_str, jam_bucket, outlet_id, outlet_name, brand_name, menu_name, opt_name = key
        lookup_key = (norm_text(brand_name), norm_text(menu_name), norm_text(opt_name))

        recipe_components = recipe_lookup.get(lookup_key)
        if not recipe_components:
            continue

        net_sales_jam = hourly_net_sales.get((tgl_str, jam_bucket, outlet_id), 0.0)

        for comp in recipe_components:
            gramasi = comp["gramasi"]
            total_kebutuhan = round(qty_terjual * gramasi, 4)
            total_hpp = round(total_kebutuhan * comp["hpp_unit"], 2)
            upm_item = round((total_kebutuhan / net_sales_jam) * 1_000_000, 4) if net_sales_jam > 0 else 0.0

            output_rows.append([
                tgl_str, tipe_hari, hari_str, jam_bucket, outlet_id, outlet_name, brand_name,
                menu_name, opt_name, qty_terjual, comp["item_id"], comp["item_name"],
                gramasi, total_kebutuhan, comp["satuan"], total_hpp, round(net_sales_jam, 2), upm_item
            ])

    output_rows.sort(key=lambda r: (r[0], r[5], r[3], r[7], r[11]))
    print(f"   └─ ✅ Total baris bahan baku CTD terbentuk: {len(output_rows):,} baris.\n")

    evaluate_and_save_mape_upm(sh_main, output_rows)

    print(f"📤 [5/5] Menulis hasil ke '{CTD_SHEET_NAME}'...")
    try:
        ws_out = sh_main.worksheet(CTD_SHEET_NAME)
    except gspread.WorksheetNotFound:
        ws_out = sh_main.add_worksheet(title=CTD_SHEET_NAME, rows=max(len(output_rows) + 100, 1000), cols=26)

    headers_out = [
        "TANGGAL", "TIPE_HARI", "HARI", "JAM", "ID_OUTLET", "OUTLET", "BRAND",
        "NAMA_MENU", "OPTION_SET", "QTY_TERJUAL", "ID_ITEM", "NAMA_ITEM",
        "GRAMASI_RESEP", "TOTAL_KEBUTUHAN", "SATUAN", "TOTAL_HPP",
        "NET_SALES_JAM", "UPM_ITEM"
    ]

    if ws_out.row_count >= 2:
        gspread_with_retry(ws_out.batch_clear, [f"A2:R{ws_out.row_count}"])

    total_needed_rows = len(output_rows) + 1
    if total_needed_rows > ws_out.row_count:
        gspread_with_retry(ws_out.add_rows, total_needed_rows - ws_out.row_count)

    gspread_with_retry(ws_out.update, range_name="A1:R1", values=[headers_out], value_input_option="USER_ENTERED")

    if output_rows:
        total_chunks = (len(output_rows) + WRITE_CHUNK_SIZE - 1) // WRITE_CHUNK_SIZE
        for chunk_idx in range(total_chunks):
            start_i = chunk_idx * WRITE_CHUNK_SIZE
            end_i   = min(start_i + WRITE_CHUNK_SIZE, len(output_rows))
            gspread_with_retry(
                ws_out.update,
                range_name=f"A{start_i + 2}:R{end_i + 1}",
                values=output_rows[start_i:end_i],
                value_input_option="USER_ENTERED"
            )
            time.sleep(1.0)

    print(f"🎉 SELESAI DALAM {time.time() - start_exec:.1f} DETIK!")

if __name__ == "__main__":
    run_ctd_pipeline()
