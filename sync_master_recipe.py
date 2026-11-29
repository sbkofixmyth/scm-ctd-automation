# ==============================================================================
# MASTER RECIPE V38 (GITHUB ACTIONS / SERVICE ACCOUNT EDITION)
# Engine Sinkronisasi Resep Dinamis Runchise API -> 1 Tab 'MASTER_RECIPE_CTD' (Kolom A:H)
# ==============================================================================

import os
import json
import time
import threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
import gspread
from tqdm import tqdm

# ==============================================================================
# 1. AUTENTIKASI GOOGLE SERVICE ACCOUNT (GITHUB SECRETS)
# ==============================================================================
print("🔐 [1/4] Melakukan Autentikasi Google Service Account...")
gcp_sa_info = json.loads(os.environ["GCP_SA_KEY"])
gc = gspread.service_account_from_dict(gcp_sa_info)
RUNCHISE_API_KEY = os.environ["RUNCHISE_API_KEY"].strip()
print("   └─ ✅ Autentikasi Berhasil!\n")

# ==============================================================================
# 2. KONFIGURASI API, RATE LIMITER & GOOGLE SHEETS
# ==============================================================================
TARGET_SPREADSHEET_ID = "1S-OrWS_LmlNuE2K_THTmHwR51ITUfra0ViAATNdju18"  # 02_CSY_DB_COOK_DEMAND
TARGET_SHEET_NAME     = "MASTER_RECIPE_CTD"

MAX_REQ_PER_MINUTE = 56
RATE_WINDOW_SEC    = 60.0
MAX_WORKERS        = 5
WRITE_CHUNK_SIZE   = 5000

headers = {
    "Authorization": RUNCHISE_API_KEY,
    "Accept": "application/json",
    "X-Locale": "en"
}

rate_lock = threading.Lock()
request_timestamps = deque()

cache_lock = threading.Lock()
recipe_cache = {}
product_detail_cache = {}
option_set_cache = {}

BRAND_MAPPING = {
    6775: "Ayam Mirasa Dihati",        # Ayam Mirasa Dihati Pusat
    6773: "Seblak Bakso Mamah Acim",    # Seblak Bakso Mamah Acim Pusat
    6774: "Bakso Sedjahtera",           # Bakso Sedjahtera Cianjur
}

# ==============================================================================
# 3. HELPER FUNCTIONS (RATE-LIMITED & AUTO-RETRY)
# ==============================================================================
def wait_for_rate_slot():
    while True:
        with rate_lock:
            now = time.monotonic()
            while request_timestamps and (now - request_timestamps[0]) >= RATE_WINDOW_SEC:
                request_timestamps.popleft()

            if len(request_timestamps) < MAX_REQ_PER_MINUTE:
                request_timestamps.append(now)
                return

            sleep_for = RATE_WINDOW_SEC - (now - request_timestamps[0]) + 0.1

        if sleep_for > 0:
            time.sleep(sleep_for)

def fetch_json(url, max_retries=5):
    for attempt in range(max_retries):
        wait_for_rate_slot()
        try:
            res = requests.get(url, headers=headers, timeout=20)
            if res.status_code == 200:
                return res.json()

            if res.status_code == 429:
                retry_after = res.headers.get("Retry-After")
                wait_time = float(retry_after) if (retry_after and retry_after.isdigit()) else (attempt + 1) * 10
                print(f"   ⚠️ Runchise API 429 (Limit 60/mnt). Tunggu {wait_time:.0f} dtk sebelum retry...", flush=True)
                time.sleep(wait_time)
                continue

            if res.status_code >= 500:
                time.sleep((attempt + 1) * 3)
                continue

            return None
        except Exception:
            time.sleep((attempt + 1) * 2)

    return None

def raw_name(name):
    if name is None or str(name).strip() == "":
        return "-"
    return str(name).strip()

def get_recipe_id(obj):
    if not obj or not isinstance(obj, dict):
        return None
    if obj.get("recipe") and isinstance(obj["recipe"], dict) and obj["recipe"].get("id"):
        return obj["recipe"]["id"]
    if obj.get("recipe_id"):
        return obj["recipe_id"]
    if obj.get("recipes") and isinstance(obj["recipes"], list) and len(obj["recipes"]) > 0:
        if isinstance(obj["recipes"][0], dict) and obj["recipes"][0].get("id"):
            return obj["recipes"][0]["id"]
    return None

def get_product_detail(product_id, loc_id, fallback_obj=None):
    cache_key = f"{product_id}_{loc_id}"
    with cache_lock:
        if cache_key in product_detail_cache:
            return product_detail_cache[cache_key]

    if fallback_obj and isinstance(fallback_obj, dict):
        has_unit = bool(fallback_obj.get("product_unit") or fallback_obj.get("back_office_unit"))
        has_recipe_field = ("recipe" in fallback_obj or "recipes" in fallback_obj or "recipe_id" in fallback_obj)
        has_os_field = ("product_option_sets" in fallback_obj)
        if has_unit and has_recipe_field and has_os_field:
            with cache_lock:
                product_detail_cache[cache_key] = fallback_obj
            return fallback_obj

    url = f"https://api.runchise.com/api/public/products/{product_id}?location_id={loc_id}&include_variance=true"
    res = fetch_json(url)
    prod = res.get("product", res) if res else fallback_obj

    with cache_lock:
        product_detail_cache[cache_key] = prod
    return prod

def build_raw_catalog_map():
    print("📦 [2/4] Membangun Indeks Master Raw Materials Catalog...")
    raw_map = {}
    current_url = "https://api.runchise.com/api/public/products?item_per_page=100"

    while current_url:
        res = fetch_json(current_url)
        if not res or "products" not in res or not res["products"]:
            break

        for p in res["products"]:
            raw_map[str(p["id"])] = p
            if p.get("name"):
                raw_map[str(p["name"]).strip().lower()] = p

        current_url = res.get("paging", {}).get("next_page")

    print(f"   └─ ✅ Terindeks {len(raw_map)} item bahan baku murni.\n")
    return raw_map

def fetch_recipe_lines_raw(product_id, recipe_id, loc_id):
    cache_key = f"{product_id}_{recipe_id}_{loc_id}"
    with cache_lock:
        if cache_key in recipe_cache:
            return recipe_cache[cache_key]

    url = f"https://api.runchise.com/api/public/products/{product_id}/recipes/{recipe_id}?location_id={loc_id}"
    res = fetch_json(url)
    lines = []
    if res:
        rec = res.get("recipe", res)
        lines = rec.get("lines", []) or []

    with cache_lock:
        recipe_cache[cache_key] = lines
    return lines

# ==============================================================================
# 4. RECURSIVE ENGINE (MULTI-LEVEL BOM -> RAW/WIP ITEM)
# ==============================================================================
def resolve_ingredient_deep(ing_id, ing_name_raw, current_qty, loc_id, raw_catalog_map, line_unit_name=None, parent_l4_name="-", depth=1):
    cleaned_name = raw_name(ing_name_raw)

    is_assembly = cleaned_name.startswith("[")
    prefix_3 = cleaned_name.lstrip().lower()[:3]
    is_physical_coded = prefix_3 in {"(r)", "(w)", "(i)"}

    allow_recursion = is_assembly and not is_physical_coded and (depth <= 6)

    catalog_item = raw_catalog_map.get(str(ing_id)) or raw_catalog_map.get(cleaned_name.lower()) or {}
    p_detail = get_product_detail(ing_id, loc_id, fallback_obj=catalog_item if catalog_item else None)
    recipe_id = get_recipe_id(p_detail)

    if recipe_id and allow_recursion:
        sub_lines = fetch_recipe_lines_raw(ing_id, recipe_id, loc_id)
        if sub_lines and len(sub_lines) > 0:
            results = []
            for s_line in sub_lines:
                s_p = s_line.get("product") or s_line.get("ingredient") or {}
                s_id = str(s_p.get("id") or s_line.get("product_id") or "-")
                s_name = s_p.get("name") or s_line.get("name") or "-"
                s_unit = s_line.get("product_unit", {}).get("name") if isinstance(s_line.get("product_unit"), dict) else None

                raw_line_qty = float(s_line.get("quantity") or s_line.get("qty") or 0.0)
                s_qty = raw_line_qty * current_qty

                deeper_results = resolve_ingredient_deep(
                    s_id, s_name, s_qty, loc_id, raw_catalog_map,
                    line_unit_name=s_unit,
                    parent_l4_name=cleaned_name,
                    depth=depth + 1
                )
                results.extend(deeper_results)
            return results

    unit_name = line_unit_name
    if not unit_name or unit_name == "-":
        unit_obj = (p_detail.get("product_unit") if p_detail else {}) or (p_detail.get("back_office_unit") if p_detail else {}) or catalog_item.get("product_unit") or {}
        unit_name = unit_obj.get("name", "-")

    hpp = float((p_detail.get("internal_price") if p_detail else 0) or catalog_item.get("internal_price") or 0.0)

    return [{
        "assembly_wip": parent_l4_name,
        "id": str(ing_id),
        "name": cleaned_name,
        "qty": round(current_qty, 6),
        "unit": unit_name,
        "hpp": hpp,
    }]

# ==============================================================================
# 5. PRODUCT PROCESSOR PER MENU JUAL (OUTPUT RINGKAS 8 KOLOM)
# ==============================================================================
def process_single_product(p_simple, loc_id, brand_name, raw_catalog_map):
    results = []

    initial_name = raw_name(p_simple.get("name", "-"))
    if initial_name.lstrip().lower()[:3] in {"(r)", "(w)", "(i)"}:
        return []

    p_sell = get_product_detail(p_simple["id"], loc_id, fallback_obj=p_simple) or p_simple
    p_sell_id = str(p_sell.get("id", "-"))
    p_sell_name = raw_name(p_sell.get("name", "-"))

    if p_sell_name.lstrip().lower()[:3] in {"(r)", "(w)", "(i)"}:
        return []

    sell_price = float(p_sell.get("sell_price") or 0)
    direct_recipe_id = get_recipe_id(p_sell)
    option_sets = p_sell.get("product_option_sets") or []

    if direct_recipe_id:
        lines = fetch_recipe_lines_raw(p_sell_id, direct_recipe_id, loc_id)
        for line in lines:
            ing_p = line.get("product") or line.get("ingredient") or {}
            ing_id = str(ing_p.get("id") or line.get("product_id") or "-")
            ing_name = ing_p.get("name") or line.get("name") or "-"
            ing_qty = float(line.get("quantity") or line.get("qty") or 0.0)
            line_unit = line.get("product_unit", {}).get("name") if isinstance(line.get("product_unit"), dict) else None

            final_ingredients = resolve_ingredient_deep(
                ing_id, ing_name, ing_qty, loc_id, raw_catalog_map,
                line_unit_name=line_unit
            )
            for fi in final_ingredients:
                dedup_key = f"{brand_name}|{p_sell_id}|BASE|-|{fi['assembly_wip']}|{fi['id']}"
                row_8 = [
                    brand_name, p_sell_name, "-",
                    fi["id"], fi["name"], fi["qty"], fi["unit"], fi["hpp"]
                ]
                results.append((dedup_key, row_8))

    if option_sets:
        for pos in option_sets:
            os_id = pos.get("option_set_id") or (pos.get("option_set", {}).get("id"))
            if not os_id:
                continue

            with cache_lock:
                os_obj = option_set_cache.get(os_id)

            if not os_obj:
                os_res = fetch_json(f"https://api.runchise.com/api/public/option_sets/{os_id}")
                os_obj = os_res.get("option_set") if os_res else None
                if os_obj:
                    with cache_lock:
                        option_set_cache[os_id] = os_obj

            if not os_obj:
                continue

            os_group_name = os_obj.get("name", "-")
            options = os_obj.get("option_set_options") or []

            for opt in options:
                sub_prod = opt.get("product") or {}
                sub_prod_id = str(sub_prod.get("id") or opt.get("product_id") or "")
                sub_prod_name = raw_name(sub_prod.get("name") or "-")
                req_qty_l3 = float(opt.get("quantity") or 1.0)

                if "tanpa" in sub_prod_name.lower() or not sub_prod_id:
                    continue

                p_sub = get_product_detail(sub_prod_id, loc_id, fallback_obj=sub_prod) or sub_prod
                recipe_id_l3 = get_recipe_id(p_sub) or get_recipe_id(sub_prod)

                if recipe_id_l3:
                    lines = fetch_recipe_lines_raw(sub_prod_id, recipe_id_l3, loc_id)
                    for line in lines:
                        ing_p = line.get("product") or line.get("ingredient") or {}
                        ing_id = str(ing_p.get("id") or line.get("product_id") or "-")
                        ing_name = ing_p.get("name") or line.get("name") or "-"
                        ing_qty_l4 = float(line.get("quantity") or line.get("qty") or 0.0) * req_qty_l3
                        line_unit = line.get("product_unit", {}).get("name") if isinstance(line.get("product_unit"), dict) else None

                        final_ingredients = resolve_ingredient_deep(
                            ing_id, ing_name, ing_qty_l4, loc_id, raw_catalog_map,
                            line_unit_name=line_unit
                        )
                        for fi in final_ingredients:
                            dedup_key = f"{brand_name}|{p_sell_id}|{os_group_name}|{sub_prod_name}|{fi['assembly_wip']}|{fi['id']}"
                            row_8 = [
                                brand_name, p_sell_name, sub_prod_name,
                                fi["id"], fi["name"], fi["qty"], fi["unit"], fi["hpp"]
                            ]
                            results.append((dedup_key, row_8))
                else:
                    catalog_item = raw_catalog_map.get(sub_prod_id) or raw_catalog_map.get(sub_prod_name.lower()) or {}
                    hpp = float(p_sub.get("internal_price") or catalog_item.get("internal_price") or 0.0)
                    unit_obj = p_sub.get("product_unit") or p_sub.get("back_office_unit") or catalog_item.get("product_unit") or {}
                    unit = unit_obj.get("name", "-")

                    dedup_key = f"{brand_name}|{p_sell_id}|{os_group_name}|{sub_prod_name}|-|{sub_prod_id}"
                    row_8 = [
                        brand_name, p_sell_name, sub_prod_name,
                        sub_prod_id, sub_prod_name, round(req_qty_l3, 6), unit, hpp
                    ]
                    results.append((dedup_key, row_8))

    elif not direct_recipe_id and sell_price > 0:
        catalog_item = raw_catalog_map.get(p_sell_id) or raw_catalog_map.get(p_sell_name.lower()) or {}
        hpp = float(p_sell.get("internal_price") or catalog_item.get("internal_price") or 0.0)
        unit_obj = p_sell.get("product_unit") or p_sell.get("back_office_unit") or catalog_item.get("product_unit") or {}
        unit = unit_obj.get("name", "-")

        dedup_key = f"{brand_name}|{p_sell_id}|DIRECT|-|{p_sell_id}"
        row_8 = [
            brand_name, p_sell_name, "-",
            p_sell_id, p_sell_name, 1.0, unit, hpp
        ]
        results.append((dedup_key, row_8))

    return results

# ==============================================================================
# 6. MAIN EXECUTION
# ==============================================================================
def main():
    start_ts = time.time()
    print("🚀 ========================================================")
    print("   MASTER RECIPE SYNC V38 -> 'MASTER_RECIPE_CTD' (8 KOLOM)")
    print("   ========================================================\n")

    raw_catalog_map = build_raw_catalog_map()

    print("📡 [3/4] Mengambil Daftar Produk Lokasi Target...")
    loc_url = "https://api.runchise.com/api/public/locations?item_per_page=100"
    loc_res = fetch_json(loc_url)
    locations = loc_res.get("locations", []) if loc_res else []

    target_locations = [loc for loc in locations if int(loc.get("id", 0)) in BRAND_MAPPING]
    print(f"   └─ ✅ Ditemukan {len(target_locations)} Brand Target.\n")

    all_compact_rows = []
    seen_keys = set()
    total_items_scanned = 0

    for idx, loc in enumerate(target_locations, 1):
        loc_id = int(loc["id"])
        brand_name = BRAND_MAPPING.get(loc_id)

        outlet_products = []
        current_url = f"https://api.runchise.com/api/public/products?location_id={loc_id}&item_per_page=100&include_variance=true"

        while current_url:
            res = fetch_json(current_url)
            if not res or "products" not in res or not res["products"]:
                break

            for p in res["products"]:
                if str(p.get("status") or "").lower() == "activated":
                    p_prefix = raw_name(p.get("name", "-")).lstrip().lower()[:3]
                    if p_prefix in {"(r)", "(w)", "(i)"}:
                        continue
                    outlet_products.append(p)

            current_url = res.get("paging", {}).get("next_page")

        total_items_scanned += len(outlet_products)

        if outlet_products:
            with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                futures = [
                    executor.submit(process_single_product, p_simple, loc_id, brand_name, raw_catalog_map)
                    for p_simple in outlet_products
                ]
                for future in tqdm(as_completed(futures), total=len(futures), desc=f"[{idx}/{len(target_locations)}] {brand_name}", unit="menu"):
                    for dedup_key, row_8 in future.result():
                        if dedup_key not in seen_keys:
                            seen_keys.add(dedup_key)
                            all_compact_rows.append(row_8)

    all_compact_rows.sort(key=lambda r: (r[0], r[1], r[2], r[4]))
    print(f"\n✨ ✅ Total Baris Resep Ringkas: {len(all_compact_rows):,} baris.\n")

    print(f"📤 [4/4] Menulis Data ke '{TARGET_SHEET_NAME}' (Kolom A:H)...")
    sh = gc.open_by_key(TARGET_SPREADSHEET_ID)
    try:
        ws = sh.worksheet(TARGET_SHEET_NAME)
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(title=TARGET_SHEET_NAME, rows=max(len(all_compact_rows) + 100, 1000), cols=15)

    headers_ctd = [
        "BRAND", "NAMA_MENU", "OPTION_SET",
        "ID_ITEM", "NAMA_ITEM", "GRAMASI", "SATUAN", "HPP_SATUAN"
    ]

    def gspread_retry(func, *args, max_retries=5, **kwargs):
        for attempt in range(max_retries):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                if attempt == max_retries - 1:
                    raise e
                time.sleep((attempt + 1) * 5)

    if ws.row_count >= 2:
        gspread_retry(ws.batch_clear, [f"A2:H{ws.row_count}"])

    total_needed = len(all_compact_rows) + 1
    if total_needed > ws.row_count:
        gspread_retry(ws.add_rows, total_needed - ws.row_count)

    gspread_retry(ws.update, range_name="A1:H1", values=[headers_ctd], value_input_option="USER_ENTERED")

    if all_compact_rows:
        total_chunks = (len(all_compact_rows) + WRITE_CHUNK_SIZE - 1) // WRITE_CHUNK_SIZE
        for chunk_idx in range(total_chunks):
            start_i = chunk_idx * WRITE_CHUNK_SIZE
            end_i   = min(start_i + WRITE_CHUNK_SIZE, len(all_compact_rows))
            gspread_retry(
                ws.update,
                range_name=f"A{start_i + 2}:H{end_i + 1}",
                values=all_compact_rows[start_i:end_i],
                value_input_option="USER_ENTERED"
            )
            time.sleep(1.0)

    print(f"🎉 SELESAI DALAM {time.time() - start_ts:.1f} DETIK!")

if __name__ == "__main__":
    main()
