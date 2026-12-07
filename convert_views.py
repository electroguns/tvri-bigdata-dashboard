"""
==============================================================================
PROGRAM KONVERSI VIEWS TVRI KE FULL INTEGER
==============================================================================
Program ini membaca berkas 'tvri_all_pages_news.json', memproses dan mengonversi
seluruh string metrik views (seperti '51 pembaca', '25.4rb pembaca', '1.5jt pembaca')
menjadi bilangan bulat penuh (Integer), lalu menyimpan hasilnya dengan mode
replace & overwrite ke 'konversi_tvri_all_pages_news.json'.
==============================================================================
"""

import json
import os
import re
import sys


def parse_views_to_int(views_raw):
    """
    Mengonversi string views ke full integer.
    
    Contoh:
    - '73 pembaca'     -> 73
    - '25.4rb pembaca' -> 25400
    - '1.5jt pembaca'  -> 1500000
    - 415              -> 415
    - None / ''        -> 0
    """
    if views_raw is None:
        return 0
    if isinstance(views_raw, (int, float)):
        return int(round(views_raw))
    
    val = str(views_raw).strip().lower()
    
    # Hapus kata-kata pendukung
    val = val.replace('pembaca', '').replace('views', '').replace('view', '').strip()
    
    # Deteksi jutaan (jt / juta / m)
    if 'jt' in val or 'juta' in val or 'm' in val:
        num_str = re.sub(r'[^0-9.,]', '', val).replace(',', '.')
        return int(round(float(num_str) * 1_000_000)) if num_str else 0
    
    # Deteksi ribuan (rb / ribu / k)
    elif 'rb' in val or 'ribu' in val or 'k' in val:
        num_str = re.sub(r'[^0-9.,]', '', val).replace(',', '.')
        return int(round(float(num_str) * 1_000)) if num_str else 0
    
    # Angka biasa
    else:
        num_str = re.sub(r'[^0-9]', '', val)
        return int(num_str) if num_str else 0


def convert_tvri_views(
    input_file="tvri_all_pages_news.json",
    output_file="konversi_tvri_all_pages_news.json"
):
    """
    Membaca input_file, mengonversi views menjadi full integer,
    dan melakukan replace & overwrite ke output_file.
    """
    if not os.path.exists(input_file):
        # Fallback ke tvri_all_pages_news.json jika tvri_news_pages.json tidak ada
        alt_input = "tvri_all_pages_news.json"
        if os.path.exists(alt_input):
            print(f"[INFO] '{input_file}' tidak ditemukan, beralih ke '{alt_input}'...")
            input_file = alt_input
        else:
            raise FileNotFoundError(f"[ERROR] Berkas sumber '{input_file}' tidak ditemukan!")
    
    print(f"[1/4] Membaca data mentah dari '{input_file}'...")
    with open(input_file, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    total_records = len(data)
    print(f"      Total data ditemukan: {total_records:,} artikel.")
    
    print("[2/4] Memproses konversi nilai views menjadi full integer...")
    converted_data = []
    sample_preview = []
    
    for idx, item in enumerate(data):
        raw_views = item.get("views")
        int_views = parse_views_to_int(raw_views)
        
        # Buat dictionary baru dengan mempertahankan seluruh key yang ada
        new_item = dict(item)
        new_item["views"] = int_views
        converted_data.append(new_item)
        
        # Simpan beberapa sampel awal untuk preview
        if idx < 5 or (isinstance(raw_views, str) and ('jt' in raw_views or 'rb' in raw_views) and len(sample_preview) < 8):
            sample_preview.append((raw_views, int_views, new_item.get("title", "")[:45]))
    
    print("[3/4] Sampel Hasil Konversi (Sebelum -> Sesudah):")
    for raw_v, int_v, title in sample_preview[:6]:
        print(f"      - '{raw_v}' -> {int_v:,} views | {title}...")
    
    # Validasi statistik ringkas
    all_int_views = [item["views"] for item in converted_data]
    non_int_count = sum(1 for v in all_int_views if not isinstance(v, int))
    total_views = sum(all_int_views)
    max_views = max(all_int_views) if all_int_views else 0
    min_views = min(all_int_views) if all_int_views else 0
    
    if non_int_count > 0:
        raise ValueError(f"[ERROR] Ditemukan {non_int_count} nilai yang gagal dikonversi ke integer!")
    
    print(f"[4/4] Menyimpan (Replace & Overwrite) ke '{output_file}'...")
    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(converted_data, f, indent=2, ensure_ascii=False)
    
    file_size_kb = os.path.getsize(output_file) / 1024
    print(f"\n[SUKSES] Berkas '{output_file}' berhasil diperbarui dari '{input_file}'!")
    print(f"         - Total Artikel   : {len(converted_data):,} baris")
    print(f"         - Total Views     : {total_views:,}")
    print(f"         - Min Views       : {min_views:,}")
    print(f"         - Max Views       : {max_views:,}")
    print(f"         - Ukuran Berkas   : {file_size_kb:,.2f} KB")
    print(f"         - Tipe Data views : 100% Full Integer")
    
    return converted_data


if __name__ == "__main__":
    # Izinkan custom input file via argumen CLI: python convert_views.py [input_file] [output_file]
    inp = sys.argv[1] if len(sys.argv) > 1 else "tvri_all_pages_news.json"
    out = sys.argv[2] if len(sys.argv) > 2 else "konversi_tvri_all_pages_news.json"
    convert_tvri_views(input_file=inp, output_file=out)
