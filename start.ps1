# ==============================================================================
# SCRIPT OTOMATISASI PIPELINE & ONLINE LAUNCHER - BIG DATA LPP TVRI
# 1. Konfirmasi IP MongoDB Atlas
# 2. Menjalankan 01, 02, 03, 04 berurutan tanpa IDE & menyimpan outputnya
# 3. Sinkronisasi output aman ke GitHub -> Streamlit Share
# 4. Langsung membuka https://tvri-bigdata-dashboard.streamlit.app/
# ==============================================================================

[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8

Set-Location -Path $PSScriptRoot
$ONLINE_URL = "https://tvri-bigdata-dashboard.streamlit.app/"

Write-Host "==============================================================" -ForegroundColor Cyan
Write-Host "   TVRI BIG DATA ONLINE LAUNCHER (01 -> 02 -> 03 -> 04)       " -ForegroundColor Cyan
Write-Host "   Target: https://tvri-bigdata-dashboard.streamlit.app/      " -ForegroundColor Cyan
Write-Host "==============================================================" -ForegroundColor Cyan
Write-Host ""

# Gunakan Python dari Virtual Environment (.venv) bila tersedia
$pyExe = if (Test-Path ".\.venv\Scripts\python.exe") { ".\.venv\Scripts\python.exe" } else { "python" }
if (-not (Get-Command $pyExe -ErrorAction SilentlyContinue)) {
    Write-Host "[ERROR] Python (.venv atau global) tidak ditemukan." -ForegroundColor Red
    exit 1
}
Write-Host "[ENV] Menggunakan Python: $pyExe" -ForegroundColor Gray

# Cek IP Publik saat ini untuk memudahkan pengecekan whitelist MongoDB Atlas
Write-Host "[INFO] Mendeteksi IP publik perangkat Anda saat ini..." -ForegroundColor Gray
$publicIp = & $pyExe -c "from config import get_current_public_ip; print(get_current_public_ip())" 2>$null
if ([string]::IsNullOrWhiteSpace($publicIp)) {
    $publicIp = "tidak terdeteksi"
}

Write-Host "IP Publik Anda saat ini : " -NoNewline
Write-Host "$publicIp" -ForegroundColor Yellow
Write-Host ""
Write-Host "Pastikan IP di atas sudah ditambahkan ke menu 'Network Access'" -ForegroundColor White
Write-Host "di MongoDB Atlas agar Notebook 02 dapat melakukan sinkronisasi data." -ForegroundColor White
Write-Host ""

# Konfirmasi MongoDB IP Whitelist sebelum memulai
$konfirmasi = Read-Host "Apakah Anda sudah memasukkan IP ke MongoDB Atlas? (y/n)"
if ($konfirmasi.Trim().ToLower() -notin @("y", "ya", "yes")) {
    Write-Host ""
    Write-Host "[DIBATALKAN] Eksekusi pipeline tidak dilanjutkan." -ForegroundColor Yellow
    Write-Host "Silakan masukkan IP ($publicIp) ke MongoDB Atlas terlebih dahulu," -ForegroundColor Yellow
    Write-Host "lalu jalankan kembali .\start.ps1." -ForegroundColor Yellow
    exit 0
}

Write-Host ""
Write-Host "[MULAI] Menjalankan seluruh notebook secara berurutan..." -ForegroundColor Green
Write-Host "        Output dan grafik akan disimpan otomatis ke dalam masing-masing file .ipynb." -ForegroundColor Gray
Write-Host ""

# Buat skrip Python sementara di folder TEMP untuk mengeksekusi notebook via Jupyter Kernel
$tempRunner = Join-Path $env:TEMP "tvri_run_notebooks_$([guid]::NewGuid().ToString('N')).py"

$pythonCode = @'
import os
import sys
import time
import subprocess
import nbformat
from jupyter_client import KernelManager

WORKDIR = os.getcwd()
NOTEBOOKS = [
    "01_exploration.ipynb",
    "02_pyspark_transform.ipynb",
    "03_etl_validation.ipynb",
    "04_deep_dive_analytics.ipynb",
]

def run_notebook(nb_path):
    if not os.path.exists(nb_path):
        print(f"[ERROR] File '{nb_path}' tidak ditemukan.")
        return 1

    print("=" * 62, flush=True)
    print(f"[MENJALANKAN] {nb_path}", flush=True)
    print("=" * 62, flush=True)

    nb = nbformat.read(nb_path, as_version=4)

    km = KernelManager(kernel_name="python3")
    km.start_kernel(cwd=WORKDIR, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    kc = km.client()
    kc.start_channels()
    kc.wait_for_ready(timeout=60)

    exec_cnt = 1
    errors_found = 0
    t_start = time.time()

    try:
        code_cells = [c for c in nb.cells if c.cell_type == "code"]
        total_cells = len(code_cells)

        for idx, cell in enumerate(nb.cells):
            if cell.cell_type != "code":
                continue

            cell.outputs = []
            cell.execution_count = exec_cnt

            msg_id = kc.execute(cell.source)
            while True:
                try:
                    msg = kc.get_iopub_msg(timeout=300)
                except Exception as e:
                    print(f"  [TIMEOUT] Cell {idx} (In[{exec_cnt}]): {e}", flush=True)
                    errors_found += 1
                    break

                if msg["parent_header"].get("msg_id") != msg_id:
                    continue

                msg_type = msg["msg_type"]
                content = msg["content"]

                if msg_type == "status" and content.get("execution_state") == "idle":
                    break
                elif msg_type == "stream":
                    if cell.outputs and cell.outputs[-1].output_type == "stream" and cell.outputs[-1].name == content["name"]:
                        cell.outputs[-1].text += content["text"]
                    else:
                        cell.outputs.append(nbformat.v4.new_output(
                            output_type="stream",
                            name=content["name"],
                            text=content["text"]
                        ))
                elif msg_type == "display_data":
                    cell.outputs.append(nbformat.v4.new_output(
                        output_type="display_data",
                        data=content["data"],
                        metadata=content.get("metadata", {})
                    ))
                elif msg_type == "execute_result":
                    cell.outputs.append(nbformat.v4.new_output(
                        output_type="execute_result",
                        data=content["data"],
                        metadata=content.get("metadata", {}),
                        execution_count=content["execution_count"]
                    ))
                elif msg_type == "error":
                    errors_found += 1
                    cell.outputs.append(nbformat.v4.new_output(
                        output_type="error",
                        ename=content["ename"],
                        evalue=content["evalue"],
                        traceback=content["traceback"]
                    ))
                    print(f"  [ERROR] Cell In[{exec_cnt}]: {content['ename']}: {content['evalue']}", flush=True)

            status_lbl = "OK" if not any(o.get("output_type") == "error" for o in cell.outputs) else "ERROR"
            print(f"  -> Progress [{exec_cnt}/{total_cells}] In[{exec_cnt}]: {status_lbl} ({len(cell.outputs)} output)", flush=True)
            exec_cnt += 1
    finally:
        kc.stop_channels()
        km.shutdown_kernel(now=True)

    nbformat.write(nb, nb_path)
    elapsed = time.time() - t_start
    print(f"[SELESAI] {nb_path} dalam {elapsed:.2f} detik | Error: {errors_found}\n", flush=True)
    return errors_found

def main():
    t_all = time.time()
    for nb_name in NOTEBOOKS:
        err = run_notebook(nb_name)
        if err > 0:
            print(f"[GAGAL] Eksekusi dihentikan karena terdapat error pada '{nb_name}'.", flush=True)
            sys.exit(1)

    total_time = time.time() - t_all
    print("=" * 62, flush=True)
    print(f"[SUKSES TOTAL] Seluruh notebook (01, 02, 03, 04) selesai dalam {total_time:.2f} detik!", flush=True)
    print("Saat Anda membuka kembali file .ipynb, seluruh output & grafik sudah tersimpan.", flush=True)
    print("=" * 62, flush=True)

if __name__ == "__main__":
    main()
'@

try {
    Set-Content -Path $tempRunner -Value $pythonCode -Encoding UTF8
    & $pyExe $tempRunner
    $exitCode = $LASTEXITCODE
}
finally {
    if (Test-Path $tempRunner) {
        Remove-Item $tempRunner -Force -ErrorAction SilentlyContinue
    }
}

Write-Host ""
if ($exitCode -eq 0) {
    Write-Host "Pipeline selesai dijalankan dengan sukses." -ForegroundColor Green
    Write-Host ""

    # Samarkan IP publik di output Notebook 02 agar aman sebelum disinkronkan ke GitHub
    if ($publicIp -and $publicIp -ne "tidak terdeteksi") {
        & $pyExe -c "import pathlib; p = pathlib.Path('02_pyspark_transform.ipynb'); t = p.read_text(encoding='utf-8'); p.write_text(t.replace('$publicIp', 'disamarkan untuk keamanan'), encoding='utf-8')" 2>$null
    }

    # Sinkronisasi otomatis output terbaru ke GitHub agar Streamlit Online terbarui
    if ((Get-Command git -ErrorAction SilentlyContinue) -and (Test-Path ".git")) {
        Write-Host "[GITHUB] Memeriksa pembaruan output untuk disinkronkan ke Streamlit Online..." -ForegroundColor Cyan
        if (Test-Path ".git\index.lock") {
            Remove-Item ".git\index.lock" -Force -ErrorAction SilentlyContinue
        }

        git add 01_exploration.ipynb 02_pyspark_transform.ipynb 03_etl_validation.ipynb 04_deep_dive_analytics.ipynb cleaned_tvri_news.json cleaned_tvri_news.csv *.parquet *.png 2>$null
        git diff --cached --quiet
        if ($LASTEXITCODE -ne 0) {
            $ts = Get-Date -Format "yyyy-MM-dd HH:mm"
            git commit -m "Auto-update pipeline outputs ($ts)" | Out-Null
            git push origin main
            if ($LASTEXITCODE -eq 0) {
                Write-Host "[GITHUB] Output terbaru berhasil di-push ke GitHub!" -ForegroundColor Green
            } else {
                Write-Host "[PERINGATAN] Gagal push ke GitHub. Dashboard online akan memakai versi commit terakhir." -ForegroundColor Yellow
            }
        } else {
            Write-Host "[GITHUB] Seluruh output di GitHub sudah versi terbaru (tidak ada perubahan)." -ForegroundColor Gray
        }
        Write-Host ""
    }

    # Hentikan sisa proses Streamlit lokal di port 8501 bila ada (fokus penuh ke versi online)
    $existingConns = Get-NetTCPConnection -LocalPort 8501 -State Listen -ErrorAction SilentlyContinue
    if ($existingConns) {
        $existingConns | ForEach-Object {
            Stop-Process -Id $_.OwningProcess -Force -ErrorAction SilentlyContinue
        }
    }

    Write-Host "[ONLINE] Membuka Dashboard Streamlit Online di browser..." -ForegroundColor Cyan
    Write-Host "         URL: $ONLINE_URL" -ForegroundColor Green
    Start-Process $ONLINE_URL
} else {
    Write-Host "Pipeline berhenti karena terjadi error. Periksa pesan di atas." -ForegroundColor Red
    exit $exitCode
}
