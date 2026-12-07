# ==============================================================================
# SCRIPT OTOMATISASI PIPELINE NOTEBOOK - BIG DATA LPP TVRI
# Menjalankan 01, 02, 03, 04 secara berurutan dan menyimpan seluruh outputnya
# ke dalam file .ipynb masing-masing.
# ==============================================================================

[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8

Set-Location -Path $PSScriptRoot

Write-Host "==============================================================" -ForegroundColor Cyan
Write-Host "   TVRI BIG DATA PIPELINE LAUNCHER (01 -> 02 -> 03 -> 04)     " -ForegroundColor Cyan
Write-Host "==============================================================" -ForegroundColor Cyan
Write-Host ""

# Pastikan Python tersedia
if (-not (Get-Command python -ErrorAction SilentlyContinue)) {
    Write-Host "[ERROR] Perintah 'python' tidak ditemukan di PATH." -ForegroundColor Red
    exit 1
}

# Cek IP Publik saat ini untuk memudahkan pengecekan whitelist MongoDB Atlas
Write-Host "[INFO] Mendeteksi IP publik perangkat Anda saat ini..." -ForegroundColor Gray
$publicIp = python -c "from config import get_current_public_ip; print(get_current_public_ip())" 2>$null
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
    & python $tempRunner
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

    # Hentikan instance Streamlit lama di port 8501 jika ada agar memakai output terbaru
    $existingConns = Get-NetTCPConnection -LocalPort 8501 -State Listen -ErrorAction SilentlyContinue
    if ($existingConns) {
        Write-Host "[INFO] Menghentikan sesi Streamlit lama di port 8501..." -ForegroundColor Yellow
        $existingConns | ForEach-Object {
            Stop-Process -Id $_.OwningProcess -Force -ErrorAction SilentlyContinue
        }
        Start-Sleep -Seconds 1
    }

    Write-Host "[STREAMLIT] Menyalakan Presentation Output Viewer & membuka browser..." -ForegroundColor Cyan
    Write-Host "            URL: http://localhost:8501  (Tekan Ctrl+C untuk menghentikan)" -ForegroundColor Gray
    Write-Host ""

    & python -m streamlit run app.py --server.port 8501 --server.headless false --browser.gatherUsageStats false
} else {
    Write-Host "Pipeline berhenti karena terjadi error. Periksa pesan di atas." -ForegroundColor Red
    exit $exitCode
}
