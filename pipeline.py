"""
pipeline.py — Pipeline Kompresi Lossless Multi-Cloud (Single File)
Peneliti : Asep Badrusalam | Teknik Informatika | Universitas Sultan Ageng Tirtayasa
Target   : SINTA 2 / Scopus Q2-Q3

Penggunaan:
  python pipeline.py                        # Eksperimen penuh
  python pipeline.py --analyze              # Analisis CSV terbaru
  python pipeline.py --gen-dataset          # Hanya buat dataset
  python pipeline.py --platforms supabase dropbox
  python pipeline.py --algorithms gzip brotli
  python pipeline.py --sizes 10 50
  python pipeline.py --types txt json

ATURAN ABSOLUT:
  - Kegagalan cloud provider TIDAK menghentikan pipeline.
  - n = 3 pengulangan per skenario (+ 1 warmup tidak masuk statistik).
  - Output hanya 6 metrik final.
  - SHA256 untuk validasi integritas (BUKAN perbandingan ukuran file).
"""

from __future__ import annotations

import argparse
import ast
import csv
import gc
import gzip
import hashlib
import json
import logging
import lzma
import random
import sys
import time
import zipfile
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable, Optional

import brotli
import numpy as np
import zstandard

# Paksa UTF-8 sejak awal — WAJIB (ASCII-safe logging, tanpa emoji)
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 1 — KONFIGURASI TERPUSAT
# ══════════════════════════════════════════════════════════════════════

ALGORITHMS:     tuple[str, ...] = ("gzip", "brotli", "lzma", "zstandard")
FILE_TYPES:     tuple[str, ...] = ("txt", "csv", "json", "pdf")
FILE_SIZES_MB:  tuple[int, ...] = (10, 25, 50)
PLATFORMS:      tuple[str, ...] = ("supabase", "backblaze", "dropbox")

REPEAT:         int = 3          # WAJIB 3 pengulangan
WARMUP_RUNS:    int = 1          # warmup tidak masuk statistik
RANDOM_SEED:    int = 42         # reproducibility

GZIP_LEVEL:     int = 9
BROTLI_QUALITY: int = 11
LZMA_PRESET:    int = 9
ZSTD_LEVEL:     int = 19

EXT: dict[str, str] = {
    "gzip":      ".gz",
    "brotli":    ".br",
    "lzma":      ".xz",
    "zstandard": ".zst",
}

BASE_DIR     = Path(".")
DATA_DIR     = BASE_DIR / "data"
COMPRESS_DIR = DATA_DIR / "compressed"
DECOMP_DIR   = DATA_DIR / "decompressed"
RESULTS_DIR  = BASE_DIR / "results"
GRAPHS_DIR   = BASE_DIR / "graphs"
LOG_DIR      = BASE_DIR / "logs"
ALL_DIRS     = (DATA_DIR, COMPRESS_DIR, DECOMP_DIR, RESULTS_DIR, GRAPHS_DIR, LOG_DIR)

CSV_RAW_NAME:   str = "results_raw.csv"
XLSX_NAME:      str = "results_final.xlsx"
STATS_CSV_NAME: str = "statistics_results.csv"

RETRY_MAX:     int   = 3
RETRY_BACKOFF: float = 2.0   # wait = RETRY_BACKOFF ^ attempt

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 2 — LOGGING
# ══════════════════════════════════════════════════════════════════════

def setup_logging(level: int = logging.INFO) -> logging.Logger:
    """Setup logging ASCII-safe tanpa emoji."""
    logger = logging.getLogger("pipeline")
    logger.setLevel(level)
    if logger.handlers:
        return logger
    fmt = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    logger.addHandler(ch)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    fh = logging.FileHandler(
        LOG_DIR / f"pipeline_{datetime.now():%Y%m%d_%H%M%S}.log",
        encoding="utf-8",
    )
    fh.setFormatter(fmt)
    logger.addHandler(fh)
    return logger

log = logging.getLogger("pipeline")

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 3 — RETRY DECORATOR
# ══════════════════════════════════════════════════════════════════════

def _with_retry(name: str):
    """Exponential backoff retry decorator: 1s, 2s, 4s."""
    import functools
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            last_exc: Exception = RuntimeError("unknown")
            for attempt in range(RETRY_MAX):
                try:
                    return func(*args, **kwargs)
                except Exception as exc:
                    last_exc = exc
                    if attempt < RETRY_MAX - 1:
                        wait = RETRY_BACKOFF ** attempt
                        log.warning(
                            f"[{name}] Retry {attempt+1}/{RETRY_MAX} "
                            f"- {type(exc).__name__}: {exc} - tunggu {wait:.0f}s"
                        )
                        time.sleep(wait)
            raise last_exc
        return wrapper
    return decorator

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 4 — CHECKSUM SHA256
# ══════════════════════════════════════════════════════════════════════

class ChecksumValidator:
    """Validasi integritas menggunakan SHA256. DILARANG perbandingan ukuran file."""

    @staticmethod
    def compute(data: bytes) -> str:
        return hashlib.sha256(data).hexdigest()

    @staticmethod
    def compute_file(path: Path) -> str:
        h = hashlib.sha256()
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
                h.update(chunk)
        return h.hexdigest()

    @staticmethod
    def verify(original_checksum: str, decompressed_data: bytes) -> bool:
        got = ChecksumValidator.compute(decompressed_data)
        ok  = got == original_checksum
        if not ok:
            log.error(
                f"[INTEGRITY] SHA256 MISMATCH!\n"
                f"  Expected : {original_checksum}\n"
                f"  Got      : {got}"
            )
        return ok

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 5 — ENGINE KOMPRESI
# ══════════════════════════════════════════════════════════════════════

@dataclass
class CompressionResult:
    compressed_path:    Path
    compression_time:   float
    original_checksum:  str
    original_size:      int
    compressed_size:    int
    compression_ratio:  float
    storage_efficiency: float

@dataclass
class DecompressionResult:
    decompressed_path:     Path
    decompression_time:    float
    integrity_ok:          bool
    decompressed_checksum: str


class CompressionEngine:
    """
    Engine kompresi/dekompresi dengan timing CPU terisolasi.
    I/O disk (read/write) TIDAK termasuk dalam waktu yang diukur.
    """
    _ZSTD_COMP   = zstandard.ZstdCompressor(level=ZSTD_LEVEL)
    _ZSTD_DECOMP = zstandard.ZstdDecompressor()
    _warmed: dict[str, bool] = {}

    @classmethod
    def warmup(cls, algorithm: str) -> None:
        """1x warmup per algoritma — tidak masuk statistik."""
        if cls._warmed.get(algorithm):
            return
        log.info(f"[WARMUP] {algorithm}")
        dummy = b"warmup " * (1024 * 4)
        try:
            cls._compress_bytes(algorithm, dummy)
        except Exception:
            pass
        cls._warmed[algorithm] = True

    @classmethod
    def compress(cls, algorithm: str, src: Path) -> CompressionResult:
        """Kompresi file — timing CPU murni, I/O di luar pengukuran."""
        dst  = COMPRESS_DIR / (src.name + EXT[algorithm])
        data = src.read_bytes()                    # I/O di luar timing
        original_checksum = ChecksumValidator.compute(data)
        _ = data[:1024]                            # touch untuk stabilisasi cache

        t0  = time.perf_counter()                 # MULAI TIMING
        out = cls._compress_bytes(algorithm, data)
        elapsed = time.perf_counter() - t0        # SELESAI TIMING

        dst.write_bytes(out)                       # I/O di luar timing
        del data
        gc.collect()

        orig = src.stat().st_size
        comp = len(out)
        return CompressionResult(
            compressed_path    = dst,
            compression_time   = elapsed,
            original_checksum  = original_checksum,
            original_size      = orig,
            compressed_size    = comp,
            compression_ratio  = orig / comp if comp > 0 else 0.0,
            storage_efficiency = (1 - comp / orig) * 100 if orig > 0 else 0.0,
        )

    @classmethod
    def decompress(
        cls, algorithm: str, src: Path, original_checksum: str
    ) -> DecompressionResult:
        """Dekompresi + validasi SHA256. DILARANG perbandingan ukuran file."""
        dst  = DECOMP_DIR / src.stem
        data = src.read_bytes()                    # I/O di luar timing

        t0  = time.perf_counter()                 # MULAI TIMING
        out = cls._decompress_bytes(algorithm, data)
        elapsed = time.perf_counter() - t0        # SELESAI TIMING

        integrity_ok = ChecksumValidator.verify(original_checksum, out)
        checksum_dec = ChecksumValidator.compute(out)
        dst.write_bytes(out)
        del data, out
        gc.collect()
        return DecompressionResult(
            decompressed_path     = dst,
            decompression_time    = elapsed,
            integrity_ok          = integrity_ok,
            decompressed_checksum = checksum_dec,
        )

    @classmethod
    def _compress_bytes(cls, algorithm: str, data: bytes) -> bytes:
        if algorithm == "gzip":      return gzip.compress(data, compresslevel=GZIP_LEVEL)
        if algorithm == "brotli":    return brotli.compress(data, quality=BROTLI_QUALITY)
        if algorithm == "lzma":      return lzma.compress(data, preset=LZMA_PRESET)
        if algorithm == "zstandard": return cls._ZSTD_COMP.compress(data)
        raise ValueError(f"Algoritma tidak dikenal: {algorithm!r}")

    @classmethod
    def _decompress_bytes(cls, algorithm: str, data: bytes) -> bytes:
        if algorithm == "gzip":      return gzip.decompress(data)
        if algorithm == "brotli":    return brotli.decompress(data)
        if algorithm == "lzma":      return lzma.decompress(data)
        if algorithm == "zstandard": return cls._ZSTD_DECOMP.decompress(data)
        raise ValueError(f"Algoritma tidak dikenal: {algorithm!r}")

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 6 — DATASET GENERATOR
# ══════════════════════════════════════════════════════════════════════

class DatasetGenerator:
    """
    Generator dataset deterministik dan realistis.
    Semua file dibangkitkan dengan random.seed(42).
    """

    @staticmethod
    def generate(file_type: str, size_mb: int) -> Path:
        path = DATA_DIR / f"dataset_{file_type}_{size_mb}mb.{file_type}"
        target = size_mb * 1024 * 1024
        if path.exists() and path.stat().st_size >= target * 0.95:
            log.info(f"[CACHE] {path.name}")
            return path
        log.info(f"[GEN] {file_type.upper()} {size_mb}MB ...")
        {
            "txt":  DatasetGenerator._gen_txt,
            "csv":  DatasetGenerator._gen_csv,
            "json": DatasetGenerator._gen_json,
            "pdf":  DatasetGenerator._gen_pdf,
        }[file_type](path, target)
        log.info(f"[GEN] Selesai: {path.name} ({path.stat().st_size/1024/1024:.2f} MB)")
        return path

    @staticmethod
    def generate_all() -> dict[str, dict[int, Path]]:
        return {ft: {sz: DatasetGenerator.generate(ft, sz) for sz in FILE_SIZES_MB}
                for ft in FILE_TYPES}

    @staticmethod
    def _gen_txt(path: Path, target: int) -> None:
        rng = random.Random(RANDOM_SEED)
        pool = [
            "Cloud computing enables on-demand access to shared computing resources.",
            "Lossless data compression reduces file size without any loss of information.",
            "Network latency significantly affects distributed storage system performance.",
            "Benchmark testing requires carefully controlled experimental conditions.",
            "Data integrity verification using cryptographic hash functions prevents corruption.",
            "Multi-cloud storage strategies help organizations avoid vendor lock-in.",
            "Exponential backoff retry mechanisms improve resilience in distributed APIs.",
            "Statistical analysis with ANOVA confirms significant algorithm differences.",
            "Storage efficiency is one minus the inverse of the compression ratio.",
            "RESTful APIs provide stateless communication between cloud backends.",
            "The Brotli algorithm uses second-order context modeling for higher ratios.",
            "LZMA achieves highest ratio through dictionary compression and range encoding.",
            "Zstandard balances speed and ratio using Finite State Entropy coding.",
            "Object storage uses flat namespace with unique keys to identify data blobs.",
            "SHA256 checksums verify data integrity after decompression operations.",
        ]
        with open(path, "w", encoding="utf-8") as f:
            written, para_len = 0, 0
            while written < target:
                line = " ".join(rng.choices(pool, k=rng.randint(3, 8))) + "\n"
                f.write(line)
                written += len(line.encode())
                para_len += 1
                if para_len >= rng.randint(4, 10):
                    f.write("\n")
                    written += 1
                    para_len = 0

    @staticmethod
    def _gen_csv(path: Path, target: int) -> None:
        rng = random.Random(RANDOM_SEED)
        base_ts    = datetime(2023, 1, 1)
        statuses   = ["active","inactive","pending","cancelled","completed","processing"]
        regions    = ["ID-JW","ID-SU","ID-KL","SG","MY","PH","TH","VN"]
        categories = ["electronics","clothing","food","books","health","sports","tools"]
        products   = [f"PRD-{i:05d}" for i in range(1000)]

        with open(path, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(["id","transaction_time","user_id","product_id","category",
                        "quantity","unit_price","total_amount","status","region",
                        "discount_pct","rating"])
            written, row_id = 120, 0
            while written < target:
                ts   = base_ts + timedelta(seconds=rng.randint(0, 63_072_000))
                qty  = rng.randint(1, 500)
                prc  = round(rng.uniform(0.99, 9999.99), 2)
                disc = round(rng.uniform(0, 50), 1)
                row  = [row_id, ts.strftime("%Y-%m-%dT%H:%M:%S"),
                        f"USR-{rng.randint(1,50000):06d}", rng.choice(products),
                        rng.choice(categories), qty, prc,
                        round(qty * prc * (1 - disc/100), 2),
                        rng.choice(statuses), rng.choice(regions),
                        disc, round(rng.uniform(1.0, 5.0), 1)]
                w.writerow(row)
                written += 90
                row_id += 1

    @staticmethod
    def _gen_json(path: Path, target: int) -> None:
        """JSON valid sebagai array — tidak dipotong di tengah byte."""
        rng = random.Random(RANDOM_SEED)
        base_ts  = datetime(2023, 1, 1)
        events   = ["page_view","click","purchase","search","logout","login",
                    "add_to_cart","remove_from_cart","share","review"]
        browsers = ["Chrome","Firefox","Safari","Edge","Opera"]
        sources  = ["organic","paid","social","email","referral","direct"]

        def make_record(idx: int) -> dict:
            ts = base_ts + timedelta(seconds=idx * 30)
            return {
                "id": idx,
                "session_id": f"sess-{rng.randint(100000, 999999)}",
                "user_id":    f"usr-{idx % 50000:06d}",
                "event":      rng.choice(events),
                "timestamp":  ts.isoformat(),
                "page":       f"/page/{rng.randint(1, 500)}",
                "duration_ms": rng.randint(50, 30000),
                "value":      round(rng.uniform(0.0, 9999.99), 2),
                "source":     rng.choice(sources),
                "tags":       rng.sample(["cloud","storage","api","benchmark",
                                          "perf","test","data","latency"], k=3),
                "meta": {
                    "ip":       (f"{rng.randint(1,254)}.{rng.randint(0,255)}."
                                 f"{rng.randint(0,255)}.{rng.randint(1,254)}"),
                    "browser":  rng.choice(browsers),
                    "version":  f"{rng.randint(90,124)}.0.{rng.randint(0,9999)}.0",
                    "is_mobile": rng.choice([True, False]),
                },
            }

        records: list[dict] = []
        running = 2  # '[' + ']'
        for idx in range(5_000_000):
            rec       = make_record(idx)
            rec_bytes = len(json.dumps(rec, separators=(",", ":")).encode())
            sep_bytes = 1 if records else 0
            if running + sep_bytes + rec_bytes > target and records:
                break
            records.append(rec)
            running += sep_bytes + rec_bytes

        path.write_text(json.dumps(records, separators=(",", ":")), encoding="utf-8")
        with open(path, encoding="utf-8") as f:
            json.load(f)   # verifikasi JSON valid (fail-fast)
        log.info(f"[GEN] JSON: {len(records):,} records")

    @staticmethod
    def _gen_pdf(path: Path, target: int) -> None:
        try:
            DatasetGenerator._gen_pdf_reportlab(path, target)
        except ImportError:
            log.warning("[GEN] reportlab tidak tersedia — menggunakan PDF fallback.")
            log.warning("[GEN] Install: pip install reportlab")
            DatasetGenerator._gen_pdf_fallback(path, target)

    @staticmethod
    def _gen_pdf_reportlab(path: Path, target: int) -> None:
        """PDF valid dengan paragraf, tabel, multi-halaman menggunakan reportlab."""
        import io
        from reportlab.lib.pagesizes import A4
        from reportlab.pdfgen import canvas

        rng = random.Random(RANDOM_SEED)
        PAGE_W, PAGE_H = A4

        def build(n_pages: int) -> bytes:
            buf = io.BytesIO()
            c   = canvas.Canvas(buf, pagesize=A4)
            for page in range(n_pages):
                c.setFont("Helvetica-Bold", 14)
                c.drawString(50, PAGE_H - 50, f"Research Benchmark Report — Page {page+1}")
                c.setFont("Helvetica", 9)
                y = PAGE_H - 100
                for para_n in range(12):
                    line = (f"Record {page*12+para_n:06d}: "
                            f"val_a={rng.uniform(0,1):.8f} "
                            f"val_b={rng.uniform(-500,500):.4f} "
                            f"cat={rng.choice(['alpha','beta','gamma','delta'])} "
                            f"code={rng.randint(10000,99999)}")
                    c.drawString(50, y, line[:110])
                    y -= 15
                    if y < 150:
                        break
                c.setFont("Helvetica-Bold", 8)
                headers = ["Algorithm","CR","SE%","CT(s)","DT(s)"]
                col_x   = [50,150,220,290,360]
                y -= 10
                for hx, hdr_text in zip(col_x, headers):
                    c.drawString(hx, y, hdr_text)
                y -= 12
                c.setFont("Helvetica", 8)
                for algo in ["GZIP","Brotli","LZMA","Zstd"]:
                    vals = [algo, f"{rng.uniform(2,30):.2f}", f"{rng.uniform(50,98):.1f}",
                            f"{rng.uniform(0.1,15):.3f}", f"{rng.uniform(0.01,0.5):.4f}"]
                    for vx, val in zip(col_x, vals):
                        c.drawString(vx, y, val)
                    y -= 11
                c.showPage()
            c.save()
            return buf.getvalue()

        sample  = build(5)
        bpp     = max(len(sample) / 5, 1)
        n_pages = max(int(target / bpp), 1)
        pdf     = build(n_pages)
        guard   = 0
        while len(pdf) < target and guard < 200:
            n_pages += max(int((target - len(pdf)) / bpp), 1)
            pdf = build(n_pages)
            guard += 1
        path.write_bytes(pdf)  # Tidak ada byte slicing — PDF harus utuh

    @staticmethod
    def _gen_pdf_fallback(path: Path, target: int) -> None:
        rng    = random.Random(RANDOM_SEED)
        parts  = [b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n"]
        written = len(parts[0])
        while written < target:
            y    = 750 - (written // 2000) % 700
            text = (f"BT /F1 10 Tf 50 {y} Td "
                    f"(Record {written:08d}: val={rng.gauss(100,25):.6f} "
                    f"cat={rng.choice(['A','B','C','D'])}) Tj ET\n").encode()
            bbin = b"stream\n" + bytes(rng.randint(0,255) for _ in range(256)) + b"\nendstream\n"
            parts.extend([text, bbin])
            written += len(text) + len(bbin)
        path.write_bytes(b"".join(parts)[:target])
        log.warning("[GEN] PDF fallback (bukan PDF valid). Hasil kompresi PDF tidak representatif.")

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 7 — LOGGER ENGINE & CSV
# ══════════════════════════════════════════════════════════════════════

CSV_COLUMNS = [
    "file_type","file_size_mb","algorithm","cloud_provider","repeat_no",
    "compression_ratio","storage_efficiency","compression_time_sec",
    "decompression_time_sec","upload_time_sec","download_time_sec",
    "integrity_passed","timestamp",
]

@dataclass
class ExperimentRecord:
    """Record metrik 13 kolom — sesuai spesifikasi output CSV jurnal."""
    file_type:             str   = ""
    file_size_mb:          int   = 0
    algorithm:             str   = ""
    cloud_provider:        str   = ""
    repeat_no:             int   = 0
    compression_ratio:     float = 0.0
    storage_efficiency:    float = 0.0
    compression_time_sec:  float = 0.0
    decompression_time_sec: float = 0.0
    upload_time_sec:       float = 0.0
    download_time_sec:     float = 0.0
    integrity_passed:      bool  = False
    timestamp:             str   = ""
    # Field internal (tidak masuk CSV)
    _error:             str = field(default="", repr=False)
    _original_checksum: str = field(default="", repr=False)

    def to_csv_row(self) -> dict:
        return {
            "file_type":              self.file_type,
            "file_size_mb":           self.file_size_mb,
            "algorithm":              self.algorithm,
            "cloud_provider":         self.cloud_provider,
            "repeat_no":              self.repeat_no,
            "compression_ratio":      round(self.compression_ratio, 6),
            "storage_efficiency":     round(self.storage_efficiency, 4),
            "compression_time_sec":   round(self.compression_time_sec, 6),
            "decompression_time_sec": round(self.decompression_time_sec, 6),
            "upload_time_sec":        round(self.upload_time_sec, 6),
            "download_time_sec":      round(self.download_time_sec, 6),
            "integrity_passed":       self.integrity_passed,
            "timestamp":              self.timestamp,
        }


class CSVLogger:
    """Logger CSV incremental — tulis satu baris per skenario (fault-tolerant)."""

    def __init__(self, path: Optional[Path] = None) -> None:
        self.path    = path or (RESULTS_DIR / CSV_RAW_NAME)
        self._file   = open(self.path, "w", newline="", encoding="utf-8")
        self._writer = csv.DictWriter(self._file, fieldnames=CSV_COLUMNS)
        self._writer.writeheader()
        self._file.flush()

    def write(self, record: ExperimentRecord) -> None:
        self._writer.writerow(record.to_csv_row())
        self._file.flush()

    def close(self) -> None:
        self._file.close()

    def __enter__(self):  return self
    def __exit__(self, *_): self.close()


def load_csv(path: Optional[Path] = None) -> list[ExperimentRecord]:
    p = path or (RESULTS_DIR / CSV_RAW_NAME)
    if not p.exists():
        raise FileNotFoundError(f"CSV tidak ditemukan: {p}")
    records = []
    with open(p, encoding="utf-8") as f:
        for row in csv.DictReader(f):
            records.append(ExperimentRecord(
                file_type              = row["file_type"],
                file_size_mb           = int(row["file_size_mb"]),
                algorithm              = row["algorithm"],
                cloud_provider         = row["cloud_provider"],
                repeat_no              = int(row["repeat_no"]),
                compression_ratio      = float(row["compression_ratio"]),
                storage_efficiency     = float(row["storage_efficiency"]),
                compression_time_sec   = float(row["compression_time_sec"]),
                decompression_time_sec = float(row["decompression_time_sec"]),
                upload_time_sec        = float(row["upload_time_sec"]),
                download_time_sec      = float(row["download_time_sec"]),
                integrity_passed       = row["integrity_passed"].lower() == "true",
                timestamp              = row["timestamp"],
            ))
    return records

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 8 — CLOUD CLIENTS (Supabase, Backblaze, Dropbox)
# ══════════════════════════════════════════════════════════════════════

class SupabaseClient:
    """
    Supabase Storage API wrapper.
    Fault-tolerant: setiap kegagalan di-log, pipeline tidak berhenti.
    """
    BUCKET: str = "compression-benchmark"

    def __init__(self) -> None:
        import os
        from supabase import create_client
        url = os.getenv("SUPABASE_URL", "")
        key = os.getenv("SUPABASE_SERVICE_KEY", "")
        if not url or not key:
            raise EnvironmentError(
                "Supabase: Set SUPABASE_URL dan SUPABASE_SERVICE_KEY di .env"
            )
        self._client = create_client(url, key)
        self._ensure_bucket()

    def _ensure_bucket(self) -> None:
        try:
            existing = [b.name for b in self._client.storage.list_buckets()]
            if self.BUCKET not in existing:
                self._client.storage.create_bucket(self.BUCKET, options={"public": False})
                log.info(f"[SUPABASE] Bucket '{self.BUCKET}' dibuat.")
        except Exception as exc:
            log.error(f"[SUPABASE] _ensure_bucket gagal: {exc}")
            raise

    @_with_retry("SUPABASE")
    def upload(self, local_path: Path, remote_name: str) -> float:
        data = local_path.read_bytes()
        t0   = time.perf_counter()
        resp = self._client.storage.from_(self.BUCKET).upload(
            remote_name, data,
            file_options={"upsert": "true", "content-type": "application/octet-stream"},
        )
        elapsed = time.perf_counter() - t0
        err = resp.get("error", None) if hasattr(resp, "get") else None
        if isinstance(err, dict) and err:
            raise RuntimeError(f"Supabase upload error: {err}")
        return elapsed

    @_with_retry("SUPABASE")
    def download(self, remote_name: str, local_path: Path) -> float:
        t0      = time.perf_counter()
        content = self._client.storage.from_(self.BUCKET).download(remote_name)
        elapsed = time.perf_counter() - t0
        local_path.write_bytes(content)
        return elapsed

    def delete(self, remote_name: str) -> None:
        try:
            self._client.storage.from_(self.BUCKET).remove([remote_name])
        except Exception as exc:
            log.warning(f"[SUPABASE] delete gagal (non-fatal): {exc}")


class BackblazeClient:
    """Backblaze B2 wrapper — b2sdk v2, exception spesifik."""
    BUCKET_NAME: str = "compression-benchmark"

    def __init__(self) -> None:
        import os
        import b2sdk.v2 as b2
        key_id  = os.getenv("B2_APPLICATION_KEY_ID", "")
        app_key = os.getenv("B2_APPLICATION_KEY", "")
        if not key_id or not app_key:
            raise EnvironmentError(
                "Backblaze: Set B2_APPLICATION_KEY_ID dan B2_APPLICATION_KEY di .env"
            )
        info = b2.InMemoryAccountInfo()
        self._api = b2.B2Api(info)
        try:
            self._api.authorize_account("production", key_id, app_key)
        except Exception as exc:
            raise EnvironmentError(f"Backblaze auth gagal: {exc}") from exc
        self._bucket = self._get_or_create_bucket()

    def _get_or_create_bucket(self):
        import b2sdk.v2 as b2
        try:
            return self._api.get_bucket_by_name(self.BUCKET_NAME)
        except b2.exception.NonExistentBucket:
            return self._api.create_bucket(self.BUCKET_NAME, "allPrivate")

    @_with_retry("BACKBLAZE")
    def upload(self, local_path: Path, remote_name: str) -> float:
        t0 = time.perf_counter()
        self._bucket.upload_local_file(local_file=str(local_path), file_name=remote_name)
        return time.perf_counter() - t0

    @_with_retry("BACKBLAZE")
    def download(self, remote_name: str, local_path: Path) -> float:
        t0 = time.perf_counter()
        dl = self._bucket.download_file_by_name(remote_name)
        dl.save_to(str(local_path))
        return time.perf_counter() - t0

    def delete(self, remote_name: str) -> None:
        try:
            fv = self._bucket.get_file_info_by_name(remote_name)
            self._api.delete_file_version(fv.id_, remote_name)
        except Exception as exc:
            log.warning(f"[BACKBLAZE] delete gagal (non-fatal): {exc}")


class DropboxClient:
    """Dropbox wrapper — SDK resmi, handle rate limiting 150 req/menit."""
    _REMOTE_DIR = "/benchmark"

    def __init__(self) -> None:
        import os
        import dropbox
        token = os.getenv("DROPBOX_ACCESS_TOKEN", "")
        if not token:
            raise EnvironmentError("Dropbox: Set DROPBOX_ACCESS_TOKEN di .env")
        self._dbx = dropbox.Dropbox(token)
        try:
            self._dbx.users_get_current_account()
            log.info("[DROPBOX] Autentikasi berhasil.")
        except Exception as exc:
            raise EnvironmentError(f"Dropbox auth gagal: {exc}") from exc

    @_with_retry("DROPBOX")
    def upload(self, local_path: Path, remote_name: str) -> float:
        import dropbox
        data = local_path.read_bytes()
        t0   = time.perf_counter()
        self._dbx.files_upload(
            data, f"{self._REMOTE_DIR}/{remote_name}",
            mode=dropbox.files.WriteMode.overwrite,
        )
        return time.perf_counter() - t0

    @_with_retry("DROPBOX")
    def download(self, remote_name: str, local_path: Path) -> float:
        t0     = time.perf_counter()
        _, res = self._dbx.files_download(f"{self._REMOTE_DIR}/{remote_name}")
        elapsed = time.perf_counter() - t0
        local_path.write_bytes(res.content)
        return elapsed

    def delete(self, remote_name: str) -> None:
        try:
            self._dbx.files_delete_v2(f"{self._REMOTE_DIR}/{remote_name}")
        except Exception as exc:
            log.warning(f"[DROPBOX] delete gagal (non-fatal): {exc}")

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 9 — BENCHMARK RUNNER
# ══════════════════════════════════════════════════════════════════════

class BenchmarkRunner:
    """
    Orkestrator eksperimen utama.
    ATURAN ABSOLUT: kegagalan cloud provider tidak menghentikan pipeline.
    """

    def __init__(
        self,
        platforms:  Optional[list[str]] = None,
        algorithms: Optional[list[str]] = None,
        sizes:      Optional[list[int]] = None,
        types:      Optional[list[str]] = None,
        repeat:     int = REPEAT,
    ) -> None:
        self.platforms  = list(platforms  or PLATFORMS)
        self.algorithms = list(algorithms or ALGORITHMS)
        self.sizes      = list(sizes      or FILE_SIZES_MB)
        self.types      = list(types      or FILE_TYPES)
        self.repeat     = repeat
        self._clients:  dict = {}
        self._init_clients()

    def _init_clients(self) -> None:
        """Inisialisasi semua client — kegagalan satu tidak menghentikan lainnya."""
        mapping = {
            "supabase":  SupabaseClient,
            "backblaze": BackblazeClient,
            "dropbox":   DropboxClient,
        }
        for name in self.platforms:
            try:
                self._clients[name] = mapping[name]()
                log.info(f"[RUNNER] [SUCCESS] Client '{name}' siap.")
            except Exception as exc:
                log.error(f"[RUNNER] [ERROR] Client '{name}' gagal: {exc}")

        if not self._clients:
            log.warning("[RUNNER] [WARNING] Tidak ada cloud client aktif.")

    def _run_one(
        self, file_type: str, size_mb: int, algorithm: str,
        provider: str, repeat_no: int,
    ) -> ExperimentRecord:
        """Satu skenario lengkap. Kegagalan di-log; record tetap dikembalikan."""
        rec = ExperimentRecord(
            file_type=file_type, file_size_mb=size_mb, algorithm=algorithm,
            cloud_provider=provider, repeat_no=repeat_no,
            timestamp=datetime.now().isoformat(),
        )
        try:
            # Tahap 1: Dataset
            src = DatasetGenerator.generate(file_type, size_mb)

            # Tahap 1b: Warmup (sekali per algoritma)
            CompressionEngine.warmup(algorithm)

            # Tahap 2: Kompresi lokal
            comp = CompressionEngine.compress(algorithm, src)
            rec.compression_ratio     = comp.compression_ratio
            rec.storage_efficiency    = comp.storage_efficiency
            rec.compression_time_sec  = comp.compression_time
            rec._original_checksum    = comp.original_checksum

            # Tahap 3: Upload
            client = self._clients.get(provider)
            if client is None:
                raise RuntimeError(f"Client '{provider}' tidak tersedia.")
            remote_name = (f"{file_type}_{size_mb}mb_{algorithm}_{provider}"
                           f"_r{repeat_no}_{comp.compressed_path.name}")
            rec.upload_time_sec = client.upload(comp.compressed_path, remote_name)

            # Tahap 4: Download
            dl_path = DECOMP_DIR / f"dl_{remote_name}"
            rec.download_time_sec = client.download(remote_name, dl_path)

            # Tahap 5: Dekompresi + verifikasi SHA256
            decomp = CompressionEngine.decompress(algorithm, dl_path, rec._original_checksum)
            rec.decompression_time_sec = decomp.decompression_time
            rec.integrity_passed       = decomp.integrity_ok

            # Cleanup
            client.delete(remote_name)
            dl_path.unlink(missing_ok=True)

            status = "[SUCCESS]" if rec.integrity_passed else "[WARNING] INTEGRITY FAIL"
            log.info(
                f"[RUNNER] {status} {file_type.upper()} {size_mb}MB | {algorithm} | "
                f"{provider} | rep={repeat_no} | "
                f"CR={rec.compression_ratio:.3f} SE={rec.storage_efficiency:.2f}% "
                f"CT={rec.compression_time_sec:.4f}s DT={rec.decompression_time_sec:.4f}s "
                f"UP={rec.upload_time_sec:.3f}s DL={rec.download_time_sec:.3f}s"
            )
        except Exception as exc:
            rec._error = f"{type(exc).__name__}: {exc}"
            log.error(
                f"[RUNNER] [ERROR] {file_type} {size_mb}MB {algorithm} "
                f"{provider} r{repeat_no}: {rec._error}"
            )
        return rec

    def run_all(self, csv_logger: CSVLogger) -> list[ExperimentRecord]:
        """Jalankan seluruh skenario dengan urutan diacak (reproducible)."""
        scenarios = [
            (ft, sz, algo, prov)
            for ft   in self.types
            for sz   in self.sizes
            for algo in self.algorithms
            for prov in self.platforms
            if prov in self._clients
        ]
        random.Random(RANDOM_SEED).shuffle(scenarios)
        total = len(scenarios) * self.repeat
        log.info(f"[RUNNER] {len(scenarios)} kombinasi x {self.repeat} repeat = {total} skenario")

        all_records: list[ExperimentRecord] = []
        for done_idx, (ft, sz, algo, prov) in enumerate(scenarios, 1):
            for rep in range(1, self.repeat + 1):
                rec = self._run_one(ft, sz, algo, prov, rep)
                all_records.append(rec)
                csv_logger.write(rec)
            log.info(f"[RUNNER] Progress: {done_idx}/{len(scenarios)} kombinasi selesai")

        failed   = sum(1 for r in all_records if r._error)
        sha_fail = sum(1 for r in all_records if not r.integrity_passed and not r._error)
        log.info(f"[RUNNER] Selesai. Total={total} Berhasil={total-failed} "
                 f"Error={failed} IntegrityFail={sha_fail}")
        return all_records

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 10 — ANALISIS STATISTIK
# ══════════════════════════════════════════════════════════════════════

METRIC_KEYS: list[tuple[str, str]] = [
    ("compression_ratio",       "Compression Ratio (CR)"),
    ("storage_efficiency",      "Storage Efficiency (SE %)"),
    ("compression_time_sec",    "Compression Time (CT, s)"),
    ("decompression_time_sec",  "Decompression Time (DT, s)"),
    ("upload_time_sec",         "Upload Time (s)"),
    ("download_time_sec",       "Download Time (s)"),
]

@dataclass
class GroupStats:
    group: str;  metric: str;   n: int
    mean: float; std: float;    sem: float
    ci_lo: float; ci_hi: float; median: float
    min_val: float; max_val: float; is_normal: bool


def _get_vals(records: list[ExperimentRecord], attr: str, **filters) -> np.ndarray:
    res = records
    for k, v in filters.items():
        res = [r for r in res if getattr(r, k) == v]
    return np.array([getattr(r, attr) for r in res
                     if not r._error and getattr(r, attr) > 0], dtype=float)


def _describe(vals: np.ndarray, group: str, metric: str) -> GroupStats:
    n = len(vals)
    if n == 0:
        return GroupStats(group, metric, 0, 0, 0, 0, 0, 0, 0, 0, 0, False)
    mean   = float(np.mean(vals))
    std    = float(np.std(vals, ddof=1)) if n > 1 else 0.0
    sem    = std / np.sqrt(n) if n > 1 else 0.0
    median = float(np.median(vals))
    ci_lo = ci_hi = mean
    if n > 1:
        from scipy.stats import t as t_dist
        t_crit = t_dist.ppf(0.975, df=n - 1)
        ci_lo  = mean - t_crit * sem
        ci_hi  = mean + t_crit * sem
    is_normal = False
    if n >= 3 and std > 1e-12:
        from scipy.stats import shapiro
        _, p_sw = shapiro(vals)
        is_normal = bool(p_sw > 0.05)
    return GroupStats(group, metric, n, mean, std, sem,
                      ci_lo, ci_hi, median,
                      float(np.min(vals)), float(np.max(vals)), is_normal)


def run_statistical_analysis(
    records: list[ExperimentRecord],
    output_path: Optional[Path] = None,
) -> dict[str, list[GroupStats]]:
    try:
        from scipy.stats import f_oneway, kruskal
    except ImportError:
        log.error("[STATS] scipy tidak tersedia. Install: pip install scipy")
        return {}

    valid = [r for r in records if not r._error]
    if len(valid) < 4:
        log.warning("[STATS] Data terlalu sedikit.")
        return {}

    all_stats: dict[str, list[GroupStats]] = {}
    csv_rows:  list[dict]                  = []

    print("\n" + "=" * 72)
    print("  ANALISIS STATISTIK — PIPELINE KOMPRESI LOSSLESS MULTI-CLOUD")
    print("=" * 72)

    for attr, label in METRIC_KEYS:
        print(f"\n-- {label} --")
        print(f"{'Algoritma':<14} {'N':>4} {'Mean':>10} {'SD':>9} "
              f"{'CI_lo':>9} {'CI_hi':>9} {'Median':>9} {'Normal':>7}")
        print("-" * 72)

        groups:      dict[str, np.ndarray] = {}
        group_stats: list[GroupStats]       = []

        for algo in ALGORITHMS:
            vals = _get_vals(valid, attr, algorithm=algo)
            gs   = _describe(vals, algo, attr)
            group_stats.append(gs)
            if len(vals) > 0:
                groups[algo] = vals
            print(f"{algo.upper():<14} {gs.n:>4} {gs.mean:>10.4f} {gs.std:>9.4f} "
                  f"{gs.ci_lo:>9.4f} {gs.ci_hi:>9.4f} {gs.median:>9.4f} "
                  f"{'Ya' if gs.is_normal else 'Tidak':>7}")
            csv_rows.append({
                "metric": attr, "group_type": "algorithm", "group": algo,
                "n": gs.n, "mean": gs.mean, "std": gs.std,
                "ci_lo": gs.ci_lo, "ci_hi": gs.ci_hi, "median": gs.median,
                "min": gs.min_val, "max": gs.max_val, "is_normal": gs.is_normal,
            })

        all_stats[attr] = group_stats

        if len(groups) >= 2:
            gv = list(groups.values())
            if not any(np.std(v) > 1e-12 for v in gv):
                continue
            all_normal = all(gs.is_normal for gs in group_stats if gs.n > 0)
            all_n_ok   = all(len(v) >= 3 for v in gv)
            if all_normal and all_n_ok:
                f_stat, p_val = f_oneway(*gv)
                all_v  = np.concatenate(gv)
                gm     = np.mean(all_v)
                ss_b   = sum(len(v) * (np.mean(v) - gm)**2 for v in gv)
                eta2   = float(ss_b / np.sum((all_v - gm)**2)) if np.sum((all_v - gm)**2) > 0 else 0.0
                sig    = ("***" if p_val < 0.001 else "*" if p_val < 0.05 else "ns")
                print(f"\n  ANOVA: F={f_stat:.4f}  p={p_val:.6f}  eta2={eta2:.4f}  ({sig})")
                if p_val < 0.05:
                    try:
                        from scipy.stats import tukey_hsd
                        tukey = tukey_hsd(*gv)
                        algo_list = list(groups.keys())
                        print("  Tukey HSD:")
                        for i in range(len(algo_list)):
                            for j in range(i+1, len(algo_list)):
                                pv  = float(tukey.pvalue[i][j])
                                s   = "***" if pv < 0.001 else "**" if pv < 0.01 else "*" if pv < 0.05 else "ns"
                                print(f"    {algo_list[i].upper()} vs {algo_list[j].upper()}: p={pv:.4f} {s}")
                    except (ImportError, AttributeError):
                        pass
            else:
                h_stat, p_val = kruskal(*gv)
                n_total = sum(len(v) for v in gv)
                eps2    = max((h_stat - len(gv) + 1) / (n_total - len(gv)), 0.0) if n_total > len(gv) else 0.0
                sig     = "Signifikan" if p_val < 0.05 else "Tidak signifikan"
                print(f"\n  Kruskal-Wallis: H={h_stat:.4f}  p={p_val:.6f}  "
                      f"epsilon2={eps2:.4f}  ({sig})")

    # Per cloud provider
    print("\n-- Rata-rata per Cloud Provider --")
    for attr, label in METRIC_KEYS:
        print(f"\n  {label}:")
        for prov in PLATFORMS:
            vals = _get_vals(valid, attr, cloud_provider=prov)
            if len(vals) > 0:
                print(f"    {prov:<12}: mean={np.mean(vals):.4f} "
                      f"sd={np.std(vals, ddof=1) if len(vals)>1 else 0:.4f}")

    # Simpan statistics_results.csv
    out = output_path or (RESULTS_DIR / STATS_CSV_NAME)
    if csv_rows:
        with open(out, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(csv_rows[0].keys()))
            w.writeheader()
            w.writerows(csv_rows)
    log.info(f"[STATS] statistics_results.csv disimpan: {out}")
    return all_stats


def print_summary_table(records: list[ExperimentRecord]) -> None:
    valid  = [r for r in records if not r._error]
    failed = len(records) - len(valid)
    sha_f  = sum(1 for r in valid if not r.integrity_passed)

    print(f"\n{'='*65}\n  RINGKASAN EKSPERIMEN\n{'='*65}")
    print(f"  Total skenario  : {len(records)}")
    print(f"  Berhasil        : {len(valid)}")
    print(f"  Error           : {failed}")
    print(f"  Integrity FAIL  : {sha_f}")
    print(f"\n{'─'*65}\n  RATA-RATA PER ALGORITMA\n{'─'*65}")
    print(f"  {'Algo':<14} {'CR':>7} {'SE%':>7} {'CT(s)':>8} "
          f"{'DT(s)':>8} {'UP(s)':>8} {'DL(s)':>8}")
    print(f"  {'─'*60}")
    for algo in ALGORITHMS:
        sub = [r for r in valid if r.algorithm == algo]
        if not sub: continue
        print(f"  {algo.upper():<14} "
              f"{np.mean([r.compression_ratio for r in sub]):>7.3f} "
              f"{np.mean([r.storage_efficiency for r in sub]):>7.2f} "
              f"{np.mean([r.compression_time_sec for r in sub]):>8.4f} "
              f"{np.mean([r.decompression_time_sec for r in sub]):>8.4f} "
              f"{np.mean([r.upload_time_sec for r in sub]):>8.3f} "
              f"{np.mean([r.download_time_sec for r in sub]):>8.3f}")
    print(f"\n{'─'*65}\n  RATA-RATA PER CLOUD PROVIDER\n{'─'*65}")
    print(f"  {'Provider':<14} {'UP(s)':>8} {'DL(s)':>8} {'CR':>7}")
    print(f"  {'─'*40}")
    for prov in PLATFORMS:
        sub = [r for r in valid if r.cloud_provider == prov]
        if not sub: continue
        print(f"  {prov:<14} "
              f"{np.mean([r.upload_time_sec for r in sub]):>8.3f} "
              f"{np.mean([r.download_time_sec for r in sub]):>8.3f} "
              f"{np.mean([r.compression_ratio for r in sub]):>7.3f}")
    print()

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 11 — VISUALISASI (matplotlib only, tanpa seaborn)
# ══════════════════════════════════════════════════════════════════════

_ALGO_COLORS = {
    "gzip":      "#1f77b4",
    "brotli":    "#2ca02c",
    "lzma":      "#d62728",
    "zstandard": "#ff7f0e",
}
_PROV_COLORS = {
    "supabase":  "#3ECF8E",
    "backblaze": "#E05B4B",
    "dropbox":   "#0061FF",
}


def _mpl():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({
        "font.family": "serif", "font.size": 10, "axes.titlesize": 11,
        "axes.labelsize": 10, "axes.grid": True, "grid.alpha": 0.3,
        "axes.spines.top": False, "axes.spines.right": False, "legend.fontsize": 9,
    })
    return plt


def _vv(records, attr, **filters):
    res = records
    for k, v in filters.items():
        res = [r for r in res if getattr(r, k) == v]
    return [getattr(r, attr) for r in res if not r._error and getattr(r, attr) > 0]


def generate_all_graphs(
    records: list[ExperimentRecord],
    out_dir: Optional[Path] = None,
) -> None:
    plt = _mpl()
    import matplotlib.pyplot as mpl_plt
    save = out_dir or GRAPHS_DIR
    save.mkdir(parents=True, exist_ok=True)
    valid = [r for r in records if not r._error]
    if not valid:
        log.warning("[VIZ] Tidak ada data valid.")
        return

    # ── Grafik 1: Compression Ratio grouped by File Type ──────────
    non_pdf = [r for r in valid if r.file_type != "pdf"]
    pdf_rec = [r for r in valid if r.file_type == "pdf"]
    types_np = ["txt","csv","json"]
    x = np.arange(len(types_np)); w = 0.2
    fig, axes = mpl_plt.subplots(1, 2, figsize=(14, 5))
    ax = axes[0]
    for i, algo in enumerate(ALGORITHMS):
        means = [np.mean(_vv(non_pdf, "compression_ratio", algorithm=algo, file_type=ft)) or 0 for ft in types_np]
        stds  = [np.std(_vv(non_pdf, "compression_ratio", algorithm=algo, file_type=ft), ddof=1) if len(_vv(non_pdf, "compression_ratio", algorithm=algo, file_type=ft)) > 1 else 0 for ft in types_np]
        ax.bar(x + i*w, means, w, yerr=stds, label=algo.upper(),
               color=_ALGO_COLORS[algo], alpha=0.85, capsize=4)
    ax.set_xticks(x + w*1.5); ax.set_xticklabels(["TXT","CSV","JSON"])
    ax.set_xlabel("Jenis File"); ax.set_ylabel("Compression Ratio (CR)")
    ax.set_title("Gambar 1a. CR — TXT, CSV, JSON (Error bars: +-1 SD)"); ax.legend()
    ax2 = axes[1]
    if pdf_rec:
        mp = [np.mean(_vv(pdf_rec, "compression_ratio", algorithm=a)) or 0 for a in ALGORITHMS]
        sp = [np.std(_vv(pdf_rec, "compression_ratio", algorithm=a), ddof=1) if len(_vv(pdf_rec,"compression_ratio",algorithm=a)) > 1 else 0 for a in ALGORITHMS]
        bars = ax2.bar([a.upper() for a in ALGORITHMS], mp, 0.5, yerr=sp,
                       color=[_ALGO_COLORS[a] for a in ALGORITHMS], alpha=0.85, capsize=4)
        for bar, m in zip(bars, mp):
            ax2.text(bar.get_x() + bar.get_width()/2, m*1.02, f"{m:.0f}", ha="center", fontsize=9, fontweight="bold")
        ax2.set_xlabel("Algoritma"); ax2.set_ylabel("CR")
        ax2.set_title("Gambar 1b. CR — PDF\n(PERHATIAN: PDF sintetis, hasil mungkin tidak representatif)")
    mpl_plt.tight_layout()
    mpl_plt.savefig(save / "graph1_compression_ratio.png", dpi=300, bbox_inches="tight")
    mpl_plt.close()

    # ── Grafik 2: Storage Efficiency ───────────────────────────────
    fig, ax = mpl_plt.subplots(figsize=(9, 5))
    means = [np.mean(_vv(valid, "storage_efficiency", algorithm=a)) or 0 for a in ALGORITHMS]
    stds  = [np.std(_vv(valid, "storage_efficiency", algorithm=a), ddof=1) if len(_vv(valid,"storage_efficiency",algorithm=a))>1 else 0 for a in ALGORITHMS]
    bars = ax.bar([a.upper() for a in ALGORITHMS], means, 0.5, yerr=stds,
                  color=[_ALGO_COLORS[a] for a in ALGORITHMS], alpha=0.85, capsize=5)
    for bar, m, s in zip(bars, means, stds):
        ax.text(bar.get_x()+bar.get_width()/2, min(m+s+0.5, 105),
                f"{m:.2f}%", ha="center", fontsize=9, fontweight="bold")
    ax.set_ylim(0, 110); ax.set_xlabel("Algoritma"); ax.set_ylabel("Storage Efficiency (%)")
    ax.set_title("Gambar 2. Storage Efficiency per Algoritma (Error bars: +-1 SD)")
    mpl_plt.tight_layout()
    mpl_plt.savefig(save / "graph2_storage_efficiency.png", dpi=300, bbox_inches="tight")
    mpl_plt.close()

    # ── Grafik 3 & 4: CT dan DT per algoritma per file type ───────
    for gnum, attr, gtitle, ylabel, fname in [
        (3, "compression_time_sec",   "Gambar 3. Compression Time",   "CT (detik)", "graph3_compression_time.png"),
        (4, "decompression_time_sec", "Gambar 4. Decompression Time", "DT (detik)", "graph4_decompression_time.png"),
    ]:
        fig, ax = mpl_plt.subplots(figsize=(11, 5))
        x_pos = np.arange(len(FILE_TYPES))
        for i, algo in enumerate(ALGORITHMS):
            means = [np.mean(_vv(valid, attr, algorithm=algo, file_type=ft)) or 0 for ft in FILE_TYPES]
            stds  = [np.std(_vv(valid, attr, algorithm=algo, file_type=ft), ddof=1) if len(_vv(valid, attr, algorithm=algo, file_type=ft)) > 1 else 0 for ft in FILE_TYPES]
            ax.bar(x_pos + i*w, means, w, yerr=stds, label=algo.upper(),
                   color=_ALGO_COLORS[algo], alpha=0.85, capsize=3)
        ax.set_yscale("log")
        ax.set_xticks(x_pos + w*1.5)
        ax.set_xticklabels([ft.upper() for ft in FILE_TYPES])
        ax.set_xlabel("Jenis File"); ax.set_ylabel(ylabel)
        ax.set_title(f"{gtitle} per Algoritma per Jenis File\n(log scale, Error bars: +-1 SD)")
        ax.legend()
        mpl_plt.tight_layout()
        mpl_plt.savefig(save / fname, dpi=300, bbox_inches="tight")
        mpl_plt.close()

    # ── Grafik 5 & 6: Upload/Download per Cloud Provider ──────────
    for gnum, attr, gtitle, ylabel, fname in [
        (5, "upload_time_sec",   "Gambar 5. Upload Time",   "Upload Time (detik)", "graph5_upload_time.png"),
        (6, "download_time_sec", "Gambar 6. Download Time", "Download Time (detik)", "graph6_download_time.png"),
    ]:
        fig, ax = mpl_plt.subplots(figsize=(10, 5))
        x_pos = np.arange(len(PLATFORMS))
        for i, algo in enumerate(ALGORITHMS):
            means = [np.mean(_vv(valid, attr, algorithm=algo, cloud_provider=p)) or 0 for p in PLATFORMS]
            stds  = [np.std(_vv(valid, attr, algorithm=algo, cloud_provider=p), ddof=1) if len(_vv(valid, attr, algorithm=algo, cloud_provider=p)) > 1 else 0 for p in PLATFORMS]
            ax.bar(x_pos + i*w, means, w, yerr=stds, label=algo.upper(),
                   color=_ALGO_COLORS[algo], alpha=0.85, capsize=4)
        ax.set_xlabel("Cloud Provider"); ax.set_ylabel(ylabel)
        ax.set_title(f"{gtitle} per Cloud Provider dan Algoritma\n(Error bars: +-1 SD)")
        ax.set_xticks(x_pos + w*1.5)
        ax.set_xticklabels([p.capitalize() for p in PLATFORMS])
        ax.legend()
        mpl_plt.tight_layout()
        mpl_plt.savefig(save / fname, dpi=300, bbox_inches="tight")
        mpl_plt.close()

    n = len(list(save.glob("*.png")))
    log.info(f"[VIZ] {n} grafik disimpan di: {save}/")
    print(f"[INFO] {n} grafik PNG disimpan di: {save}/")

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 12 — EXCEL EXPORT (4 sheet)
# ══════════════════════════════════════════════════════════════════════

FINAL_METRICS = [
    "compression_ratio","storage_efficiency","compression_time_sec",
    "decompression_time_sec","upload_time_sec","download_time_sec",
]


def export_excel(
    records:    list[ExperimentRecord],
    stats_rows: Optional[list[dict]] = None,
    out_path:   Optional[Path] = None,
) -> Path:
    try:
        from openpyxl import Workbook
        from openpyxl.styles import PatternFill, Font, Alignment
        from openpyxl.utils import get_column_letter
    except ImportError:
        log.error("[EXCEL] openpyxl tidak tersedia. Install: pip install openpyxl")
        raise

    _HDR  = "2E74B5"
    _ALT  = "EBF3FB"
    valid = [r for r in records if not r._error]

    def hdr_cell(ws, row, col, val):
        c = ws.cell(row=row, column=col, value=val)
        c.fill = PatternFill("solid", fgColor=_HDR)
        c.font = Font(bold=True, color="FFFFFF", size=10)
        c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)

    def alt_row(ws, row, ncols):
        fill = PatternFill("solid", fgColor=_ALT)
        for col in range(1, ncols+1):
            ws.cell(row=row, column=col).fill = fill

    wb  = Workbook()
    out = out_path or (RESULTS_DIR / XLSX_NAME)

    # Sheet 1: Raw Results
    ws1 = wb.active; ws1.title = "Raw Results"
    for col, h in enumerate(CSV_COLUMNS, 1):
        hdr_cell(ws1, 1, col, h.replace("_"," ").title())
    for ri, rec in enumerate(records, 2):
        row = rec.to_csv_row()
        for col, key in enumerate(CSV_COLUMNS, 1):
            ws1.cell(row=ri, column=col, value=row.get(key))
        if ri % 2 == 0: alt_row(ws1, ri, len(CSV_COLUMNS))
    for col in range(1, len(CSV_COLUMNS)+1):
        ws1.column_dimensions[get_column_letter(col)].width = 18
    ws1.freeze_panes = "A2"

    # Sheet 2: Statistical Analysis
    ws2 = wb.create_sheet("Statistical Analysis")
    sc  = ["metric","group_type","group","n","mean","std","ci_lo_95","ci_hi_95",
           "median","min","max","is_normal"]
    for col, h in enumerate(sc, 1): hdr_cell(ws2, 1, col, h.replace("_"," ").title())
    for ri, srow in enumerate(stats_rows or [], 2):
        for col, key in enumerate(sc, 1):
            ws2.cell(row=ri, column=col, value=srow.get(key))
        if ri % 2 == 0: alt_row(ws2, ri, len(sc))
    for col in range(1, len(sc)+1):
        ws2.column_dimensions[get_column_letter(col)].width = 16

    # Sheet 3: Mean Per Algorithm
    ws3 = wb.create_sheet("Mean Per Algorithm")
    mc  = ["algorithm"] + FINAL_METRICS + [f"{m}_sd" for m in FINAL_METRICS]
    for col, h in enumerate(mc, 1): hdr_cell(ws3, 1, col, h.replace("_"," ").title())
    for ri, algo in enumerate(ALGORITHMS, 2):
        sub  = [r for r in valid if r.algorithm == algo]
        row  = [algo]
        for m in FINAL_METRICS:
            vals = [getattr(r, m) for r in sub if getattr(r, m) > 0]
            row.append(round(float(np.mean(vals)), 6) if vals else 0)
        for m in FINAL_METRICS:
            vals = [getattr(r, m) for r in sub if getattr(r, m) > 0]
            row.append(round(float(np.std(vals, ddof=1)), 6) if len(vals) > 1 else 0)
        for col, val in enumerate(row, 1): ws3.cell(row=ri, column=col, value=val)
        if ri % 2 == 0: alt_row(ws3, ri, len(mc))
    for col in range(1, len(mc)+1):
        ws3.column_dimensions[get_column_letter(col)].width = 20

    # Sheet 4: Mean Per Cloud Provider
    ws4 = wb.create_sheet("Mean Per Cloud Provider")
    pc  = ["cloud_provider"] + FINAL_METRICS + [f"{m}_sd" for m in FINAL_METRICS]
    for col, h in enumerate(pc, 1): hdr_cell(ws4, 1, col, h.replace("_"," ").title())
    for ri, prov in enumerate(PLATFORMS, 2):
        sub  = [r for r in valid if r.cloud_provider == prov]
        row  = [prov]
        for m in FINAL_METRICS:
            vals = [getattr(r, m) for r in sub if getattr(r, m) > 0]
            row.append(round(float(np.mean(vals)), 6) if vals else 0)
        for m in FINAL_METRICS:
            vals = [getattr(r, m) for r in sub if getattr(r, m) > 0]
            row.append(round(float(np.std(vals, ddof=1)), 6) if len(vals) > 1 else 0)
        for col, val in enumerate(row, 1): ws4.cell(row=ri, column=col, value=val)
        if ri % 2 == 0: alt_row(ws4, ri, len(pc))
    for col in range(1, len(pc)+1):
        ws4.column_dimensions[get_column_letter(col)].width = 20

    wb.save(out)
    log.info(f"[EXCEL] results_final.xlsx disimpan: {out}")
    print(f"[INFO] Excel disimpan: {out}")
    return out

# ══════════════════════════════════════════════════════════════════════
# BAGIAN 13 — MAIN / CLI
# ══════════════════════════════════════════════════════════════════════

def _ensure_dirs() -> None:
    for d in ALL_DIRS:
        d.mkdir(parents=True, exist_ok=True)


def _flatten_stats(stats: dict) -> list[dict]:
    rows = []
    for metric, groups in (stats or {}).items():
        for gs in groups:
            rows.append({
                "metric": metric, "group_type": "algorithm", "group": gs.group,
                "n": gs.n, "mean": gs.mean, "std": gs.std,
                "ci_lo_95": gs.ci_lo, "ci_hi_95": gs.ci_hi,
                "median": gs.median, "min": gs.min_val,
                "max": gs.max_val, "is_normal": gs.is_normal,
            })
    return rows


def cmd_run(args) -> None:
    runner = BenchmarkRunner(
        platforms=args.platforms, algorithms=args.algorithms,
        sizes=args.sizes, types=args.types, repeat=args.repeat,
    )
    with CSVLogger() as csv_log:
        records = runner.run_all(csv_log)
    print_summary_table(records)
    stats = run_statistical_analysis(records)
    export_excel(records, stats_rows=_flatten_stats(stats))
    generate_all_graphs(records)
    print("\n[INFO] Pipeline selesai. Semua output tersimpan.\n")


def cmd_analyze(args) -> None:
    csv_files = sorted(RESULTS_DIR.glob("results_raw*.csv"), reverse=True)
    if not csv_files:
        print("[ERROR] Tidak ada results_raw.csv. Jalankan eksperimen dulu.")
        sys.exit(1)
    print(f"[INFO] Membaca: {csv_files[0]}")
    records = load_csv(csv_files[0])
    print_summary_table(records)
    stats = run_statistical_analysis(records)
    export_excel(records, stats_rows=_flatten_stats(stats))
    generate_all_graphs(records)


def cmd_gen_dataset(args) -> None:
    types = args.types or list(FILE_TYPES)
    sizes = args.sizes or list(FILE_SIZES_MB)
    for ft in types:
        for sz in sizes:
            DatasetGenerator.generate(ft, sz)
    print("[INFO] Dataset selesai dibuat.")


def main() -> None:
    _ensure_dirs()
    setup_logging()

    log.info("=" * 65)
    log.info("  PIPELINE KOMPRESI LOSSLESS MULTI-CLOUD — v3.0 (single file)")
    log.info("  Asep Badrusalam | Teknik Informatika | Untirta")
    log.info("=" * 65)

    # Load .env jika tersedia
    try:
        from dotenv import load_dotenv
        load_dotenv()
        log.info("[INFO] .env loaded.")
    except ImportError:
        log.warning("[WARNING] python-dotenv tidak tersedia. Pastikan env vars sudah di-set manual.")

    # Set seed global
    random.seed(RANDOM_SEED)
    np.random.seed(RANDOM_SEED)

    parser = argparse.ArgumentParser(
        description=(
            "Pipeline Kompresi Lossless Multi-Cloud\n"
            "Evaluasi GZIP, Brotli, LZMA, Zstandard\n"
            "pada Supabase Storage, Backblaze B2, Dropbox API"
        ),
        formatter_class=argparse.RawTextHelpFormatter,
    )
    parser.add_argument("--analyze",     action="store_true", help="Analisis CSV terbaru saja")
    parser.add_argument("--gen-dataset", action="store_true", help="Hanya buat dataset lokal")
    parser.add_argument("--platforms",   nargs="+", choices=list(PLATFORMS), default=list(PLATFORMS))
    parser.add_argument("--algorithms",  nargs="+", choices=list(ALGORITHMS), default=list(ALGORITHMS))
    parser.add_argument("--sizes",       nargs="+", type=int, choices=list(FILE_SIZES_MB), default=list(FILE_SIZES_MB))
    parser.add_argument("--types",       nargs="+", choices=list(FILE_TYPES), default=list(FILE_TYPES))
    parser.add_argument("--repeat",      type=int, default=REPEAT,
                        help=f"Jumlah pengulangan per skenario (default: {REPEAT}, WAJIB 3 untuk jurnal)")

    args = parser.parse_args()

    if args.repeat != 3:
        log.warning(f"[WARNING] repeat={args.repeat} — spesifikasi jurnal WAJIB 3.")

    if args.analyze:
        cmd_analyze(args)
    elif getattr(args, "gen_dataset", False):
        cmd_gen_dataset(args)
    else:
        cmd_run(args)


if __name__ == "__main__":
    main()

