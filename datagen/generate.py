"""Bộ sinh dữ liệu CRM/ERP có tính xác định: cùng --seed -> cùng bytes SQL.

Dùng:  python generate.py --seed 28 > seed.sql
Chỉ dùng thư viện chuẩn (random.Random(seed)), không phụ thuộc giờ hệ thống.
"""
import argparse
import datetime as dt
import hashlib
import random

REGIONS = ["Hà Nội", "TP.HCM", "Đà Nẵng", "Hải Phòng", "Cần Thơ", "Bình Dương", "Đồng Nai", "Khánh Hòa"]
SEGMENTS = [("sme", 0.55), ("mid", 0.32), ("enterprise", 0.13)]
CAPS = {"sme": 400_000_000, "mid": 2_000_000_000, "enterprise": 10_000_000_000}
MIN_CREDIT = {"sme": 50_000_000, "mid": 300_000_000, "enterprise": 1_500_000_000}
ORDER_RANGE = {"sme": (2, 60), "mid": (10, 250), "enterprise": (50, 900)}  # triệu VND
PREFIX = ["Công ty TNHH", "Công ty Cổ phần", "Công ty TNHH MTV", "Tập đoàn", "Doanh nghiệp tư nhân"]
CORE = ["An Phát", "Bình Minh", "Hưng Thịnh", "Phú Gia", "Thành Công", "Việt Tiến", "Đại Dương", "Hoàng Long",
        "Sao Mai", "Tân Á", "Kim Ngân", "Minh Khang", "Nam Việt", "Trường Sơn", "Hòa Bình", "Đông Á",
        "Phương Nam", "Quang Minh", "Hải Âu", "Lạc Hồng", "Thiên Phúc", "Vạn Xuân", "Gia Huy", "Ngọc Lan",
        "Bảo Tín", "Cát Tường", "Hồng Hà", "Mekong", "Sông Hàn", "Tây Nguyên"]
FIELD = ["Thương mại", "Xây dựng", "Logistics", "Dược phẩm", "Giáo dục", "Bất động sản", "Thực phẩm",
         "Công nghệ", "Kế toán", "In ấn", "Nội thất", "Du lịch"]
REASONS = ["Mở rộng chi nhánh mới", "Tăng đơn hàng mùa cao điểm", "Dự án trang bị văn phòng",
           "Bổ sung vốn lưu động", "Hợp đồng khung với khách lớn", "Thay mới thiết bị in ấn"]
BASE = dt.datetime(2026, 11, 30, 9, 0, 0, tzinfo=dt.timezone.utc)


def q(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def ts(rng: random.Random, max_days: int) -> str:
    t = BASE - dt.timedelta(days=rng.randint(0, max_days), minutes=rng.randint(0, 1439))
    return q(t.isoformat())


def pick_segment(rng):
    r, acc = rng.random(), 0.0
    for seg, w in SEGMENTS:
        acc += w
        if r <= acc:
            return seg
    return "sme"


def generate(seed: int, n_accounts=200, n_orders=2000, n_requests=300):
    rng = random.Random(seed)
    out = ["-- day28 seed data, seed=%d" % seed, "BEGIN;"]
    accounts, used = [], set()
    for i in range(n_accounts):
        acc_id = f"C-{1001 + i}"
        while True:
            name = f"{rng.choice(PREFIX)} {rng.choice(FIELD)} {rng.choice(CORE)}"
            if name not in used:
                used.add(name)
                break
        seg = pick_segment(rng)
        credit = rng.randrange(MIN_CREDIT[seg], CAPS[seg] + 1, 1_000_000) // 10_000_000 * 10_000_000
        credit = max(MIN_CREDIT[seg], min(credit, CAPS[seg]))
        status = rng.choices(["active", "paused", "pending"], [0.82, 0.1, 0.08])[0]
        accounts.append((acc_id, seg))
        out.append("INSERT INTO crm.accounts VALUES (%s,%s,%s,%s,%s,%d,%s);" % (
            q(acc_id), q(name), q(rng.choice(REGIONS)), q(seg), q(status), credit, ts(rng, 400)))
    for i in range(n_orders):
        acc_id, seg = rng.choice(accounts)
        lo, hi = ORDER_RANGE[seg]
        amount = rng.randint(lo, hi) * 1_000_000
        status = rng.choices(["draft", "confirmed", "paid"], [0.15, 0.35, 0.5])[0]
        out.append("INSERT INTO erp.orders VALUES (%s,%s,%d,%s,%s);" % (
            q(f"O-{200001 + i}"), q(acc_id), amount, q(status), ts(rng, 180)))
    for i in range(n_requests):
        acc_id, seg = rng.choice(accounts)
        req = rng.randint(1, max(1, CAPS[seg] // 10_000_000 // 4)) * 10_000_000
        status = rng.choices(["submitted", "approved", "rejected"], [0.3, 0.45, 0.25])[0]
        key = "seed-" + hashlib.sha256(f"{seed}:{i}".encode()).hexdigest()[:16]
        out.append("INSERT INTO erp.credit_requests VALUES (%s,%s,%d,%s,%s,%s,%s);" % (
            q(f"R-{100001 + i}"), q(acc_id), req, q(rng.choice(REASONS)), q(status), q(key), ts(rng, 120)))
    out.append("COMMIT;")
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=28)
    ap.add_argument("--accounts", type=int, default=200)
    ap.add_argument("--orders", type=int, default=2000)
    ap.add_argument("--requests", type=int, default=300)
    a = ap.parse_args()
    import sys
    sys.stdout.buffer.write(generate(a.seed, a.accounts, a.orders, a.requests).encode("utf-8"))
