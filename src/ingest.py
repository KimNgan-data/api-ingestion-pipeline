import json
import logging
import os
from datetime import date
import time

import pandas as pd
import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

URL = "https://jsonplaceholder.typicode.com/posts"
PAGE_SIZE = 10
TRUONG_BAT_BUOC = ["id", "userId", "title"]
MA_THU_LAI = {429, 500, 502, 503, 504}


def goi_api(url, params=None, so_lan_thu=3):
    for lan in range(1, so_lan_thu + 1):
        try:
            r = requests.get(url, params=params, timeout=10)
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
            loi = f"Lỗi mạng: {e.__class__.__name__}"
        else:
            if r.status_code == 200:
                return r.json()
            if r.status_code not in MA_THU_LAI:
                raise RuntimeError(f"Mã {r.status_code}, không thử lại")
            loi = f"Mã {r.status_code}"
        logging.warning("Lần %d/%d thất bại: %s", lan, so_lan_thu, loi)
        if lan == so_lan_thu:
            raise RuntimeError(f"Hết lần thử: {loi}")
        time.sleep(2 ** (lan - 1))


def lay_tat_ca(page_size=PAGE_SIZE):
    ket_qua, page = [], 1
    while True:
        rows = goi_api(URL, {"_page": page, "_limit": page_size})
        if not rows:
            break
        ket_qua += rows
        page += 1
    return ket_qua


def tach_hop_le(ban_ghi):
    hop_le, loi = [], []
    for b in ban_ghi:
        thieu = [t for t in TRUONG_BAT_BUOC if b.get(t) in (None, "")]
        if thieu:
            loi.append({"ban_ghi": b, "thieu": thieu})
        else:
            hop_le.append(b)
    return hop_le, loi


def lam_sach(hop_le):
    df = pd.DataFrame(hop_le)
    so_truoc = len(df)
    df = df.drop_duplicates(subset="id")
    if so_truoc != len(df):
        logging.warning("Da bo %d ban ghi trung id", so_truoc -len(df))
    df["title"] = df["title"].str.strip().str.lower()
    return df


def main():
    ban_ghi = lay_tat_ca()
    hop_le, loi = tach_hop_le(ban_ghi)
    df = lam_sach(hop_le)

    os.makedirs("data/bronze", exist_ok=True)
    duong_dan_parquet = f"data/bronze/posts_{date.today().isoformat()}.parquet"
    df.to_parquet(duong_dan_parquet, index=False)

    with open("loi.json", "w", encoding="utf-8") as f:
        json.dump(loi, f, ensure_ascii=False, indent=2)

    logging.info("Lấy %d bản ghi, hợp lệ %d, lỗi %d, sau làm sạch còn %d -> %s",
                 len(ban_ghi), len(hop_le), len(loi), len(df), duong_dan_parquet)


if __name__ == "__main__":
    main()