"""Build fixed real edge cases and a read-only V1 business oracle.

Run in an isolated Phase 3 container before any V2 tuning. No article text,
keys or HDFS paths are published. Only the disposable writer's own HDFS
prefix is removed after checksum verification.

Kiểm tra thủ công theo số thứ tự gửi (từ 0), không công bố nội dung bài.
Hai tiêu đề ở 0 và 1 cùng nêu thương vong và địa bàn, dùng lời khác
nhau. Các tin 8–10 và 11–13 có mô tả bổ sung về cùng địa điểm, loại
phương tiện và sự cố. Cả ba nhóm phải qua L1 và gắn vào ba sự kiện
riêng. Cặp 3–4 là tin thời tiết đăng lại khác nguồn. Cặp 6–7 là tin
tai nạn có hai URL của một báo. V1 xác nhận trùng ở cả hai cặp. Bài 2
bị lọc, bài 5 vào hàng duyệt, bài 14 đến muộn hơn 48 giờ so với thứ
tự đăng, bài 15 gửi lại khóa của bài 1. Đây là kiểm tra tính tương
đương khi chia partition, không phải bộ nhãn độ chính xác độc lập.
"""
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from phase3.dataset import encode
from phase3.pipeline import Sink, prepare
from phase3.v2.index import Index

EXPECTED = "102a82e62408adafe2dd8b16d713131c024069fba41045b6f5af70380b6f2808"
# Choose from the existing diagnostic, without changing article content/time.
# 0/6, 393/394/395 and 396/397/399 cover distinct reports of one incident.
# 18/17 are syndicated weather, 377/378 are two URLs for one report.
# 7 and 369 were identified in the V1 dry run as negative and review
# controls. Pin them here so a classifier change fails the oracle.
SEQ = (0,6,7,18,17,369,377,378,393,394,395,396,397,399,363,6)
ROOT = Path("/work")
ORACLE = Path(__file__).resolve().parent/"reports/oracle.json"


def lock(path, payload):
    if path.exists():
        if path.read_bytes() != payload:
            raise ValueError(f"refusing to replace existing output {path}")
    else:
        temp = path.with_suffix(".partial")
        temp.write_bytes(payload)
        temp.rename(path)


def cases():
    raw = (ROOT/"extended.json").read_bytes()
    if sha256(raw).hexdigest() != EXPECTED:
        raise ValueError("wrong diagnostic dataset")
    rows = json.loads(raw)["diagnostic"]
    return [dict(rows[i],_partition=seq) for seq,i in enumerate(SEQ)]


def verify(path, rows):
    sink = Sink(path, 0)
    index = Index()
    try:
        replay = 0
        negative = 0
        ids = [r["article_key"] for r in rows]
        for seq, r in enumerate(rows):
            message = dict(sequence_number=seq, message_id=ids[seq], article_id=ids[seq], payload=r["article"])
            obj = json.loads(prepare(encode(message)))
            trial = obj["row"].copy()
            stats = sink.accept(obj, lambda step: None)
            if stats.get("replay"):
                replay += 1
                continue
            current, _ = index.tag(trial)
            if trial != obj["row"]:
                raise AssertionError(f"L1 mismatch at sequence {seq}")
            index.append(current)
            negative += trial["accident_label"]=="not_accident"
            print(seq, trial["accident_label"], trial["duplicate_status"], stats["candidates"],flush=True)
        audit = sink.audit()
        if set(audit.pop("ids")) != set(ids) or replay!=1 or not negative or not all(audit["checks"].values()):
            raise AssertionError(("V1 validation failed", replay, negative, audit["checks"]))
        links = sink.db.execute("""SELECT article_key,event_id,decision FROM canonical_event_articles""").fetchall()
        linked = {k:e for k,e,_ in links}
        reviews = sink.db.execute("SELECT article_key FROM canonical_match_reviews WHERE status='pending'").fetchall()
        copies = [(ids.index(k),ids.index(json.loads(payload)["duplicate_of_article_key"])) for k,payload in
                  sink.db.execute("SELECT id,payload FROM receipts").fetchall() if json.loads(payload)["is_duplicate"]]
        matched = [(ids.index(k),ids.index(anchor)) for k,e,choice in links if choice=="matched"
                   for anchor,e2,choice2 in links if e==e2 and choice2=="new_event"]
        print("duplicate -> original", sorted(copies), "matched -> anchor", sorted(matched),
              "reviews", sorted(ids.index(k) for k, in reviews))
        for n in (4,8):
            for pairs in (copies,matched):
                if not any(x%n != y%n for x,y in pairs):
                    raise AssertionError("missing cross-partition pair")
        if not reviews or len(linked)!=len(links):
            raise AssertionError("missing review or duplicate membership")
        return audit
    finally:
        sink.store.close()
        sink.close()


def main():
    rows = cases()
    with TemporaryDirectory(dir=ROOT,prefix="v2-oracle-") as temp:
        audit = verify(Path(temp), rows)
    lock(ROOT/"v2edges.json",encode(rows))
    lock(ORACLE,(json.dumps({"audit":audit},sort_keys=True,indent=2)+"\n").encode())
    print(sha256(encode(rows)).hexdigest(), audit["counts"])


if __name__=="__main__":
    main()
