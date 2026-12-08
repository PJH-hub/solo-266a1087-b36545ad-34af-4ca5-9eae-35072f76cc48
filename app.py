"""门店价目副本 / 主库调价队列 —— 跳过与追赶演练页。

核心语义：
  * 主库调价队列按提交顺序排列，队首（最旧）一笔可以跳过，后续改价按顺序试跑。
  * 每条改价要求副本上的“原价 + 版本”同时匹配；不匹配就在整笔事务之前停下，
    报出事务、商品、预期值与实有值。试跑永不写库。
  * 一次试跑使用同一快照（副本 + 队列 + 同步游标）；从试跑到确认之间，
    副本或队列任何变动都会改变快照指纹，确认因此被拒绝，必须重新试跑。
  * 确认时在一个 SQLite 事务里提交“跳过队首 + 后续改价”，并推进同步游标；
    事务内会重新校验指纹与每一笔原价/版本，任何不符则整笔回滚。
  * 页面始终可以更正副本的价格和版本（这是演练的一部分，但会让旧试跑失效）。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import uuid
from contextlib import closing
from datetime import datetime, timezone

from flask import Flask, flash, g, redirect, render_template, request, url_for

APP_ROOT = os.path.abspath(os.path.dirname(__file__))
DB_PATH = os.environ.get("PRICE_DEMO_DB", os.path.join(APP_ROOT, "data", "pricecopy.db"))
SEED_PATH = os.environ.get("PRICE_DEMO_SEED", os.path.join(APP_ROOT, "seed", "seed.json"))
TRIAL_TTL_SECONDS = 15 * 60

app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET", "demo-secret-key-not-for-production")
_db_lock = threading.Lock()


# ---------------------------------------------------------------------------
# 数据库
# ---------------------------------------------------------------------------
SCHEMA = """
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS branch_products (
    id            TEXT PRIMARY KEY,
    sku           TEXT NOT NULL UNIQUE,
    name          TEXT NOT NULL,
    price_cents   INTEGER NOT NULL,
    version       INTEGER NOT NULL,
    updated_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS main_queue (
    seq           INTEGER PRIMARY KEY,
    txn_id        TEXT NOT NULL,
    txn_label     TEXT NOT NULL,
    sku           TEXT NOT NULL,
    old_price     INTEGER NOT NULL,
    new_price     INTEGER NOT NULL,
    expected_ver  INTEGER NOT NULL,
    new_ver       INTEGER NOT NULL,
    submitted_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_state (
    id            INTEGER PRIMARY KEY CHECK (id = 1),
    cursor_seq    INTEGER NOT NULL DEFAULT 0,
    revision      INTEGER NOT NULL DEFAULT 0,
    updated_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS trials (
    id            TEXT PRIMARY KEY,
    created_at    TEXT NOT NULL,
    expires_at    TEXT NOT NULL,
    fingerprint   TEXT NOT NULL,
    payload       TEXT NOT NULL,
    accepted      INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS audit_log (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    at            TEXT NOT NULL,
    action        TEXT NOT NULL,
    detail        TEXT NOT NULL
);
"""


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db() -> None:
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    with closing(connect()) as conn:
        conn.executescript(SCHEMA)
        conn.execute(
            "INSERT OR IGNORE INTO sync_state (id, cursor_seq, revision, updated_at) "
            "VALUES (1, 0, 0, ?)",
            (now_iso(),),
        )
        count = conn.execute("SELECT COUNT(*) AS n FROM main_queue").fetchone()["n"]
        if count == 0 and os.path.exists(SEED_PATH):
            load_seed(conn)


def load_seed(conn: sqlite3.Connection) -> None:
    with open(SEED_PATH, encoding="utf-8") as fh:
        seed = json.load(fh)
    for row in seed["products"]:
        conn.execute(
            "INSERT INTO branch_products (id, sku, name, price_cents, version, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (row["sku"], row["sku"], row["name"], row["price_cents"], row["version"], now_iso()),
        )
    for row in seed["queue"]:
        conn.execute(
            "INSERT INTO main_queue (seq, txn_id, txn_label, sku, old_price, new_price, "
            "expected_ver, new_ver, submitted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                row["seq"], row["txn_id"], row["txn_label"], row["sku"],
                row["old_price"], row["new_price"], row["expected_ver"], row["new_ver"],
                row["submitted_at"],
            ),
        )
    conn.execute(
        "UPDATE sync_state SET revision = revision + 1, updated_at = ? WHERE id = 1",
        (now_iso(),),
    )


def bump_revision(conn: sqlite3.Connection) -> int:
    conn.execute(
        "UPDATE sync_state SET revision = revision + 1, updated_at = ? WHERE id = 1",
        (now_iso(),),
    )
    return conn.execute("SELECT revision FROM sync_state WHERE id = 1").fetchone()["revision"]


def audit(conn: sqlite3.Connection, action: str, detail: str) -> None:
    conn.execute(
        "INSERT INTO audit_log (at, action, detail) VALUES (?, ?, ?)",
        (now_iso(), action, detail),
    )


def get_db() -> sqlite3.Connection:
    if "db" not in g:
        g.db = connect()
    return g.db


@app.teardown_appcontext
def close_db(_exc):
    conn = g.pop("db", None)
    if conn is not None:
        conn.close()


# ---------------------------------------------------------------------------
# 快照、指纹与推演（只读，绝不写业务表）
# ---------------------------------------------------------------------------
def money(cents: int | None) -> str:
    if cents is None:
        return "—"
    return f"¥{cents / 100:.2f}"


def snapshot(conn: sqlite3.Connection) -> dict:
    """同一时点的只读快照：副本全部行、队列全部行、同步游标和修订号。

    若当前连接不在事务中，则用一个 DEFERRED 读事务把三条 SELECT 包在一起，
    保证读到的副本与队列来自同一时点（WAL 下读事务看到一致的快照）。
    """
    own_txn = not conn.in_transaction
    if own_txn:
        conn.execute("BEGIN DEFERRED")
    try:
        products = [dict(r) for r in conn.execute(
            "SELECT id, sku, name, price_cents, version FROM branch_products ORDER BY sku"
        )]
        queue = [dict(r) for r in conn.execute(
            "SELECT seq, txn_id, txn_label, sku, old_price, new_price, expected_ver, new_ver, "
            "submitted_at FROM main_queue ORDER BY seq"
        )]
        state = dict(conn.execute(
            "SELECT cursor_seq, revision FROM sync_state WHERE id = 1"
        ).fetchone())
    finally:
        if own_txn:
            conn.execute("COMMIT")
    return {"products": products, "queue": queue, "state": state}


def fingerprint(snap: dict) -> str:
    """内容指纹：副本/队列/游标任何变化都会改变它。"""
    canonical = json.dumps(
        {
            "products": snap["products"],
            "queue": snap["queue"],
            "cursor": snap["state"]["cursor_seq"],
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def pending_queue(snap: dict) -> list[dict]:
    cursor = snap["state"]["cursor_seq"]
    return [q for q in snap["queue"] if q["seq"] > cursor]


def main_targets(snap: dict) -> dict:
    """主库视角的最新目标值：该商品在队列中最后一条改价的 new_price/new_ver。"""
    targets: dict[str, dict] = {}
    for q in snap["queue"]:
        targets[q["sku"]] = {
            "price_cents": q["new_price"],
            "version": q["new_ver"],
            "seq": q["seq"],
            "txn_label": q["txn_label"],
        }
    return targets


def simulate(conn: sqlite3.Connection) -> dict:
    """用同一快照推演：先跳队首一次，再按提交顺序试跑后续改价。

    返回可持久化/展示的 payload；不写任何业务表。
    """
    snap = snapshot(conn)
    fp = fingerprint(snap)
    pending = pending_queue(snap)
    products = {p["sku"]: dict(p) for p in snap["products"]}
    result: dict = {
        "fingerprint": fp,
        "snapshot": {
            "cursor_seq": snap["state"]["cursor_seq"],
            "revision": snap["state"]["revision"],
            "products": snap["products"],
            "pending": pending,
        },
        "skipped": None,
        "applied": [],
        "conflict": None,
        "trailing_mismatches": [],
        "final_products": [],
        "queue_tail_reached": False,
        "summary": "",
    }
    if not pending:
        result["queue_tail_reached"] = True
        result["final_products"] = sorted(products.values(), key=lambda p: p["sku"])
        result["summary"] = "队列已空，没有可跳过的队首，也没有后续改价。"
        return result

    head = pending[0]
    head_product = products.get(head["sku"])
    result["skipped"] = {
        "seq": head["seq"], "txn_id": head["txn_id"], "txn_label": head["txn_label"],
        "sku": head["sku"],
        "name": head_product["name"] if head_product else None,
        "old_price": head["old_price"], "new_price": head["new_price"],
        "expected_ver": head["expected_ver"], "new_ver": head["new_ver"],
        "product_found": head_product is not None,
        "copy_price": head_product["price_cents"] if head_product else None,
        "copy_version": head_product["version"] if head_product else None,
    }

    for q in pending[1:]:
        p = products.get(q["sku"])
        # 先比较原价，再比较版本；任一项不符 -> 整笔事务在应用之前停下
        if p is None:
            result["conflict"] = {
                "seq": q["seq"], "txn_id": q["txn_id"], "txn_label": q["txn_label"],
                "sku": q["sku"], "name": None, "field": "sku",
                "expected_text": q["sku"], "actual_text": "副本中无此商品",
                "expected_price": q["old_price"], "actual_price": None,
                "expected_version": q["expected_ver"], "actual_version": None,
                "mismatches": [{"field": "sku",
                                "expected_text": q["sku"], "actual_text": "副本中无此商品"}],
                "detail": f"副本中没有商品 {q['sku']}",
            }
            break
        mismatches = []
        if p["price_cents"] != q["old_price"]:
            mismatches.append({
                "field": "price",
                "expected": q["old_price"], "actual": p["price_cents"],
                "expected_text": money(q["old_price"]), "actual_text": money(p["price_cents"]),
            })
        if p["version"] != q["expected_ver"]:
            mismatches.append({
                "field": "version",
                "expected": q["expected_ver"], "actual": p["version"],
                "expected_text": str(q["expected_ver"]), "actual_text": str(p["version"]),
            })
        if mismatches:
            first = mismatches[0]
            result["conflict"] = {
                "seq": q["seq"], "txn_id": q["txn_id"], "txn_label": q["txn_label"],
                "sku": q["sku"], "name": p["name"], "field": first["field"],
                "expected": first["expected"], "actual": first["actual"],
                "expected_text": first["expected_text"], "actual_text": first["actual_text"],
                "expected_price": q["old_price"], "actual_price": p["price_cents"],
                "expected_version": q["expected_ver"], "actual_version": p["version"],
                "mismatches": mismatches,
                "detail": "；".join(
                    f"{m['field']} 预期 {m['expected_text']} / 实有 {m['actual_text']}"
                    for m in mismatches
                ),
            }
            break
        # 匹配 -> 只在推演副本上应用
        before = dict(p)
        p["price_cents"] = q["new_price"]
        p["version"] = q["new_ver"]
        result["applied"].append({
            "seq": q["seq"], "txn_id": q["txn_id"], "txn_label": q["txn_label"],
            "sku": q["sku"], "name": p["name"],
            "old_price": before["price_cents"], "new_price": q["new_price"],
            "old_version": before["version"], "new_version": q["new_ver"],
        })
    else:
        result["queue_tail_reached"] = True

    result["final_products"] = sorted(products.values(), key=lambda p: p["sku"])

    # 走到队尾后：列出“队首涉及的商品”在推演结果里仍与主库不符的价格或版本。
    if result["queue_tail_reached"]:
        targets = main_targets(snap)
        for sku in sorted({head["sku"]}):
            target = targets.get(sku)
            if target is None:
                continue
            simulated = products.get(sku)
            issues = []
            if simulated is None:
                issues.append({"field": "sku", "expected_text": sku,
                               "actual_text": "商品不存在"})
            else:
                if simulated["price_cents"] != target["price_cents"]:
                    issues.append({
                        "field": "price",
                        "expected_text": money(target["price_cents"]),
                        "actual_text": money(simulated["price_cents"]),
                    })
                if simulated["version"] != target["version"]:
                    issues.append({
                        "field": "version",
                        "expected_text": str(target["version"]),
                        "actual_text": str(simulated["version"]),
                    })
            if issues:
                result["trailing_mismatches"].append({
                    "sku": sku,
                    "name": simulated["name"] if simulated else None,
                    "price_text": money(simulated["price_cents"]) if simulated else "—",
                    "version_text": str(simulated["version"]) if simulated else "—",
                    "issues": issues,
                })

    if result["conflict"]:
        c = result["conflict"]
        result["summary"] = (
            f"跳过队列第 {head['seq']} 笔（{head['txn_label']}）后，"
            f"第 {c['seq']} 笔（{c['txn_label']}，事务 {c['txn_id']}）校验失败，"
            f"整笔事务未执行；此前成功推演 {len(result['applied'])} 笔。"
        )
    else:
        result["summary"] = (
            f"跳过队列第 {head['seq']} 笔（{head['txn_label']}），"
            f"后续 {len(result['applied'])} 笔全部匹配并推演成功，已走到队尾。"
        )
    return result


# ---------------------------------------------------------------------------
# 试跑记录
# ---------------------------------------------------------------------------
def persist_trial(conn: sqlite3.Connection, payload: dict) -> str:
    trial_id = str(uuid.uuid4())
    created = datetime.now(timezone.utc)
    expires = created.timestamp() + TRIAL_TTL_SECONDS
    conn.execute("UPDATE trials SET accepted = 2 WHERE accepted = 0")  # 旧试跑被新试跑取代
    conn.execute(
        "INSERT INTO trials (id, created_at, expires_at, fingerprint, payload, accepted) "
        "VALUES (?, ?, ?, ?, ?, 0)",
        (
            trial_id,
            created.isoformat(timespec="seconds"),
            datetime.fromtimestamp(expires, timezone.utc).isoformat(timespec="seconds"),
            payload["fingerprint"],
            json.dumps(payload, ensure_ascii=False),
        ),
    )
    conn.execute("DELETE FROM trials WHERE expires_at < ? AND accepted = 0", (now_iso(),))
    return trial_id


def find_current_trial(conn: sqlite3.Connection) -> dict | None:
    row = conn.execute(
        "SELECT * FROM trials WHERE accepted = 0 ORDER BY rowid DESC LIMIT 1"
    ).fetchone()
    if row is None:
        return None
    trial = dict(row)
    trial["payload"] = json.loads(trial["payload"])
    trial["stale"] = trial["fingerprint"] != fingerprint(snapshot(conn))
    trial["expired"] = trial["expires_at"] < now_iso()
    return trial


class StaleTrial(Exception):
    pass


def commit_trial(trial_id: str) -> dict:
    """一个写事务：校验试跑 -> 二次校验快照与每笔原价/版本 -> 应用 + 跳过 + 推进游标。"""
    with _db_lock, closing(connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("SELECT * FROM trials WHERE id = ?", (trial_id,)).fetchone()
            if row is None or row["accepted"] != 0:
                raise StaleTrial("找不到待确认的试跑，或该试跑已处理。请重新试跑。")
            if row["expires_at"] < now_iso():
                raise StaleTrial("试跑已过期，请重新试跑后再确认。")
            payload = simulate(conn)
            if payload["fingerprint"] != row["fingerprint"]:
                raise StaleTrial("从试跑到确认之间副本或队列有变动，拒绝确认。请重新试跑。")
            if payload["skipped"] is None:
                raise StaleTrial("队列已空，没有可跳过的队首。请刷新页面。")
            if payload["conflict"] is not None:
                raise StaleTrial(
                    f"试跑在事务 {payload['conflict']['txn_id']} 处停止，未走到队尾，不能提交。"
                    "请处理冲突后重新试跑。"
                )
            pending = payload["snapshot"]["pending"]
            for q in pending[1:]:  # 队首整笔跳过，不改副本
                current = conn.execute(
                    "SELECT price_cents, version FROM branch_products WHERE sku = ?",
                    (q["sku"],),
                ).fetchone()
                if (current is None
                        or current["price_cents"] != q["old_price"]
                        or current["version"] != q["expected_ver"]):
                    raise StaleTrial(
                        f"提交校验失败：事务 {q['txn_id']} 的商品 {q['sku']} 原价/版本已变化。"
                        "整笔事务回滚，请重新试跑。"
                    )
                conn.execute(
                    "UPDATE branch_products SET price_cents = ?, version = ?, updated_at = ? "
                    "WHERE sku = ?",
                    (q["new_price"], q["new_ver"], now_iso(), q["sku"]),
                )
            last_seq = pending[-1]["seq"]
            conn.execute(
                "UPDATE sync_state SET cursor_seq = ?, revision = revision + 1, updated_at = ? "
                "WHERE id = 1",
                (last_seq, now_iso()),
            )
            conn.execute("UPDATE trials SET accepted = 1 WHERE id = ?", (trial_id,))
            audit(conn, "commit", json.dumps({
                "skipped_seq": payload["skipped"]["seq"],
                "applied": [a["seq"] for a in payload["applied"]],
                "cursor_seq": last_seq,
                "trial_fingerprint": row["fingerprint"][:12],
            }, ensure_ascii=False))
            conn.execute("COMMIT")
            return payload
        except Exception:
            conn.execute("ROLLBACK")
            raise


def reject_trial(trial_id: str, reason: str) -> None:
    with _db_lock, closing(connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute("UPDATE trials SET accepted = 2 WHERE id = ? AND accepted = 0", (trial_id,))
            audit(conn, "stale_reject", json.dumps(
                {"trial_id": trial_id, "reason": reason}, ensure_ascii=False
            ))
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise


# ---------------------------------------------------------------------------
# 路由
# ---------------------------------------------------------------------------
@app.get("/")
def index():
    conn = get_db()
    snap = snapshot(conn)
    pending = pending_queue(snap)
    products = {p["sku"]: p for p in snap["products"]}
    head = pending[0] if pending else None
    trial = find_current_trial(conn)
    targets = main_targets(snap)
    last_seq = snap["queue"][-1]["seq"] if snap["queue"] else 0
    mismatched = [
        p for p in snap["products"]
        if p["sku"] in targets
        and (p["price_cents"] != targets[p["sku"]]["price_cents"]
             or p["version"] != targets[p["sku"]]["version"])
    ]
    trial_applied = set()
    conflict_seq = None
    if trial is not None:
        trial_applied = {a["seq"] for a in trial["payload"]["applied"]}
        if trial["payload"]["conflict"]:
            conflict_seq = trial["payload"]["conflict"]["seq"]
    history = [dict(r) for r in conn.execute(
        "SELECT * FROM audit_log ORDER BY id DESC LIMIT 12"
    )]
    return render_template(
        "index.html",
        snap=snap, pending=pending, head=head, products=products,
        trial=trial, history=history, targets=targets, mismatched=mismatched,
        trial_applied=trial_applied, conflict_seq=conflict_seq,
        money=money, last_seq=last_seq,
    )


@app.post("/trial")
def start_trial():
    conn = get_db()
    with _db_lock:
        conn.execute("BEGIN IMMEDIATE")
        try:
            payload = simulate(conn)
            if payload["skipped"] is None:
                conn.execute("ROLLBACK")
                flash("队列已空：没有可跳过的队首，无法试跑。", "error")
                return redirect(url_for("index"))
            trial_id = persist_trial(conn, payload)
            audit(conn, "trial", json.dumps({
                "trial_id": trial_id,
                "skipped_seq": payload["skipped"]["seq"],
                "applied": [a["seq"] for a in payload["applied"]],
                "conflict_seq": payload["conflict"]["seq"] if payload["conflict"] else None,
                "fingerprint": payload["fingerprint"][:12],
                "snapshot_revision": payload["snapshot"]["revision"],
            }, ensure_ascii=False))
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
    flash("试跑完成：结果只读，未写入任何价目数据。", "ok")
    return redirect(url_for("index"))


@app.post("/confirm")
def confirm():
    trial_id = request.form.get("trial_id", "")
    if not trial_id:
        flash("缺少试跑标识，请重新试跑。", "error")
        return redirect(url_for("index"))
    try:
        committed = commit_trial(trial_id)
    except StaleTrial as exc:
        reject_trial(trial_id, str(exc))
        flash(str(exc), "error")
        return redirect(url_for("index"))
    flash(
        f"已提交：跳过第 {committed['skipped']['seq']} 笔，"
        f"应用后续 {len(committed['applied'])} 笔改价，同步游标推进到第 "
        f"{committed['snapshot']['pending'][-1]['seq']} 笔。",
        "ok",
    )
    return redirect(url_for("index"))


@app.post("/branch/edit")
def branch_edit():
    """值班员在网页更正副本价格/版本 —— 会让旧试跑失效。"""
    sku = request.form.get("sku", "").strip()
    raw_price = request.form.get("price", "").strip()
    raw_version = request.form.get("version", "").strip()
    if not raw_price and not raw_version:
        flash("请至少填写价格或版本中的一项。", "error")
        return redirect(url_for("index"))
    conn = get_db()
    with _db_lock:
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("SELECT * FROM branch_products WHERE sku = ?", (sku,)).fetchone()
            if row is None:
                raise ValueError(f"副本中没有商品 {sku}")
            updates, parts = [], []
            if raw_price:
                try:
                    cents = int(round(float(raw_price) * 100))
                except ValueError:
                    raise ValueError("价格必须是数字，例如 12.50")
                if cents < 0:
                    raise ValueError("价格不能为负")
                updates.append(("price_cents", cents))
                parts.append(f"价格 {money(row['price_cents'])} -> {money(cents)}")
            if raw_version:
                try:
                    ver = int(raw_version)
                except ValueError:
                    raise ValueError("版本必须是整数")
                if ver < 0:
                    raise ValueError("版本不能为负")
                updates.append(("version", ver))
                parts.append(f"版本 {row['version']} -> {ver}")
            for column, value in updates:
                conn.execute(
                    f"UPDATE branch_products SET {column} = ?, updated_at = ? WHERE sku = ?",
                    (value, now_iso(), sku),
                )
            detail = f"{sku} " + "，".join(parts)
            bump_revision(conn)
            audit(conn, "branch_edit", detail)
            conn.execute("COMMIT")
        except ValueError as exc:
            conn.execute("ROLLBACK")
            flash(str(exc), "error")
            return redirect(url_for("index"))
        except Exception:
            conn.execute("ROLLBACK")
            raise
    flash(f"副本已更正：{detail}。之前的试跑已失效。", "ok")
    return redirect(url_for("index"))


@app.post("/queue/append")
def queue_append():
    """模拟主库再提交一笔改价：新事务追加到队尾，并让旧试跑失效。"""
    sku = request.form.get("sku", "").strip()
    conn = get_db()
    with _db_lock:
        conn.execute("BEGIN IMMEDIATE")
        try:
            base = conn.execute(
                "SELECT new_price, new_ver FROM main_queue WHERE sku = ? ORDER BY seq DESC LIMIT 1",
                (sku,),
            ).fetchone()
            if base is None:
                copy = conn.execute(
                    "SELECT price_cents, version FROM branch_products WHERE sku = ?", (sku,)
                ).fetchone()
                if copy is None:
                    raise ValueError(f"主库与副本均无商品 {sku}")
                old_price, old_ver = copy["price_cents"], copy["version"]
            else:
                old_price, old_ver = base["new_price"], base["new_ver"]
            new_price = max(100, old_price - 30)
            new_ver = old_ver + 1
            next_seq = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) + 1 AS n FROM main_queue"
            ).fetchone()["n"]
            txn_id = f"T-QUEUE-{next_seq:03d}"
            label = f"主库追加调价 #{next_seq}"
            conn.execute(
                "INSERT INTO main_queue (seq, txn_id, txn_label, sku, old_price, new_price, "
                "expected_ver, new_ver, submitted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (next_seq, txn_id, label, sku, old_price, new_price, old_ver, new_ver, now_iso()),
            )
            # 不在这里改 trials：试跑的指纹校验发现队列变化后会拒绝确认，
            # 页面也能据此显示“试跑已失效”，而不是“找不到试跑”。
            bump_revision(conn)
            audit(conn, "queue_append",
                   f"seq={next_seq} {sku} {money(old_price)} -> {money(new_price)}, "
                   f"v{old_ver} -> v{new_ver}")
            conn.execute("COMMIT")
        except Exception as exc:
            conn.execute("ROLLBACK")
            flash(str(exc), "error")
            return redirect(url_for("index"))
    flash(f"主库已追加第 {next_seq} 笔调价（{sku}）。之前的试跑已失效。", "ok")
    return redirect(url_for("index"))


@app.post("/reset")
def reset():
    """恢复演示初始状态（用于反复演示）。"""
    with _db_lock, closing(connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute("DELETE FROM branch_products")
            conn.execute("DELETE FROM main_queue")
            conn.execute("DELETE FROM trials")
            conn.execute("DELETE FROM audit_log")
            conn.execute(
                "UPDATE sync_state SET cursor_seq = 0, revision = revision + 1, updated_at = ? "
                "WHERE id = 1",
                (now_iso(),),
            )
            load_seed(conn)
            audit(conn, "reset", "恢复演示初始数据")
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
    flash("已恢复演示初始数据。", "ok")
    return redirect(url_for("index"))


@app.get("/api/state")
def api_state():
    conn = get_db()
    snap = snapshot(conn)
    trial = find_current_trial(conn)
    return {
        "state": snap["state"],
        "last_seq": snap["queue"][-1]["seq"] if snap["queue"] else 0,
        "pending": pending_queue(snap),
        "products": snap["products"],
        "targets": main_targets(snap),
        "trial": None if trial is None else {
            "id": trial["id"], "stale": trial["stale"], "expired": trial["expired"],
            "fingerprint": trial["fingerprint"][:12],
        },
    }


@app.get("/healthz")
def healthz():
    return {"ok": True}


def create_app() -> Flask:
    init_db()
    return app


init_db()

if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "5000")),
        debug=False,
        threaded=True,
    )
