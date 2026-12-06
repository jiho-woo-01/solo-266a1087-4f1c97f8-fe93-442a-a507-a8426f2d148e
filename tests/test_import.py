"""外站录像盘接入自测。

覆盖：
- 整批接入 + 逐片偏移/长度/SHA-256 核对 + 原下载入口取片
- 同号同内容沿用本机盘位；同号不同内容整批拒绝
- 源片哈希不符 / 长度不符整批拒绝（无任何登记）
- 在途写入占位导致整批拒绝
- 接入期间无关片段照常上传、处置回执、下载
- 同号并发：接入与上传并发互不覆盖
- “重启”后挂载仍在 -> 外站登记可取片；挂载缺失 -> 503 且本机片段不受影响
- 只读/路径穿越防护
"""
import hashlib
import io
import json
import threading

import pytest

from app.main import create_app
from app.storage import LOCATION_IMPORT_PREFIX, LOCATION_LOCAL_PREFIX


# ---------------------------------------------------------------- 工具
def make_app(tmp_path, with_import=True):
    data = tmp_path / "data"
    imp = tmp_path / "imports" if with_import else None
    if imp is not None:
        imp.mkdir(exist_ok=True)
    app = create_app(str(data), sweep_interval=0.05,
                     import_dir=str(imp) if imp else None)
    app.config.update(TESTING=True)
    return app, app.test_client()


def upload(client, cam, no, zone, payload):
    return client.post("/api/upload", data={
        "camera_id": cam, "segment_no": str(no), "zone": str(zone),
        "file": (io.BytesIO(payload), f"{cam}_{no}.bin"),
    }, content_type="multipart/form-data")


def receipts(client):
    return client.get("/api/state").get_json()["receipts"]


def segments(client):
    return client.get("/api/state").get_json()["segments"]


def deliver_all(client):
    for r in receipts(client):
        client.post(f"/api/receipts/{r['write_id']}/deliver")


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def build_bundle(import_dir, pieces, name="state.json"):
    """pieces: [(cam, no, zone, payload)] -> 写 zone*.dat + state JSON，返回清单条目。"""
    zones: dict[int, bytearray] = {}
    rows = []
    for cam, no, zone, payload in pieces:
        buf = zones.setdefault(zone, bytearray())
        offset = len(buf)
        buf.extend(payload)
        rows.append({
            "camera_id": cam, "segment_no": no, "zone": zone,
            "offset": offset, "length": len(payload),
            "sha256": sha(payload), "status": "registered",
            "write_id": f"w-{cam}-{no}", "updated_at": 0,
        })
    for zone, buf in zones.items():
        (import_dir / f"zone{zone}.dat").write_bytes(bytes(buf))
    (import_dir / name).write_text(json.dumps({"segments": rows}), encoding="utf-8")
    return rows


def preview(c, manifest="state.json", zone_file="zone0.dat", source_zone=0):
    return c.post("/api/import/preview", json={
        "manifest": manifest, "zone_file": zone_file, "source_zone": source_zone})


def commit(c, manifest="state.json", zone_file="zone0.dat", source_zone=0):
    return c.post("/api/import/commit", json={
        "manifest": manifest, "zone_file": zone_file, "source_zone": source_zone})


# ---------------------------------------------------------------- 基本接入链路
def test_import_batch_registers_and_downloads_via_mount(tmp_path):
    app, c = make_app(tmp_path)
    p1, p2 = b"remote-one" * 10, b"remote-two" * 20
    rows = build_bundle(tmp_path / "imports", [
        ("camR1", 1, 0, p1), ("camR1", 2, 0, p2)])

    r = preview(c)
    assert r.status_code == 200
    body = r.get_json()
    assert body["accepted"] is True
    assert (body["to_register"], body["rejected"], body["reusable"]) == (2, 0, 0)
    assert {x["decision"] for x in body["checks"]} == {"register"}

    r = commit(c)
    assert r.status_code == 200 and r.get_json()["result"] == "committed"

    segs = {(s["camera_id"], s["segment_no"]): s for s in segments(c)}
    for (cam, no), payload in ((("camR1", 1), p1), (("camR1", 2), p2)):
        s = segs[(cam, no)]
        assert s["status"] == "registered" and s["imported"] is True
        assert s["location"].startswith(LOCATION_IMPORT_PREFIX)
        assert s["location_path"].endswith("zone0.dat")
        resp = c.get(f"/download?camera_id={cam}&segment_no={no}")
        assert resp.status_code == 200 and resp.data == payload
        assert resp.headers["X-Archive-Location"].startswith(LOCATION_IMPORT_PREFIX)

    # 本机数据卷的区文件没有被写入
    assert app.storage.zone_stats()[0]["size"] == 0
    app.storage.close()


# ---------------------------------------------------------------- 同号同内容沿用本机盘位
def test_import_same_number_same_content_reuses_local(tmp_path):
    app, c = make_app(tmp_path)
    payload = b"already-local" * 32
    assert upload(c, "camL1", 5, 0, payload).status_code == 202
    deliver_all(c)
    local_size = app.storage.zone_stats()[0]["size"]

    build_bundle(tmp_path / "imports", [("camL1", 5, 0, payload)])
    r = commit(c)
    assert r.status_code == 200
    body = r.get_json()
    assert body["to_register"] == 0 and body["reusable"] == 1
    seg = [s for s in segments(c) if s["camera_id"] == "camL1"][0]
    assert seg["location"] == LOCATION_LOCAL_PREFIX  # 沿用本机盘位，未改成挂载
    assert app.storage.zone_stats()[0]["size"] == local_size
    assert c.get("/download?camera_id=camL1&segment_no=5").data == payload
    app.storage.close()


# ---------------------------------------------------------------- 同号不同内容 -> 整批拒绝
def test_import_same_number_different_content_rejects_batch(tmp_path):
    app, c = make_app(tmp_path)
    assert upload(c, "camX", 1, 0, b"local-original").status_code == 202
    deliver_all(c)

    build_bundle(tmp_path / "imports", [
        ("camX", 1, 0, b"remote-different"),   # 同号不同内容
        ("camX", 2, 0, b"remote-fresh"),       # 本可登记，但整批一起拒绝
    ])
    r = preview(c)
    body = r.get_json()
    assert body["accepted"] is False and body["rejected"] == 1
    assert body["checks"][0]["decision"] == "reject"

    r = commit(c)
    assert r.status_code == 409 and r.get_json()["error"] == "batch_rejected"
    reasons = r.get_json()["reasons"]
    assert reasons and "内容不同" in reasons[0]["reason"]

    # 整批拒绝：第二片也没有登记
    keys = {(s["camera_id"], s["segment_no"]) for s in segments(c)}
    assert keys == {("camX", 1)}
    app.storage.close()


# ---------------------------------------------------------------- 源片哈希失败 -> 整批拒绝
def test_import_corrupt_source_hash_rejects_all(tmp_path):
    app, c = make_app(tmp_path)
    rows = build_bundle(tmp_path / "imports", [
        ("camH", 1, 0, b"good-one"), ("camH", 2, 0, b"good-two")])
    # 篡改清单：第一片哈希故意写错
    rows[0]["sha256"] = "f" * 64
    (tmp_path / "imports" / "state-bad.json").write_text(
        json.dumps({"segments": rows}), encoding="utf-8")

    r = preview(c, manifest="state-bad.json")
    body = r.get_json()
    assert body["accepted"] is False and body["rejected"] == 1
    bad = [x for x in body["checks"] if x["decision"] == "reject"][0]
    assert "SHA-256" in bad["reason"] and bad["actual_sha256"] == sha(b"good-one")

    r = commit(c, manifest="state-bad.json")
    assert r.status_code == 409
    assert segments(c) == []  # 无任何登记
    app.storage.close()


# ---------------------------------------------------------------- 长度不符 -> 整批拒绝
def test_import_length_mismatch_rejects(tmp_path):
    app, c = make_app(tmp_path)
    rows = build_bundle(tmp_path / "imports", [("camN", 1, 0, b"abcdefgh")])
    rows[0]["length"] = 999  # 清单长度超出外站区文件实际大小
    (tmp_path / "imports" / "state-len.json").write_text(
        json.dumps({"segments": rows}), encoding="utf-8")
    r = commit(c, manifest="state-len.json")
    assert r.status_code == 409
    assert "长度不符" in r.get_json()["reasons"][0]["reason"]
    assert segments(c) == []
    app.storage.close()


# ---------------------------------------------------------------- 在途写入占位 -> 整批拒绝
def test_import_inflight_same_number_rejects(tmp_path):
    app, c = make_app(tmp_path)
    # 上传后不处置回执：同号处于在途/待登记状态
    assert upload(c, "camF", 1, 0, b"local-inflight").status_code == 202
    build_bundle(tmp_path / "imports", [
        ("camF", 1, 0, b"remote-other"), ("camF", 2, 0, b"remote-ok")])
    r = commit(c)
    assert r.status_code == 409
    assert any("正在写入" in x["reason"] for x in r.get_json()["reasons"])
    assert [s["camera_id"] for s in segments(c)] == []  # 登记簿尚无已登记片段
    app.storage.close()


# ---------------------------------------------------------------- 接入期间无关片段照常运转
def test_unrelated_traffic_continues_during_import(tmp_path):
    app, c = make_app(tmp_path)
    build_bundle(tmp_path / "imports", [
        ("camR", 1, 0, b"remote-payload" * 8),
        ("camR", 2, 1, b"remote-zone1" * 8)], )

    # 与本批无关的本机片段：上传、压回执、下载另一片同时进行
    unrelated = b"unrelated-local" * 16
    assert upload(c, "camU", 9, 1, unrelated).status_code == 202
    wid = receipts(c)[0]["write_id"]
    assert c.post(f"/api/receipts/{wid}/deliver").status_code == 200
    resp = c.get("/download?camera_id=camU&segment_no=9")
    assert resp.status_code == 200 and resp.data == unrelated

    r = commit(c, zone_file="zone0.dat")
    assert r.status_code == 200
    # 接入后无关片段仍可下载；外站片也可取
    assert c.get("/download?camera_id=camU&segment_no=9").data == unrelated
    assert c.get("/download?camera_id=camR&segment_no=1").data == b"remote-payload" * 8

    # 另一区的外站片单独接入
    r = commit(c, zone_file="zone1.dat", source_zone=1)
    assert r.status_code == 200
    assert c.get("/download?camera_id=camR&segment_no=2").data == b"remote-zone1" * 8
    app.storage.close()


# ---------------------------------------------------------------- 同号并发：接入 vs 上传
def test_concurrent_import_and_upload_same_number(tmp_path):
    app, c = make_app(tmp_path)
    local_payload = b"local-wins-content" * 10
    remote_payload = b"remote-other-content" * 10
    build_bundle(tmp_path / "imports", [("camC", 1, 0, remote_payload)])

    barrier = threading.Barrier(2)
    outcomes = []

    def do_commit():
        barrier.wait()
        outcomes.append(("import", commit(c)))

    def do_upload():
        barrier.wait()
        outcomes.append(("upload", upload(c, "camC", 1, 0, local_payload)))

    t1 = threading.Thread(target=do_commit)
    t2 = threading.Thread(target=do_upload)
    t1.start(); t2.start(); t1.join(); t2.join()

    results = dict(outcomes)
    up, imp = results["upload"], results["import"]
    # 两种合法结局：上传先占位 -> 接入整批拒绝；或接入先登记 -> 上传遇 409 冲突
    if imp.status_code == 200:
        assert up.status_code == 409
        seg = [s for s in segments(c) if s["camera_id"] == "camC"][0]
        assert seg["imported"] is True
        assert c.get("/download?camera_id=camC&segment_no=1").data == remote_payload
    else:
        assert imp.status_code == 409
        assert up.status_code == 202
        deliver_all(c)
        seg = [s for s in segments(c) if s["camera_id"] == "camC"][0]
        assert seg["imported"] is False
        assert c.get("/download?camera_id=camC&segment_no=1").data == local_payload
    # 无论谁先，登记簿同号只有一条，且内容与盘位自洽
    assert len([s for s in segments(c) if s["camera_id"] == "camC"]) == 1
    app.storage.close()


# ---------------------------------------------------------------- 重启后挂载取片 / 挂载缺失
def test_restart_mount_persists_and_missing_mount_503(tmp_path):
    app, c = make_app(tmp_path)
    payload = b"survive-restart" * 20
    build_bundle(tmp_path / "imports", [("camP", 1, 0, payload)])
    assert commit(c).status_code == 200
    app.storage.close()  # 模拟进程退出（挂载与数据卷都保留）

    app2, c2 = make_app(tmp_path)
    resp = c2.get("/download?camera_id=camP&segment_no=1")
    assert resp.status_code == 200 and resp.data == payload  # 重启后仍可取片
    seg = [s for s in segments(c2) if s["camera_id"] == "camP"][0]
    assert seg["imported"] is True

    # 挂载目录消失（模拟外站盘未挂上）：外站片 503，本机片不受影响
    app2.storage.close()
    imp_dir = tmp_path / "imports"
    hidden = tmp_path / "imports-hidden"
    imp_dir.rename(hidden)
    app3, c3 = make_app(tmp_path)
    try:
        resp = c3.get("/download?camera_id=camP&segment_no=1")
        assert resp.status_code == 503 and resp.get_json()["error"] == "mount_unavailable"
        # 本机片段照常上传/下载
        assert upload(c3, "camLocal", 1, 1, b"local-fine").status_code == 202
        deliver_all(c3)
        assert c3.get("/download?camera_id=camLocal&segment_no=1").data == b"local-fine"
    finally:
        app3.storage.close()
        if imp_dir.exists():
            imp_dir.rmdir()  # make_app 重建的空挂载目录，清掉后恢复真实挂载
        hidden.rename(imp_dir)

    # 重新挂载后外站片恢复可取
    app4, c4 = make_app(tmp_path)
    assert c4.get("/download?camera_id=camP&segment_no=1").data == payload
    app4.storage.close()


# ---------------------------------------------------------------- 非已登记状态跳过
def test_import_skips_non_registered_source_rows(tmp_path):
    app, c = make_app(tmp_path)
    rows = build_bundle(tmp_path / "imports", [
        ("camS", 1, 0, b"registered-ok"), ("camS", 2, 0, b"pending-one")])
    rows[1]["status"] = "pending_verify"
    (tmp_path / "imports" / "state.json").write_text(
        json.dumps({"segments": rows}), encoding="utf-8")
    body = commit(c).get_json()
    assert body["to_register"] == 1 and body["skipped"] == 1
    keys = {(s["camera_id"], s["segment_no"]) for s in segments(c)}
    assert keys == {("camS", 1)}
    app.storage.close()


# ---------------------------------------------------------------- 安全与边界
def test_import_path_traversal_and_missing_files(tmp_path):
    app, c = make_app(tmp_path)
    build_bundle(tmp_path / "imports", [("camT", 1, 0, b"x")])
    r = c.post("/api/import/preview", json={
        "manifest": "../state.json", "zone_file": "zone0.dat", "source_zone": 0})
    assert r.status_code in (400, 404)
    r = c.post("/api/import/preview", json={
        "manifest": "state.json", "zone_file": "/etc/hostname", "source_zone": 0})
    assert r.status_code in (400, 404)
    r = c.post("/api/import/preview", json={
        "manifest": "nope.json", "zone_file": "zone0.dat", "source_zone": 0})
    assert r.status_code == 404
    app.storage.close()


def test_import_disabled_when_mount_absent(tmp_path):
    app, c = make_app(tmp_path, with_import=False)
    st = c.get("/api/state").get_json()["imports"]
    assert st["enabled"] is False and st["manifests"] == []
    r = c.post("/api/import/preview", json={
        "manifest": "state.json", "zone_file": "zone0.dat", "source_zone": 0})
    assert r.status_code == 503 and r.get_json()["error"] == "import_unavailable"
    app.storage.close()


def test_imports_listing_endpoint(tmp_path):
    app, c = make_app(tmp_path)
    build_bundle(tmp_path / "imports", [("camZ", 1, 0, b"z")])
    info = c.get("/api/imports").get_json()
    assert info["enabled"] is True
    assert "state.json" in info["manifests"]
    assert [z["name"] for z in info["zone_files"]] == ["zone0.dat"]
    app.storage.close()
