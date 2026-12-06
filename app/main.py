"""Flask 联调页 + API。

路由：
  GET  /                              联调页
  GET  /api/state                     区状态 + 挂载 + 待处置回执 + 登记簿
  GET  /api/imports                   列出只读挂载的外站清单/区文件
  POST /api/import/preview            预览：逐片核对源片并与本机登记簿比对
  POST /api/import/commit             整批接入：原子登记（任一失败整批拒绝）
  POST /api/upload                    选区上传录像片段（multipart）
  POST /api/receipts/<write_id>/deliver  投递回执 -> 登记
  POST /api/receipts/<write_id>/delay    延迟回执（json: {"seconds": N}）
  POST /api/receipts/<write_id>/drop     丢弃回执 -> 待核实
  GET  /download?camera_id=&segment_no=  凭摄像头编号+片号取回原片（本机/挂载同入口）
"""
from __future__ import annotations

import os
import threading
import time

from flask import Flask, Response, jsonify, render_template, request

from .storage import (
    ArchiveStorage,
    BatchRejectedError,
    ConflictError,
    ImportUnavailableError,
    STATUS_REGISTERED,
)

DEFAULT_DATA_DIR = os.environ.get("DATA_DIR", os.path.join(os.getcwd(), "data"))
DEFAULT_IMPORT_DIR = os.environ.get("IMPORT_DIR", "/imports")


def create_app(data_dir: str | None = None, sweep_interval: float = 0.3,
               import_dir: str = DEFAULT_IMPORT_DIR) -> Flask:
    app = Flask(__name__)
    storage = ArchiveStorage(data_dir or DEFAULT_DATA_DIR, import_dir=import_dir)
    app.storage = storage  # 便于测试/运维钩子

    def sweeper() -> None:
        while not storage._closed:
            try:
                storage.sweep_due_receipts()
            except Exception:
                pass
            time.sleep(sweep_interval)

    threading.Thread(target=sweeper, daemon=True, name="receipt-sweeper").start()

    # ------------------------------------------------------------ 页面
    @app.get("/")
    def index():
        return render_template("index.html")

    # ------------------------------------------------------------ 状态
    @app.get("/api/state")
    def state():
        return jsonify({
            "zones": storage.zone_stats(),
            "imports": storage.list_import_files(),
            "receipts": [r.as_dict() for r in storage.list_receipts()],
            "segments": [s.as_dict() for s in storage.list_segments()],
        })

    # ------------------------------------------------------------ 外站接入
    @app.get("/api/imports")
    def list_imports():
        return jsonify(storage.list_import_files())

    def _check_dicts(preview) -> list[dict]:
        out = []
        for chk in preview.checks:
            row = {
                "camera_id": chk.item.camera_id, "segment_no": chk.item.segment_no,
                "zone": chk.item.zone, "offset": chk.item.offset, "length": chk.item.length,
                "expected_sha256": chk.item.sha256, "actual_sha256": chk.actual_sha256,
                "decision": chk.decision, "reason": chk.reason,
            }
            if chk.segment is not None:
                row["existing"] = {
                    "zone": chk.segment.zone, "offset": chk.segment.offset,
                    "length": chk.segment.length, "sha256": chk.segment.sha256,
                    "status": chk.segment.status, "location": chk.segment.location,
                }
            out.append(row)
        return out

    def _preview_payload(preview) -> dict:
        return {
            "manifest": preview.manifest_name, "zone_file": preview.zone_file,
            "source_zone": preview.source_zone, "import_root": preview.import_root,
            "total": preview.total, "candidates": preview.candidates,
            "reusable": preview.reusable, "to_register": preview.to_register,
            "rejected": preview.rejected, "skipped": preview.skipped,
            "accepted": preview.accepted, "checks": _check_dicts(preview),
        }

    def _import_params():
        if request.is_json:
            body = request.get_json(silent=True) or {}
        else:
            body = request.form
        manifest = (str(body.get("manifest") or "")).strip()
        zone_file = (str(body.get("zone_file") or "")).strip()
        source_zone_raw = str(body.get("source_zone") if body.get("source_zone") is not None
                              else "").strip()
        if not manifest or not zone_file:
            return None, (jsonify({"error": "bad_request",
                                   "message": "请选择清单 JSON 和外站区文件"}), 400)
        try:
            source_zone = int(source_zone_raw)
        except ValueError:
            return None, (jsonify({"error": "bad_request",
                                   "message": "源区号 source_zone 须为整数"}), 400)
        return (manifest, zone_file, source_zone), None

    @app.post("/api/import/preview")
    def import_preview():
        params, err = _import_params()
        if err is not None:
            return err
        manifest, zone_file, source_zone = params
        try:
            preview = storage.preview_import(manifest, zone_file, source_zone)
        except ImportUnavailableError as exc:
            return jsonify({"error": "import_unavailable", "message": str(exc)}), 503
        except FileNotFoundError as exc:
            return jsonify({"error": "not_found",
                            "message": f"挂载目录中找不到文件：{exc}"}), 404
        except ValueError as exc:
            return jsonify({"error": "bad_request", "message": str(exc)}), 400
        payload = _preview_payload(preview)
        payload["result"] = "preview"
        payload["message"] = (
            "核对通过：可整批接入" if preview.accepted
            else f"整批拒绝：{preview.rejected} 片核对未通过（见逐片原因）")
        return jsonify(payload), 200

    @app.post("/api/import/commit")
    def import_commit():
        params, err = _import_params()
        if err is not None:
            return err
        manifest, zone_file, source_zone = params
        try:
            preview = storage.commit_import(manifest, zone_file, source_zone)
        except ImportUnavailableError as exc:
            return jsonify({"error": "import_unavailable", "message": str(exc)}), 503
        except BatchRejectedError as exc:
            return jsonify({
                "error": "batch_rejected",
                "message": "整批拒绝：任一源片校验失败或本机同号冲突，未写入任何登记",
                "reasons": exc.reasons,
            }), 409
        except FileNotFoundError as exc:
            return jsonify({"error": "not_found",
                            "message": f"挂载目录中找不到文件：{exc}"}), 404
        except ValueError as exc:
            return jsonify({"error": "bad_request", "message": str(exc)}), 400
        payload = _preview_payload(preview)
        payload["result"] = "committed"
        payload["message"] = (
            f"整批接入完成：新登记 {preview.to_register} 片（指向挂载区文件，只读），"
            f"沿用本机盘位 {preview.reusable} 片，跳过 {preview.skipped} 片")
        return jsonify(payload), 200

    # ------------------------------------------------------------ 上传
    @app.post("/api/upload")
    def upload():
        camera_id = (request.form.get("camera_id") or "").strip()
        segment_no_raw = (request.form.get("segment_no") or "").strip()
        zone_raw = (request.form.get("zone") or "").strip()
        file = request.files.get("file")
        if not camera_id:
            return jsonify({"error": "bad_request", "message": "缺少摄像头编号 camera_id"}), 400
        try:
            segment_no = int(segment_no_raw)
            if segment_no < 0:
                raise ValueError
        except ValueError:
            return jsonify({"error": "bad_request", "message": "片号 segment_no 须为非负整数"}), 400
        try:
            zone = int(zone_raw)
        except ValueError:
            return jsonify({"error": "bad_request", "message": "缺少区号 zone"}), 400
        if file is None:
            return jsonify({"error": "bad_request", "message": "缺少录像文件 file"}), 400
        data = file.read()
        if not data:
            return jsonify({"error": "bad_request", "message": "空文件不予归档"}), 400

        try:
            result = storage.ingest(camera_id, segment_no, zone, data)
        except ConflictError as exc:
            existing = exc.existing
            return jsonify({
                "error": "conflict",
                "message": "同一摄像头同号片段内容不同，报冲突",
                "existing": {
                    "zone": existing.zone, "offset": existing.offset,
                    "length": existing.length, "sha256": existing.sha256,
                    "status": existing.status,
                },
            }), 409
        except ValueError as exc:
            return jsonify({"error": "bad_request", "message": str(exc)}), 400

        if result.kind == "written":
            rec = result.receipt
            return jsonify({
                "result": "written",
                "message": "已追加落盘，等待写盘回执（到下方回执区处置）",
                "write_id": rec.write_id, "zone": rec.zone,
                "offset": rec.offset, "length": rec.length,
            }), 202
        if result.kind == "inflight":
            rec = result.receipt
            body = {
                "result": "inflight",
                "message": "同号同内容片段正在写入，已合并到同一笔，不重复写盘",
                "write_id": result.write_id,
            }
            if rec is not None:  # 追加已完成、回执待处置时可带出盘位
                body.update({"zone": rec.zone, "offset": rec.offset, "length": rec.length})
            return jsonify(body), 202
        if result.kind == "recovered":
            seg = result.segment
            return jsonify({
                "result": "recovered",
                "message": "内容一致：找回原盘位并补登记",
                "segment": seg.as_dict(),
            }), 200
        seg = result.segment  # exists
        return jsonify({
            "result": "exists",
            "message": "同号同内容已登记，幂等返回，未重复写盘",
            "segment": seg.as_dict(),
        }), 200

    # ------------------------------------------------------------ 回执处置
    def _receipt_action(write_id: str, action: str):
        if action == "deliver":
            seg = storage.deliver_receipt(write_id)
            msg = "回执已投递，按实际盘位登记"
        elif action == "drop":
            seg = storage.drop_receipt(write_id)
            msg = "回执已丢弃：片段已落盘但待核实"
        else:
            return jsonify({"error": "bad_request", "message": f"未知动作 {action}"}), 400
        if seg is None:
            return jsonify({"error": "not_found", "message": "回执不存在或已处置"}), 404
        return jsonify({"result": action, "message": msg, "segment": seg.as_dict()})

    @app.post("/api/receipts/<write_id>/deliver")
    def receipt_deliver(write_id: str):
        return _receipt_action(write_id, "deliver")

    @app.post("/api/receipts/<write_id>/drop")
    def receipt_drop(write_id: str):
        return _receipt_action(write_id, "drop")

    @app.post("/api/receipts/<write_id>/delay")
    def receipt_delay(write_id: str):
        body = request.get_json(silent=True) or {}
        try:
            seconds = float(body.get("seconds", 10))
        except (TypeError, ValueError):
            return jsonify({"error": "bad_request", "message": "seconds 须为数字"}), 400
        rec = storage.delay_receipt(write_id, seconds)
        if rec is None:
            return jsonify({"error": "not_found", "message": "回执不存在或已处置"}), 404
        return jsonify({"result": "delayed",
                        "message": f"回执已延迟 {seconds:g} 秒，到期自动投递",
                        "receipt": rec.as_dict()})

    # ------------------------------------------------------------ 下载
    @app.get("/download")
    def download():
        camera_id = (request.args.get("camera_id") or "").strip()
        segment_no_raw = (request.args.get("segment_no") or "").strip()
        if not camera_id:
            return jsonify({"error": "bad_request", "message": "缺少摄像头编号 camera_id"}), 400
        try:
            segment_no = int(segment_no_raw)
        except ValueError:
            return jsonify({"error": "bad_request", "message": "片号 segment_no 须为整数"}), 400
        seg, data, err = storage.read_segment(camera_id, segment_no)
        if err == "not_found":
            return jsonify({"error": "not_found",
                            "message": f"未登记：{camera_id} 第 {segment_no} 片"}), 404
        if err == "receipt_pending":
            return jsonify({"error": "receipt_pending",
                            "message": "片段已写入落盘，写盘回执待处置，登记后方可取回"}), 409
        if err == "pending_verify":
            return jsonify({
                "error": "pending_verify",
                "message": "片段已落盘但写盘回执丢失，待核实；可用原内容原样重传以补登记",
                "segment": seg.as_dict(),
            }), 409
        if err == "corrupt":
            return jsonify({"error": "corrupt", "message": "盘上数据校验失败"}), 500
        if err == "mount_unavailable":
            return jsonify({
                "error": "mount_unavailable",
                "message": "该片段登记在只读挂载的外站区文件上，但挂载当前不可读；"
                           "请重新挂载外站录像盘后再取片",
                "segment": seg.as_dict(),
            }), 503
        return Response(
            data, mimetype="application/octet-stream",
            headers={
                "Content-Disposition": f'attachment; filename="{camera_id}_{segment_no}.bin"',
                "X-Archive-Zone": str(seg.zone),
                "X-Archive-Offset": str(seg.offset),
                "X-Archive-Length": str(seg.length),
                "X-Archive-Location": seg.location,
            },
        )

    return app


def main() -> None:
    port = int(os.environ.get("PORT", "8000"))
    app = create_app()
    app.run(host="0.0.0.0", port=port, threaded=True)


if __name__ == "__main__":
    main()
