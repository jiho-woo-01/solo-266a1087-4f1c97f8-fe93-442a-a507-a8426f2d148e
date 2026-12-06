"""归档存储引擎。

- 两个只能从末尾追加的区（zone0.dat / zone1.dat），模拟落盘。
- 写前日志 journal.jsonl：每笔追加都先落一条 write 事件，回执处置再落 receipt 事件。
- SQLite 登记簿 registry.db：(摄像头编号, 片号) -> (区号, 偏移, 长度, 内容哈希, 状态, 盘位)。
- 回执（写盘回执）由联调页逐笔处置：投递 / 延迟 / 丢弃。
  回执乱序不影响登记——登记用的是写入时记录的真实盘位（偏移+长度）。
- 已落盘但回执丢失（被丢弃，或重启时仍在途中）-> 状态“待核实”。
  用原数据卷重启后，原样重传可按内容哈希找回原盘位并补登记。
- 外站录像盘（区文件 + 源站 /api/state JSON）以**只读挂载**方式接入：
  按清单偏移逐片核对长度与 SHA-256，整批原子登记；新登记直接指向挂载区文件，
  挂载重启后仍凭原下载入口取片。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional

STATUS_REGISTERED = "registered"          # 已登记
STATUS_PENDING_VERIFY = "pending_verify"  # 待核实（已落盘但回执丢失）

RECEIPT_DELIVERED = "delivered"
RECEIPT_DROPPED = "dropped"

LOCATION_LOCAL_PREFIX = "local:"    # 本机数据卷内的区文件
LOCATION_IMPORT_PREFIX = "import:"  # 只读挂载的外站区文件


class ConflictError(Exception):
    """同一摄像头同号片段内容不同。"""

    def __init__(self, existing: "Segment"):
        super().__init__("segment conflict: same camera/segment_no, different content")
        self.existing = existing


class BatchRejectedError(Exception):
    """外站批次整批拒绝：携带逐片原因，供网页说明。"""

    def __init__(self, reasons: list[dict]):
        super().__init__("import batch rejected")
        self.reasons = reasons


class ImportUnavailableError(Exception):
    """挂载点不可读（如重启后挂载缺失）。"""


@dataclass
class Segment:
    camera_id: str
    segment_no: int
    zone: int
    offset: int
    length: int
    sha256: str
    status: str
    write_id: str
    updated_at: float
    location: str = LOCATION_LOCAL_PREFIX  # local:（本机盘位）/ import:<挂载路径>

    @property
    def is_imported(self) -> bool:
        return self.location.startswith(LOCATION_IMPORT_PREFIX)

    def as_dict(self) -> dict:
        return {
            "camera_id": self.camera_id,
            "segment_no": self.segment_no,
            "zone": self.zone,
            "offset": self.offset,
            "length": self.length,
            "sha256": self.sha256,
            "status": self.status,
            "write_id": self.write_id,
            "updated_at": self.updated_at,
            "location": self.location,
            "imported": self.is_imported,
            "location_path": (
                self.location[len(LOCATION_IMPORT_PREFIX):] if self.is_imported else None
            ),
        }


@dataclass
class Receipt:
    """一笔待处置的写盘回执。"""

    write_id: str
    camera_id: str
    segment_no: int
    zone: int
    offset: int
    length: int
    sha256: str
    created_at: float
    deliver_after: Optional[float] = None  # None = 等待人工处置

    def as_dict(self, now: Optional[float] = None) -> dict:
        now = time.time() if now is None else now
        return {
            "write_id": self.write_id,
            "camera_id": self.camera_id,
            "segment_no": self.segment_no,
            "zone": self.zone,
            "offset": self.offset,
            "length": self.length,
            "sha256": self.sha256,
            "age_sec": round(now - self.created_at, 1),
            "deliver_in_sec": (
                round(self.deliver_after - now, 1) if self.deliver_after is not None else None
            ),
        }


@dataclass
class IngestResult:
    kind: str  # written | inflight | exists | recovered
    segment: Optional[Segment] = None
    receipt: Optional[Receipt] = None
    write_id: Optional[str] = None


@dataclass
class ImportItem:
    """接入清单中的一片（源站登记簿条目）。"""

    camera_id: str
    segment_no: int
    zone: int
    offset: int
    length: int
    sha256: str
    status: str


@dataclass
class ImportCheck:
    """逐片核对结果。"""

    item: ImportItem
    decision: str                  # reuse | register | reject | skip
    reason: str = ""
    actual_length: Optional[int] = None
    actual_sha256: Optional[str] = None
    segment: Optional[Segment] = None  # 本机已有同号片段时带出


@dataclass
class ImportPreview:
    manifest_name: str
    zone_file: str
    source_zone: int
    import_root: str
    total: int
    candidates: int
    reusable: int
    to_register: int
    rejected: int
    skipped: int
    accepted: bool
    checks: list[ImportCheck] = field(default_factory=list)


class ArchiveStorage:
    def __init__(self, data_dir: str, zone_count: int = 2, import_dir: Optional[str] = None):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.zone_paths = [os.path.join(data_dir, f"zone{i}.dat") for i in range(zone_count)]
        for path in self.zone_paths:
            open(path, "ab").close()
        self.journal_path = os.path.join(data_dir, "journal.jsonl")
        # 外站录像盘只读挂载根目录（容器内 /imports）；None 或不存在时不启用接入
        self.import_dir = import_dir or os.environ.get("IMPORT_DIR") or None
        self._lock = threading.RLock()          # 登记簿 / 日志 / 回执表
        self._zone_locks = [threading.Lock() for _ in range(zone_count)]  # 每个区独立追加锁
        self._db = sqlite3.connect(
            os.path.join(data_dir, "registry.db"), check_same_thread=False
        )
        self._db.row_factory = sqlite3.Row
        self._db.execute(
            """
            CREATE TABLE IF NOT EXISTS segments (
                camera_id  TEXT NOT NULL,
                segment_no INTEGER NOT NULL,
                zone       INTEGER NOT NULL,
                offset     INTEGER NOT NULL,
                length     INTEGER NOT NULL,
                sha256     TEXT NOT NULL,
                status     TEXT NOT NULL,
                write_id   TEXT NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY (camera_id, segment_no)
            )
            """
        )
        # 旧库迁移：盘位列（local: / import:<挂载路径>）
        cols = {r["name"] for r in self._db.execute("PRAGMA table_info(segments)")}
        if "location" not in cols:
            self._db.execute(
                "ALTER TABLE segments ADD COLUMN location TEXT NOT NULL DEFAULT "
                f"'{LOCATION_LOCAL_PREFIX}'"
            )
        self._db.commit()
        self._receipts: dict[str, Receipt] = {}            # 待处置回执（内存态）
        # (摄像头,片号) -> (write_id, 内容哈希)：追加落盘前先占位，保证同键并发只写一次
        self._inflight: dict[tuple[str, int], tuple[str, str]] = {}
        self._closed = False
        self._recover()

    # ------------------------------------------------------------------ 恢复
    def _recover(self) -> None:
        """用原数据卷重启：按日志找回已落盘但未登记的片段，标为待核实。"""
        writes: dict[str, dict] = {}
        receipts: dict[str, str] = {}
        if os.path.exists(self.journal_path):
            with open(self.journal_path, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    ev = json.loads(line)
                    if ev.get("type") == "write":
                        writes[ev["write_id"]] = ev
                    elif ev.get("type") == "receipt":
                        receipts[ev["write_id"]] = ev["result"]
        for write_id, w in writes.items():
            if self._get(w["camera_id"], w["segment_no"]) is not None:
                continue
            # 重启后在途回执一律视为丢失；已投递但登记缺失的补登记。
            status = (
                STATUS_REGISTERED
                if receipts.get(write_id) == RECEIPT_DELIVERED
                else STATUS_PENDING_VERIFY
            )
            self._upsert(
                w["camera_id"], w["segment_no"], w["zone"], w["offset"],
                w["length"], w["sha256"], status, write_id,
            )

    # ------------------------------------------------------------------ 写入
    def ingest(self, camera_id: str, segment_no: int, zone: int, data: bytes) -> IngestResult:
        """上传一段录像。同号同内容只写一次；同号不同内容报冲突。"""
        if not 0 <= zone < len(self.zone_paths):
            raise ValueError(f"zone must be 0..{len(self.zone_paths) - 1}")
        digest = hashlib.sha256(data).hexdigest()
        key = (camera_id, segment_no)

        with self._lock:
            row = self._get(camera_id, segment_no)
            if row is not None:
                if row.sha256 != digest:
                    raise ConflictError(row)
                if row.status == STATUS_REGISTERED:
                    return IngestResult("exists", segment=row)  # 幂等：重试直接返回原登记
                # 待核实 + 内容一致 -> 找回原盘位并补登记
                self._receipts.pop(row.write_id, None)
                self._inflight.pop(key, None)
                seg = self._upsert(
                    camera_id, segment_no, row.zone, row.offset, row.length,
                    row.sha256, STATUS_REGISTERED, row.write_id,
                )
                self._journal({"type": "receipt", "write_id": row.write_id,
                               "result": RECEIPT_DELIVERED, "via": "reupload"})
                return IngestResult("recovered", segment=seg)

            inflight = self._inflight.get(key)
            if inflight is not None:
                write_id, inflight_sha = inflight
                if inflight_sha != digest:
                    raise ConflictError(self._inflight_as_segment(key, inflight))
                # 并发同内容：挂在同一笔写入上；回执对象可能尚未生成（追加进行中）
                return IngestResult("inflight", receipt=self._receipts.get(write_id),
                                    write_id=write_id)

            # 占位后再写盘：同键并发只会有一笔真正追加
            write_id = uuid.uuid4().hex
            self._inflight[key] = (write_id, digest)

        try:
            offset, length = self._append_zone(zone, data)
        except Exception:
            with self._lock:
                self._inflight.pop(key, None)
            raise

        with self._lock:
            self._journal({
                "type": "write", "write_id": write_id, "zone": zone, "offset": offset,
                "length": length, "sha256": digest,
                "camera_id": camera_id, "segment_no": segment_no,
            })
            receipt = Receipt(
                write_id=write_id, camera_id=camera_id, segment_no=segment_no,
                zone=zone, offset=offset, length=length, sha256=digest,
                created_at=time.time(),
            )
            self._receipts[write_id] = receipt
        return IngestResult("written", receipt=receipt, write_id=write_id)

    # ------------------------------------------------------------------ 回执
    def deliver_receipt(self, write_id: str) -> Optional[Segment]:
        """回执送达：按写入时记录的真实盘位登记（与回执顺序无关）。"""
        with self._lock:
            rec = self._receipts.pop(write_id, None)
            if rec is None:
                return None
            self._inflight.pop((rec.camera_id, rec.segment_no), None)
            seg = self._upsert(
                rec.camera_id, rec.segment_no, rec.zone, rec.offset, rec.length,
                rec.sha256, STATUS_REGISTERED, rec.write_id,
            )
            self._journal({"type": "receipt", "write_id": write_id, "result": RECEIPT_DELIVERED})
            return seg

    def drop_receipt(self, write_id: str) -> Optional[Segment]:
        """回执丢弃：数据已在盘上但无法确认 -> 待核实。"""
        with self._lock:
            rec = self._receipts.pop(write_id, None)
            if rec is None:
                return None
            self._inflight.pop((rec.camera_id, rec.segment_no), None)
            seg = self._upsert(
                rec.camera_id, rec.segment_no, rec.zone, rec.offset, rec.length,
                rec.sha256, STATUS_PENDING_VERIFY, rec.write_id,
            )
            self._journal({"type": "receipt", "write_id": write_id, "result": RECEIPT_DROPPED})
            return seg

    def delay_receipt(self, write_id: str, seconds: float) -> Optional[Receipt]:
        """回执延迟：seconds 秒后自动投递。"""
        with self._lock:
            rec = self._receipts.get(write_id)
            if rec is not None:
                rec.deliver_after = time.time() + max(0.0, seconds)
            return rec

    def sweep_due_receipts(self) -> int:
        """投递所有到期的延迟回执（由后台线程周期调用）。"""
        now = time.time()
        with self._lock:
            due = [wid for wid, r in self._receipts.items()
                   if r.deliver_after is not None and r.deliver_after <= now]
        count = 0
        for wid in due:
            if self.deliver_receipt(wid) is not None:
                count += 1
        return count

    # ------------------------------------------------------------------ 读取
    def read_segment(self, camera_id: str, segment_no: int):
        """按摄像头编号+片号取回原片。返回 (segment, data, error)。"""
        row = self._get(camera_id, segment_no)
        if row is None:
            with self._lock:
                pending = (camera_id, segment_no) in self._inflight
            return None, None, "receipt_pending" if pending else "not_found"
        if row.status != STATUS_REGISTERED:
            return row, None, "pending_verify"
        path = self._location_path(row)
        try:
            with open(path, "rb") as fh:
                fh.seek(row.offset)
                data = fh.read(row.length)
        except OSError:
            return row, None, "mount_unavailable"
        if len(data) != row.length or hashlib.sha256(data).hexdigest() != row.sha256:
            return row, None, "corrupt"
        return row, data, None

    # ------------------------------------------------------------------ 查询
    def list_segments(self) -> list[Segment]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM segments ORDER BY camera_id, segment_no"
            ).fetchall()
            return [self._row_to_segment(r) for r in rows]

    def list_receipts(self) -> list[Receipt]:
        with self._lock:
            return sorted(self._receipts.values(), key=lambda r: r.created_at)

    def zone_stats(self) -> list[dict]:
        return [
            {"zone": i, "size": os.path.getsize(p), "path": p}
            for i, p in enumerate(self.zone_paths)
        ]

    # ------------------------------------------------------------------ 外站接入
    def import_enabled(self) -> bool:
        return bool(self.import_dir) and os.path.isdir(self.import_dir)

    def list_import_files(self) -> dict:
        """列出只读挂载根目录下的清单 JSON 与区文件（供联调页下拉选择）。"""
        manifests, zone_files = [], []
        if self.import_enabled():
            for name in sorted(os.listdir(self.import_dir)):
                full = os.path.join(self.import_dir, name)
                if not os.path.isfile(full):
                    continue
                if name.lower().endswith(".json"):
                    manifests.append(name)
                elif name.lower().endswith(".dat"):
                    zone_files.append({"name": name, "size": os.path.getsize(full)})
        return {"root": self.import_dir, "enabled": self.import_enabled(),
                "manifests": manifests, "zone_files": zone_files}

    def _resolve_import_path(self, name: str) -> str:
        """挂载目录内的文件名 -> 绝对路径；拒绝目录穿越。"""
        if not self.import_enabled():
            raise ImportUnavailableError("外站挂载目录不可用（IMPORT_DIR 未配置或不存在）")
        if not name or os.path.isabs(name) or ".." in name.replace("\\", "/").split("/"):
            raise ValueError("非法文件名")
        root = os.path.realpath(self.import_dir)
        path = os.path.realpath(os.path.join(root, name))
        if os.path.commonpath([root, path]) != root or not os.path.isfile(path):
            raise FileNotFoundError(name)
        return path

    @staticmethod
    def _parse_manifest(path: str) -> list[ImportItem]:
        """解析源站 /api/state 导出的 JSON，取登记簿条目。"""
        with open(path, "r", encoding="utf-8") as fh:
            doc = json.load(fh)
        rows = doc.get("segments")
        if not isinstance(rows, list):
            raise ValueError("清单 JSON 缺少 segments 数组（应为源站 /api/state 的导出）")
        items: list[ImportItem] = []
        for i, row in enumerate(rows):
            try:
                items.append(ImportItem(
                    camera_id=str(row["camera_id"]),
                    segment_no=int(row["segment_no"]),
                    zone=int(row["zone"]),
                    offset=int(row["offset"]),
                    length=int(row["length"]),
                    sha256=str(row["sha256"]).lower(),
                    status=str(row.get("status", STATUS_REGISTERED)),
                ))
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError(f"清单第 {i} 条字段缺失或非法：{exc}") from exc
        return items

    @staticmethod
    def _read_zone_slice(path: str, offset: int, length: int) -> bytes:
        """按清单偏移从外站区文件读取一片（只读打开）。"""
        with open(path, "rb") as fh:
            fh.seek(offset)
            return fh.read(length)

    def preview_import(self, manifest_name: str, zone_file_name: str,
                       source_zone: int) -> ImportPreview:
        """逐片核对外站原片，并与本机登记簿比对；不做任何写入。"""
        manifest_path = self._resolve_import_path(manifest_name)
        zone_path = self._resolve_import_path(zone_file_name)
        try:
            source_zone = int(source_zone)
        except (TypeError, ValueError) as exc:
            raise ValueError("源区号须为整数") from exc
        items = [it for it in self._parse_manifest(manifest_path) if it.zone == source_zone]
        checks: list[ImportCheck] = []
        reusable = to_register = rejected = skipped = 0

        for item in items:
            if item.status != STATUS_REGISTERED:
                skipped += 1
                checks.append(ImportCheck(
                    item=item, decision="skip",
                    reason=f"源站该片段状态为 {item.status}，非已登记，跳过不接入"))
                continue

            # 1) 按清单偏移读外站原片，核对长度与 SHA-256
            try:
                file_size = os.path.getsize(zone_path)
                if item.offset < 0 or item.length <= 0 or item.offset + item.length > file_size:
                    rejected += 1
                    checks.append(ImportCheck(
                        item=item, decision="reject",
                        reason=(f"长度不符：清单偏移 {item.offset}+长度 {item.length} "
                                f"超出外站区文件大小 {file_size}")))
                    continue
                blob = self._read_zone_slice(zone_path, item.offset, item.length)
            except OSError as exc:
                rejected += 1
                checks.append(ImportCheck(item=item, decision="reject",
                                          reason=f"外站区文件读取失败：{exc}"))
                continue
            actual_len = len(blob)
            if actual_len != item.length:
                rejected += 1
                checks.append(ImportCheck(
                    item=item, decision="reject",
                    reason=f"长度不符：清单 {item.length}，实读 {actual_len}",
                    actual_length=actual_len))
                continue
            actual_sha = hashlib.sha256(blob).hexdigest()
            if actual_sha != item.sha256:
                rejected += 1
                checks.append(ImportCheck(
                    item=item, decision="reject",
                    reason="SHA-256 不符：源片校验失败",
                    actual_length=actual_len, actual_sha256=actual_sha))
                continue

            # 2) 与本机登记簿比对
            existing = self._get(item.camera_id, item.segment_no)
            if existing is not None:
                if existing.sha256 == item.sha256:
                    reusable += 1
                    checks.append(ImportCheck(
                        item=item, decision="reuse", segment=existing,
                        actual_length=actual_len, actual_sha256=actual_sha,
                        reason=("本机已登记同号同内容，沿用本机盘位"
                                + ("（外站挂载）" if existing.is_imported else ""))))
                else:
                    rejected += 1
                    checks.append(ImportCheck(
                        item=item, decision="reject", segment=existing,
                        actual_length=actual_len, actual_sha256=actual_sha,
                        reason="本机已登记同摄像头同片号但内容不同，拒绝覆盖"))
                continue

            with self._lock:
                inflight = self._inflight.get((item.camera_id, item.segment_no))
            if inflight is not None:
                rejected += 1
                checks.append(ImportCheck(
                    item=item, decision="reject",
                    reason="本机同号片段正在写入（回执尚未登记），暂缓接入以免覆盖"))
                continue

            to_register += 1
            checks.append(ImportCheck(
                item=item, decision="register",
                actual_length=actual_len, actual_sha256=actual_sha,
                reason="源片校验通过，接入后新登记指向挂载区文件"))

        return ImportPreview(
            manifest_name=manifest_name, zone_file=zone_file_name,
            source_zone=source_zone, import_root=os.path.dirname(zone_path),
            total=len(items), candidates=len(items) - skipped, reusable=reusable,
            to_register=to_register, rejected=rejected, skipped=skipped,
            accepted=rejected == 0 and (to_register + reusable) > 0, checks=checks,
        )

    def commit_import(self, manifest_name: str, zone_file_name: str,
                      source_zone: int) -> ImportPreview:
        """整批接入：复核通过后原子登记；任一失败整批拒绝，不写任何登记。"""
        preview = self.preview_import(manifest_name, zone_file_name, source_zone)
        if preview.rejected:
            raise BatchRejectedError([
                self._check_reason(c) for c in preview.checks if c.decision == "reject"
            ])
        if preview.candidates == 0:
            raise BatchRejectedError([{
                "camera_id": None, "segment_no": None,
                "reason": "本批没有可接入的片段（清单在该源区号下无已登记条目）"}])

        zone_path = os.path.realpath(
            os.path.join(os.path.realpath(self.import_dir), zone_file_name))
        location = f"{LOCATION_IMPORT_PREFIX}{zone_path}"
        batch_id = uuid.uuid4().hex

        with self._lock:
            # 锁内复检：预览之后并发上传/接入可能已占用同号
            late_reasons: list[dict] = []
            for chk in preview.checks:
                if chk.decision != "register":
                    continue
                item = chk.item
                existing = self._get(item.camera_id, item.segment_no)
                if existing is not None:
                    if existing.sha256 == item.sha256:
                        continue  # 并发期间已被同内容登记，幂等跳过
                    late_reasons.append(self._check_reason(chk,
                        override="并发期间本机同号被写入不同内容，整批拒绝"))
                elif (item.camera_id, item.segment_no) in self._inflight:
                    late_reasons.append(self._check_reason(chk,
                        override="并发期间本机同号出现写入占位，整批拒绝"))
            if late_reasons:
                raise BatchRejectedError(late_reasons)

            registered_now: list[Segment] = []
            for chk in preview.checks:
                if chk.decision != "register":
                    continue
                item = chk.item
                if self._get(item.camera_id, item.segment_no) is not None:
                    continue  # 同内容并发登记，幂等
                seg = self._upsert(
                    item.camera_id, item.segment_no, item.zone, item.offset, item.length,
                    item.sha256, STATUS_REGISTERED, f"import-{batch_id}", location,
                )
                registered_now.append(seg)

            self._journal({
                "type": "import", "batch_id": batch_id,
                "manifest": manifest_name, "zone_file": zone_file_name,
                "source_zone": source_zone, "location": location,
                "registered": [f"{s.camera_id}/{s.segment_no}" for s in registered_now],
                "reused": [f"{c.item.camera_id}/{c.item.segment_no}"
                           for c in preview.checks if c.decision == "reuse"],
            })
        return preview

    @staticmethod
    def _check_reason(chk: ImportCheck, override: Optional[str] = None) -> dict:
        out = {
            "camera_id": chk.item.camera_id, "segment_no": chk.item.segment_no,
            "zone": chk.item.zone, "offset": chk.item.offset, "length": chk.item.length,
            "expected_sha256": chk.item.sha256,
            "actual_sha256": chk.actual_sha256, "reason": override or chk.reason,
        }
        if chk.segment is not None:
            out["existing"] = {
                "zone": chk.segment.zone, "offset": chk.segment.offset,
                "length": chk.segment.length, "sha256": chk.segment.sha256,
                "status": chk.segment.status, "location": chk.segment.location,
            }
        return out

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._db.close()

    # ------------------------------------------------------------------ 内部
    def _append_zone(self, zone: int, data: bytes) -> tuple[int, int]:
        """只从末尾追加；返回 (偏移, 长度)。"""
        with self._zone_locks[zone]:
            with open(self.zone_paths[zone], "ab") as fh:
                fh.seek(0, os.SEEK_END)
                offset = fh.tell()
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
        return offset, len(data)

    def _journal(self, event: dict) -> None:
        event = dict(event)
        event["ts"] = time.time()
        with open(self.journal_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(event, ensure_ascii=False) + "\n")
            fh.flush()
            os.fsync(fh.fileno())

    def _get(self, camera_id: str, segment_no: int) -> Optional[Segment]:
        row = self._db.execute(
            "SELECT * FROM segments WHERE camera_id = ? AND segment_no = ?",
            (camera_id, segment_no),
        ).fetchone()
        return self._row_to_segment(row) if row else None

    def _upsert(self, camera_id, segment_no, zone, offset, length, sha256, status, write_id,
                location=LOCATION_LOCAL_PREFIX):
        now = time.time()
        self._db.execute(
            """
            INSERT INTO segments (camera_id, segment_no, zone, offset, length,
                                  sha256, status, write_id, updated_at, location)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (camera_id, segment_no) DO UPDATE SET
                zone=excluded.zone, offset=excluded.offset, length=excluded.length,
                sha256=excluded.sha256, status=excluded.status,
                write_id=excluded.write_id, updated_at=excluded.updated_at,
                location=excluded.location
            """,
            (camera_id, segment_no, zone, offset, length, sha256, status, write_id, now,
             location),
        )
        self._db.commit()
        return Segment(camera_id, segment_no, zone, offset, length, sha256, status, write_id,
                       now, location)

    def _location_path(self, seg: Segment) -> str:
        """按盘位定位实际文件：本机数据卷区文件，或只读挂载的外站区文件。"""
        if seg.location.startswith(LOCATION_IMPORT_PREFIX):
            return seg.location[len(LOCATION_IMPORT_PREFIX):]
        return self.zone_paths[seg.zone]

    @staticmethod
    def _row_to_segment(row: sqlite3.Row) -> Segment:
        return Segment(
            camera_id=row["camera_id"], segment_no=row["segment_no"], zone=row["zone"],
            offset=row["offset"], length=row["length"], sha256=row["sha256"],
            status=row["status"], write_id=row["write_id"], updated_at=row["updated_at"],
            location=row["location"] if "location" in row.keys() else LOCATION_LOCAL_PREFIX,
        )

    @staticmethod
    def _inflight_as_segment(key: tuple[str, int], inflight: tuple[str, str]) -> Segment:
        (camera_id, segment_no), (write_id, sha256) = key, inflight
        return Segment(camera_id, segment_no, -1, -1, -1, sha256, "inflight",
                       write_id, time.time())
