#!/usr/bin/env python3
"""生成“外站录像盘”样本：区文件 + 源站 /api/state 风格的清单 JSON。

用法（在仓库根目录执行，脚本不进入输出目录运行）：
    python scripts/make_import_bundle.py imports/remote-disk

产物（默认含两个区，另附一份损坏清单用于演示整批拒绝）：
    <out>/zone0.dat, <out>/zone1.dat     # 外站只追加区（拼接的片段原片）
    <out>/state.json                     # 源站 /api/state 导出：segments 登记簿
    <out>/state-bad.json                 # 故意写错一片的哈希，演示源片校验失败整批拒绝

注意：输出目录视为外站送来的不可信数据，本脚本只负责生成；服务以只读挂载接入。
"""
from __future__ import annotations

import hashlib
import json
import os
import sys


def main(out_dir: str) -> None:
    os.makedirs(out_dir, exist_ok=True)
    # 每片：(摄像头, 片号, 区号, 内容)
    pieces = [
        ("camR01", 1, 0, b"remote-camR01-seg1-" + os.urandom(64)),
        ("camR01", 2, 0, b"remote-camR01-seg2-" + os.urandom(128)),
        ("camR02", 1, 0, b"remote-camR02-seg1-" + os.urandom(96)),
        ("camR03", 1, 1, b"remote-camR03-seg1-" + os.urandom(200)),
        ("camR03", 2, 1, b"remote-camR03-seg2-" + os.urandom(150)),
    ]
    zones: dict[int, bytearray] = {}
    segments: list[dict] = []
    for camera_id, no, zone, payload in pieces:
        buf = zones.setdefault(zone, bytearray())
        offset = len(buf)
        buf.extend(payload)
        segments.append({
            "camera_id": camera_id, "segment_no": no, "zone": zone,
            "offset": offset, "length": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
            "status": "registered",
            "write_id": f"remote-{camera_id}-{no}",
            "updated_at": 0,
        })
    for zone, buf in zones.items():
        with open(os.path.join(out_dir, f"zone{zone}.dat"), "wb") as fh:
            fh.write(buf)
    with open(os.path.join(out_dir, "state.json"), "w", encoding="utf-8") as fh:
        json.dump({"segments": segments}, fh, ensure_ascii=False, indent=2)

    # 损坏清单：把第一片的哈希改掉，并挪动其长度，制造源片校验失败
    bad = json.loads(json.dumps(segments))
    bad[0]["sha256"] = "0" * 64
    with open(os.path.join(out_dir, "state-bad.json"), "w", encoding="utf-8") as fh:
        json.dump({"segments": bad}, fh, ensure_ascii=False, indent=2)

    print(f"已生成外站样本到 {os.path.abspath(out_dir)}")
    for name in sorted(os.listdir(out_dir)):
        print(" -", name, os.path.getsize(os.path.join(out_dir, name)), "字节")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(__doc__)
        sys.exit(1)
    main(sys.argv[1])
