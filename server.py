#!/usr/bin/env python3
"""
DGX Spark Monitor - Lightweight NAS/Linux-hosted monitor, experiment history, and schedule server.
Zero external dependencies (Python 3.8+ standard library + SQLite3).
Polls NVIDIA DGX Spark nodes over multiplexed SSH (LAN with automatic Tailscale failover).
"""

import base64
import collections
import datetime
import gzip
import hashlib
import json
import os
import re
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Deque, Dict, List, Optional, Tuple

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")
DATA_DIR = os.path.join(BASE_DIR, "data")
DB_PATH = os.path.join(DATA_DIR, "monitor.db")
CONFIG_PATH = os.environ.get("SPARK_MON_CONFIG", os.path.join(BASE_DIR, "config.json"))
SSH_MUX_DIR = os.environ.get("SPARK_MON_SSH_MUX_DIR", tempfile.gettempdir())


def load_config() -> Dict[str, Any]:
    path = CONFIG_PATH
    if not os.path.isfile(path):
        example_path = os.path.join(BASE_DIR, "config.example.json")
        if os.path.isfile(example_path):
            sys.stderr.write(f"[config] {path} not found, falling back to {example_path}\n")
            sys.stderr.flush()
            path = example_path
        else:
            return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as exc:
        sys.stderr.write(f"[config] failed to load {path}: {exc}\n")
        sys.stderr.flush()
        return {}


CFG = load_config()

HOST = os.environ.get("SPARK_MON_HOST", str(CFG.get("host", "0.0.0.0")))
PORT = int(os.environ.get("SPARK_MON_PORT", str(CFG.get("port", 8765))))
POLL_INTERVAL = int(os.environ.get("SPARK_MON_INTERVAL", str(CFG.get("poll_interval", 15))))
SSH_KEY = os.path.expanduser(
    os.environ.get("SPARK_MON_SSH_KEY", str(CFG.get("ssh_key", "~/.ssh/id_ed25519")))
)
RETENTION_DAYS = int(os.environ.get("SPARK_MON_RETENTION_DAYS", str(CFG.get("retention_days", 7))))
BRAND_SUBTITLE = str(CFG.get("brand_subtitle", "NVIDIA DGX Spark Cluster Monitor"))
NODES: List[Dict[str, Any]] = CFG.get("nodes") or [
    {
        "id": "sp1",
        "name": "Spark Node 1",
        "hostname": "spark-01",
        "ip": "192.168.1.101",
        "ts_ip": "",
        "user": "ubuntu",
        "role": "Standalone GB10",
    },
    {
        "id": "sp2",
        "name": "Spark Node 2",
        "hostname": "spark-02",
        "ip": "192.168.1.102",
        "ts_ip": "",
        "user": "ubuntu",
        "role": "Standalone GB10",
    },
]

VPS_CFG: Dict[str, Any] = CFG.get("vps") if isinstance(CFG.get("vps"), dict) else {}
ROUTER_CFG: Dict[str, Any] = VPS_CFG.get("router") if isinstance(VPS_CFG.get("router"), dict) else {}
VPS_PROBE_CMD = str(VPS_CFG.get("probe_cmd", "/usr/local/lib/vps-monitor-probe.sh"))
ROUTER_PROBE_CMD = "router-monitor-probe"

VLLM_METRIC_REGEX = (
    "^(vllm|tensorfold):("
    "num_requests_running|"
    "num_requests_waiting|"
    "kv_cache_usage_perc|"
    "prefix_cache_queries_total|"
    "prefix_cache_hits_total|"
    "prompt_tokens_total|"
    "generation_tokens_total|"
    "generation_tokens_running|"
    "filling_prompt_tokens_left|"
    "spec_decode_num_drafts_total|"
    "spec_decode_num_draft_tokens_total|"
    "spec_decode_num_accepted_tokens_total|"
    "time_to_first_token_seconds_sum|"
    "time_to_first_token_seconds_count|"
    "inter_token_latency_seconds_sum|"
    "inter_token_latency_seconds_count|"
    "request_prefill_kv_computed_tokens_sum|"
    "request_prefill_kv_computed_tokens_count|"
    "e2e_request_latency_seconds_count|"
    "decode_rounds_total|"
    "scheduler_tokens_total|"
    "request_decode_seconds_sum|"
    "request_latency_seconds_sum|"
    "request_latency_seconds_count|"
    "device_memory_bytes|"
    "device_memory_peak_bytes|"
    "pinned_memory_bytes|"
    "lanes|"
    "engine_parked|"
    "preemptions_total|"
    "requests_requeued_total|"
    "background_yields_total|"
    "restore_fallbacks_total|"
    "prompt_cache_lost_tokens_total|"
    "request_refusals_total|"
    "request_failures_total|"
    "client_disconnections_total|"
    "waiting_prompt_tokens|"
    "request_time_per_output_token_seconds_sum|"
    "request_time_per_output_token_seconds_count|"
    "prompt_tokens_cached_total|"
    "server_info"
    ")(\\s|$|\\{)"
)

FLARE_METRIC_REGEX = (
    "^flare_("
    "active_requests|"
    "free_request_slots|"
    "retiring_request_slots|"
    "pending_requests|"
    "swapped_requests|"
    "parked_requests|"
    "http_inflight_requests|"
    "http_request_capacity|"
    "frontend_active_workers|"
    "frontend_worker_capacity|"
    "kv_cache_usage_ratio|"
    "kv_page_tokens|"
    "total_kv_pages|"
    "device_kv_pages|"
    "host_kv_pages|"
    "free_kv_pages|"
    "free_device_kv_pages|"
    "free_host_kv_pages|"
    "cached_kv_pages|"
    "cached_kv_pages_pinned|"
    "cached_kv_pages_idle|"
    "request_kv_pages|"
    "reserved_kv_pages|"
    "snapshot_backing_pages|"
    "total_kv_tokens|"
    "free_kv_tokens|"
    "cached_kv_tokens|"
    "request_kv_tokens|"
    "cached_checkpoints|"
    "snapshot_capacity|"
    "free_snapshots|"
    "snapshot_publications_total|"
    "snapshot_evictions_total|"
    "cache_lookups_total|"
    "cache_hits_total|"
    "cache_misses_total|"
    "cache_lookup_tokens_total|"
    "cache_reused_tokens_total|"
    "host_cache_lookups_total|"
    "host_cache_hits_total|"
    "host_cache_reused_tokens_total|"
    "prefill_tokens_total|"
    "prompt_tokens_cached_total|"
    "prompt_tokens_total|"
    "generated_tokens_total|"
    "generated_tokens_last_minute|"
    "emitted_tokens_total|"
    "accepted_draft_tokens_total|"
    "draft_request_rounds_total|"
    "verification_draft_tokens_total|"
    "verification_request_rounds_total|"
    "speculative_draft_tokens|"
    "speculative_drafts_total|"
    "speculative_gpu_nanoseconds_total|"
    "speculative_emitted_tokens_total|"
    "requests_admitted_total|"
    "requests_completed_total|"
    "requests_cancelled_total|"
    "requests_failed_total|"
    "requests_finished_total|"
    "admission_rejections_total|"
    "preemptions_total|"
    "reasoning_budget_cuts_total|"
    "sampling_parameter_clamped_total|"
    "time_to_first_token_seconds_(sum|count)|"
    "time_to_first_response_seconds_(sum|count)|"
    "time_per_output_token_seconds_(sum|count)|"
    "inter_token_latency_seconds_(sum|count)|"
    "request_e2e_seconds_(sum|count)|"
    "request_queue_seconds_(sum|count)|"
    "request_prefill_seconds_(sum|count)|"
    "request_decode_seconds_(sum|count)|"
    "request_prefill_computed_tokens_(sum|count)|"
    "request_generated_tokens_(sum|count)|"
    "engram_gathers_total|"
    "engram_gather_nanoseconds_total|"
    "engram_row_cache_hits_total|"
    "engram_row_cache_misses_total|"
    "engram_row_cache_evictions_total|"
    "engram_row_cache_resident_rows|"
    "engram_row_cache_capacity_rows|"
    "engram_row_cache_bytes|"
    "engram_disk_reads_total|"
    "engram_disk_bytes_total|"
    "engram_prefetch_rows_loaded_total|"
    "engram_prefetch_errors_total|"
    "replay_gpu_nanoseconds_total|"
    "replay_readiness_wait_nanoseconds_total|"
    "replay_readiness_samples_total|"
    "input_decoded_images_total|"
    "uptime_seconds|"
    "sleeping"
    ")(\\s|$|\\{)"
)

COMFY_PROBE_PY = r'''
import json, os, re, subprocess, urllib.request

ANSI_RE = re.compile(r"\x1b\[[0-9;]*[a-zA-Z]")

def fetch_json(url, timeout=1.5):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8", "replace"))
    except Exception:
        return None

def discover_comfy_procs():
    port_info = {}
    try:
        out = subprocess.check_output(["ps", "-eo", "pid,args"], text=True, timeout=2)
    except Exception:
        return port_info
    for line in out.splitlines()[1:]:
        parts = line.strip().split(None, 1)
        if len(parts) < 2:
            continue
        pid_s, args = parts
        low = args.lower()
        if "main.py" not in low and "comfyui" not in low:
            continue
        if not ("comfyui" in low or "--port" in low or "--listen" in low or "--use-ck-attention" in low):
            continue
        if "spark-monitor" in low or "memory_guard" in low:
            continue
        m = re.search(r"--port(?:=|\s+)(\d+)", args)
        port = int(m.group(1)) if m else 8188
        cwd = ""
        try:
            cwd = os.readlink(f"/proc/{pid_s}/cwd")
        except Exception:
            pass
        port_info[port] = {"pid": int(pid_s), "cwd": cwd, "args": args}
    return port_info

def summarize_graph(graph):
    if not isinstance(graph, dict):
        return {"models": [], "node_count": 0, "node_types": [], "res_desc": "", "prompt_preview": "", "workflow_name": "", "output_prefix": ""}
    models, seen_m, node_types, seen_t, prompt_texts = [], set(), [], set(), []
    w = h = frames = steps = fps = None
    output_prefix = ""
    def add_model(val):
        if not isinstance(val, str):
            return
        s = val.strip()
        if not s or len(s) > 180:
            return
        low = s.lower()
        if any(low.endswith(ext) for ext in (".safetensors", ".ckpt", ".pt", ".pth", ".gguf", ".bin", ".onnx", ".sft")):
            base = os.path.basename(s)
            if base not in seen_m:
                seen_m.add(base)
                models.append(base)
    for _nid, node in graph.items():
        if not isinstance(node, dict):
            continue
        ct = str(node.get("class_type") or "")
        if ct and ct not in seen_t:
            seen_t.add(ct)
            node_types.append(ct)
        inp = node.get("inputs") or {}
        if not isinstance(inp, dict):
            continue
        for k, v in inp.items():
            kl = k.lower()
            if isinstance(v, str):
                add_model(v)
                if kl in ("prompt", "text", "positive") and len(v.strip()) > 12 and not v.strip().startswith("Replace this"):
                    prompt_texts.append(v.strip())
                if kl == "filename_prefix" and v.strip():
                    output_prefix = v.strip()
            elif isinstance(v, (int, float)) and not isinstance(v, bool):
                if kl in ("width", "target_width") and 128 <= v <= 8192 and w is None:
                    w = int(v)
                elif kl in ("height", "target_height") and 128 <= v <= 8192 and h is None:
                    h = int(v)
                elif kl in ("frames", "num_frames", "frame_count", "length") and 4 <= v <= 2000 and frames is None:
                    frames = int(v)
                elif kl in ("steps", "num_steps") and 1 <= v <= 200 and steps is None:
                    steps = int(v)
                elif kl in ("fps", "frame_rate") and 1 <= v <= 120 and fps is None:
                    fps = round(float(v), 1)
    joined = (" ".join(models) + " " + " ".join(node_types)).lower()
    if "ltx-2.5" in joined or "ltx_2_5" in joined or "ltx25" in joined or "ltxidentityrefiner" in joined:
        wf_name = "LTX-2.5 + MiniMax H3 Refiner" if ("minimax" in joined or "h3" in joined) else "LTX-2.5 Video"
    elif "ltx" in joined:
        wf_name = "LTX Video"
    elif "fasth3" in joined or "minimaxh3" in joined or "minimax_h3" in joined:
        wf_name = "MiniMax H3 Video"
    elif "wan2" in joined or "wan_" in joined or "wanvideo" in joined:
        wf_name = "Wan Video"
    elif "hunyuan" in joined:
        wf_name = "HunyuanVideo"
    elif "cosmos" in joined:
        wf_name = "Cosmos Video"
    elif "qwenimage" in joined or "qwen_image" in joined:
        wf_name = "Qwen-Image"
    elif "flux" in joined:
        wf_name = "Flux Image"
    elif models:
        wf_name = re.sub(r"\.(safetensors|ckpt|pth|pt|gguf|bin)$", "", models[0], flags=re.I)[:40]
    else:
        wf_name = "ComfyUI Workflow"
    res_parts = []
    if w and h:
        res_parts.append(f"{w}x{h}")
    if frames:
        res_parts.append(f"{frames}f")
    if fps:
        res_parts.append(f"{fps:g}fps")
    if steps:
        res_parts.append(f"{steps} steps")
    return {
        "workflow_name": wf_name,
        "models": models[:8],
        "node_count": len(graph),
        "node_types": [t for t in node_types if any(k in t.lower() for k in ("sampler", "video", "ltx", "h3", "minimax", "wan", "flux", "taehv", "upscal", "refiner", "encode", "decode", "save"))][:10],
        "res_desc": ", ".join(res_parts),
        "prompt_preview": re.sub(r"\s+", " ", prompt_texts[0])[:140] if prompt_texts else "",
        "output_prefix": output_prefix,
    }

def parse_logs(entries):
    clean_lines, last_tqdm, last_loading, last_exec = [], None, "", ""
    for e in (entries or [])[-90:]:
        msg = ANSI_RE.sub("", str(e.get("m") or ""))
        for s in [x.strip() for x in re.split(r"[\r\n]+", msg) if x.strip()]:
            m_tq = re.search(r"(\d+)%\|[^|]*\|\s*(\d+)/(\d+)\s*\[([^\]<]+)(?:<([^,\]]+))?(?:,\s*([^\]]+))?\]", s)
            if m_tq:
                raw_spd = (m_tq.group(6) or "").strip()
                spd = raw_spd.split(",")[0].strip() if raw_spd else ""
                last_tqdm = {
                    "pct": int(m_tq.group(1)),
                    "step_at": int(m_tq.group(2)),
                    "step_of": int(m_tq.group(3)),
                    "elapsed_str": (m_tq.group(4) or "").strip(),
                    "eta_str": (m_tq.group(5) or "").strip(),
                    "speed": spd,
                    "raw": s,
                }
                if clean_lines and re.search(r"\d+%\|", clean_lines[-1]):
                    clean_lines[-1] = s
                else:
                    clean_lines.append(s)
                continue
            if "Requested to load " in s:
                last_loading = s.split("Requested to load ", 1)[1].strip()
            elif "Prompt executed in " in s:
                last_exec = s
            clean_lines.append(s)
    return {"tail": clean_lines[-8:], "tqdm": last_tqdm, "last_loading": last_loading, "last_exec": last_exec}

def parse_history_item(pid_key, item):
    prompt_arr = item.get("prompt") or []
    graph = prompt_arr[2] if len(prompt_arr) > 2 and isinstance(prompt_arr[2], dict) else {}
    summary = summarize_graph(graph)
    st = item.get("status") or {}
    status_str = str(st.get("status_str") or ("success" if st.get("completed") else "unknown")).lower()
    if status_str == "success":
        status_str = "done"
    started_ts = finished_ts = None
    for m in (st.get("messages") or []):
        if isinstance(m, list) and len(m) >= 2 and isinstance(m[1], dict):
            ev, payload = m[0], m[1]
            ts_ms = payload.get("timestamp")
            if isinstance(ts_ms, (int, float)):
                ts_s = int(ts_ms / 1000) if ts_ms > 1e11 else int(ts_ms)
                if ev == "execution_start":
                    started_ts = ts_s
                elif ev in ("execution_success", "execution_error", "execution_interrupted"):
                    finished_ts = ts_s
    elapsed_s = (finished_ts - started_ts) if (started_ts and finished_ts and finished_ts >= started_ts) else None
    outputs, out_meta_res = [], ""
    for _nid, odict in (item.get("outputs") or {}).items():
        if not isinstance(odict, dict):
            continue
        for k in ("images", "videos", "gifs", "audio"):
            for f in (odict.get(k) or []):
                if isinstance(f, dict) and f.get("filename"):
                    outputs.append(f["filename"])
                    md = f.get("metadata") or {}
                    if isinstance(md, dict) and md.get("width") and md.get("height") and not out_meta_res:
                        parts = [f"{md['width']}x{md['height']}"]
                        if md.get("frame_count"):
                            parts.append(f"{md['frame_count']}f")
                        if md.get("duration"):
                            parts.append(f"{md['duration']:.1f}s")
                        out_meta_res = ", ".join(parts)
    if out_meta_res:
        summary["res_desc"] = out_meta_res
    return {
        "prompt_id": pid_key,
        "status": status_str,
        "started": started_ts,
        "finished": finished_ts,
        "elapsed_s": elapsed_s,
        "outputs": outputs[:4],
        **summary,
    }

procs = discover_comfy_procs()
instances = []
for port in sorted(set(list(procs.keys()) + [8188, 8189, 8190])):
    q = fetch_json(f"http://127.0.0.1:{port}/queue", timeout=1.2)
    if q is None:
        continue
    stats = fetch_json(f"http://127.0.0.1:{port}/system_stats", timeout=1.2) or {}
    hist = fetch_json(f"http://127.0.0.1:{port}/history?max_items=5", timeout=1.5) or {}
    logs_raw = fetch_json(f"http://127.0.0.1:{port}/internal/logs/raw", timeout=1.5) or {}
    wfs = fetch_json(f"http://127.0.0.1:{port}/api/userdata?dir=workflows", timeout=1.2)
    if not isinstance(wfs, list):
        wfs = []
    pinfo = procs.get(port) or {}
    cwd = pinfo.get("cwd") or ""
    parts = [x for x in cwd.rstrip("/").split("/") if x]
    label = "/".join(parts[-2:]) if len(parts) >= 2 else (parts[-1] if parts else f"comfy:{port}")
    running_items = []
    for item in (q.get("queue_running") or []):
        if isinstance(item, list) and len(item) >= 3:
            s = summarize_graph(item[2])
            extra = item[3] if len(item) > 3 and isinstance(item[3], dict) else {}
            ct_ms = extra.get("create_time")
            started_s = int(ct_ms / 1000) if isinstance(ct_ms, (int, float)) and ct_ms > 1e11 else None
            running_items.append({"prompt_id": str(item[1]), "status": "running", "started": started_s, **s})
    pending_items = [
        {"prompt_id": str(item[1]), "status": "pending", **summarize_graph(item[2])}
        for item in (q.get("queue_pending") or [])[:5]
        if isinstance(item, list) and len(item) >= 3
    ]
    history_items = [
        parse_history_item(str(k), v)
        for k, v in (hist.items() if isinstance(hist, dict) else [])
        if isinstance(v, dict)
    ]
    history_items.sort(key=lambda x: x.get("finished") or x.get("started") or 0, reverse=True)
    instances.append({
        "port": port,
        "pid": pinfo.get("pid"),
        "cwd": cwd,
        "label": label,
        "version": (stats.get("system") or {}).get("comfyui_version") or "",
        "running_count": len(q.get("queue_running") or []),
        "pending_count": len(q.get("queue_pending") or []),
        "running": running_items,
        "pending": pending_items,
        "history": history_items[:5],
        "workflows": [str(x) for x in wfs[:10]],
        "logs": parse_logs(logs_raw.get("entries") or []),
    })
print(json.dumps(instances, ensure_ascii=False))
'''
COMFY_PROBE_B64 = base64.b64encode(COMFY_PROBE_PY.encode("utf-8")).decode("ascii")

# --- FITQ 2.0 Quantization Pipeline Probe (read-only, zero SSHFS overhead) ---
FITQ_CFG: Dict[str, Any] = CFG.get("fitq") if isinstance(CFG.get("fitq"), dict) else {}
FITQ_WORK_DIR = str(FITQ_CFG.get("work_dir", "~/fitq_workspace/work/dsv41_run"))
FITQ_OUT_DIR = str(FITQ_CFG.get("out_dir", "~/fitq_workspace/out/dsv41_run"))
FITQ_BACKUP_MATCH = str(FITQ_CFG.get("backup_match", "fitq2-"))
FITQ_LEAD_HOST = str(FITQ_CFG.get("lead_hostname") or (NODES[0].get("hostname") if len(NODES) > 0 else "spark-01"))
FITQ_WORKER_HOST = str(FITQ_CFG.get("worker_hostname") or (NODES[1].get("hostname") if len(NODES) > 1 else "spark-02"))
# Raw BF16 model size (bytes) used to estimate TeacherCache streaming progress from /proc/<pid>/io read_bytes
FITQ_RAW_MODEL_BYTES = int(FITQ_CFG.get("raw_model_bytes") or int(475.2 * (1024 ** 3)))

FITQ_PROC_PY = r"""
import json, os, re, subprocess

out = {"tmux": [], "procs": []}
try:
    r = subprocess.run(["tmux", "ls", "-F", "#{session_name}|#{session_created}|#{session_windows}"],
                       capture_output=True, text=True, timeout=2)
    if r.returncode == 0:
        for line in r.stdout.splitlines():
            parts = line.split("|")
            if parts and parts[0].startswith("fitq"):
                out["tmux"].append({
                    "name": parts[0],
                    "created_ts": int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else None,
                    "windows": int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 1,
                })
except Exception:
    pass

try:
    r = subprocess.run(["ps", "-eo", "pid,pcpu,pmem,etimes,args", "--no-headers"],
                       capture_output=True, text=True, timeout=2)
    if r.returncode == 0:
        for line in r.stdout.splitlines():
            s = line.strip()
            if not s:
                continue
            if not any(k in s for k in ("fitq.budget.", "fitq.convert.", "fitq.text.", "fitq verify", "fitq eval", "fitq heal", "fitq.heal")):
                if not ("rsync" in s and ("__FITQ_RUN_NAME__" in s or "__FITQ_BACKUP_MATCH__" in s)):
                    continue
            if "grep" in s or "python3 -c" in s:
                continue
            parts = s.split(None, 4)
            if len(parts) < 5 or not parts[0].isdigit():
                continue
            pid = int(parts[0])
            cmd = parts[4]
            mod = "fitq"
            for m in ("fitq.budget.fisher_sens", "fitq.budget.automap", "fitq.budget.fisher_hout",
                      "fitq.text.personal_blend", "fitq.text.ingest", "fitq.convert.driver",
                      "fitq verify", "fitq eval", "fitq heal", "fitq.heal.cli"):
                if m in cmd:
                    mod = "fitq heal" if m == "fitq.heal.cli" else m
                    break
            if mod == "fitq" and "rsync" in cmd:
                mod = "rsync_backup"
            shard_idx = None
            num_shards = None
            shard_spec = None
            heal_cfg = None
            ms_sh = re.search(r"--shard(?:=|\s+)(\d+)/(\d+)", cmd) if "fitq eval" in cmd else None
            if ms_sh:
                shard_idx = int(ms_sh.group(1))
                num_shards = int(ms_sh.group(2))
                shard_spec = f"{shard_idx}/{num_shards}"
            if mod == "fitq heal":
                m_rk = re.search(r"--rank(?:=|\s+)(\d+)", cmd)
                m_ws = re.search(r"--world-size(?:=|\s+)(\d+)", cmd)
                if m_ws:
                    num_shards = int(m_ws.group(1))
                if m_rk:
                    shard_idx = int(m_rk.group(1))
                if shard_idx is not None and num_shards is not None:
                    shard_spec = f"{shard_idx}/{num_shards}"
                def _ci(pat):
                    mm = re.search(pat, cmd)
                    return int(mm.group(1)) if mm else None
                def _cf(pat):
                    mm = re.search(pat, cmd)
                    return float(mm.group(1)) if mm else None
                def _cs(pat):
                    mm = re.search(pat, cmd)
                    return mm.group(1) if mm else None
                heal_cfg = {
                    "steps": _ci(r"--steps(?:=|\s+)(\d+)"),
                    "batch_rows": _ci(r"--batch-rows(?:=|\s+)(\d+)"),
                    "eval_every": _ci(r"--eval-every(?:=|\s+)(\d+)"),
                    "micro_bs": _ci(r"--micro-bs(?:=|\s+)(\d+)"),
                    "eval_bs": _ci(r"--eval-bs(?:=|\s+)(\d+)"),
                    "logit_chunk": _ci(r"--logit-chunk(?:=|\s+)(\d+)"),
                    "guard_rows": _ci(r"--guard-rows(?:=|\s+)(\d+)"),
                    "guard_max_regress_pct": _cf(r"--guard-max-regress-pct(?:=|\s+)([\d.]+)"),
                    "weight_mode": _cs(r"--weight-mode(?:=|\s+)(\S+)"),
                    "master_addr": _cs(r"--master-addr(?:=|\s+)(\S+)"),
                    "master_port": _ci(r"--master-port(?:=|\s+)(\d+)"),
                    "in_place": "--in-place" in cmd,
                }
            role = "worker" if ("--worker" in cmd or (shard_idx is not None and shard_idx > 0)) else (
                "lead" if ("--expert-workers" in cmd or (shard_idx == 0 and num_shards)) else "standalone"
            )
            info = {
                "pid": pid,
                "cpu_pct": float(parts[1]) if parts[1] else 0.0,
                "mem_pct": float(parts[2]) if parts[2] else 0.0,
                "elapsed_s": int(parts[3]) if parts[3].isdigit() else 0,
                "module": mod,
                "role": role,
                "shard_idx": shard_idx,
                "num_shards": num_shards,
                "shard_spec": shard_spec,
                "heal_cfg": heal_cfg,
                "vm_rss_kb": None,
                "vm_hwm_kb": None,
                "vm_swap_kb": None,
                "io": None,
                "open_shards": None,
            }
            try:
                with open(f"/proc/{pid}/status", "r") as sf:
                    for sl in sf:
                        if sl.startswith("VmRSS:"):
                            info["vm_rss_kb"] = int(sl.split()[1])
                        elif sl.startswith("VmHWM:"):
                            info["vm_hwm_kb"] = int(sl.split()[1])
                        elif sl.startswith("VmSwap:"):
                            info["vm_swap_kb"] = int(sl.split()[1])
            except Exception:
                pass
            if mod in ("fitq eval", "fitq verify", "fitq heal", "rsync_backup"):
                try:
                    io_map = {}
                    with open(f"/proc/{pid}/io", "r") as iof:
                        for sl in iof:
                            k, _, v = sl.partition(":")
                            k = k.strip()
                            v = v.strip()
                            if k in ("rchar", "wchar", "read_bytes", "write_bytes") and v.isdigit():
                                io_map[k] = int(v)
                    if io_map:
                        info["io"] = io_map
                except Exception:
                    pass
                if mod in ("fitq eval", "fitq heal"):
                    try:
                        s_nums = set()
                        for fd in os.listdir(f"/proc/{pid}/fd"):
                            try:
                                tgt = os.readlink(f"/proc/{pid}/fd/{fd}")
                                if tgt.endswith(".safetensors"):
                                    bn = os.path.basename(tgt)
                                    # model-00029-of-00060.safetensors
                                    if bn.startswith("model-") and "-of-" in bn:
                                        num_s = bn.split("-", 2)[1]
                                        if num_s.isdigit():
                                            s_nums.add(int(num_s))
                            except Exception:
                                pass
                        if s_nums:
                            info["open_shards"] = {
                                "count": len(s_nums),
                                "min": min(s_nums),
                                "max": max(s_nums),
                            }
                    except Exception:
                        pass
            out["procs"].append(info)
except Exception:
    pass

print(json.dumps(out, ensure_ascii=False))
"""
FITQ_PROC_PY_RENDERED = (
    FITQ_PROC_PY
    .replace("__FITQ_RUN_NAME__", os.path.basename(FITQ_WORK_DIR.rstrip("/")))
    .replace("__FITQ_BACKUP_MATCH__", FITQ_BACKUP_MATCH)
)
FITQ_PROC_B64 = base64.b64encode(FITQ_PROC_PY_RENDERED.encode("utf-8")).decode("ascii")

FITQ_WORK_PY = r"""
import json, os, re, glob, datetime

WORK = os.path.expanduser(__FITQ_WORK_DIR__)
OUT = os.path.expanduser(__FITQ_OUT_DIR__)

# Guard: NEVER traverse SSHFS/FUSE mount (only run on host owning local NVMe).
is_remote_fs = False
try:
    with open("/proc/mounts", "r") as mf:
        for line in mf:
            parts = line.split()
            if len(parts) >= 3 and parts[1] in (os.path.expanduser("~/fitq_workspace"), WORK):
                if "sshfs" in parts[2] or "fuse" in parts[2]:
                    is_remote_fs = True
                    break
except Exception:
    pass

if is_remote_fs or not os.path.isdir(WORK):
    print("{}")
    raise SystemExit(0)

def read_json(path, max_bytes=200000):
    try:
        if not os.path.isfile(path):
            return None
        if os.path.getsize(path) > max_bytes:
            return {"_truncated": True, "_size": os.path.getsize(path)}
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            return json.load(f)
    except Exception:
        return None

def read_exit(path):
    try:
        if not os.path.isfile(path):
            return None
        txt = open(path, "r", encoding="utf-8", errors="replace").read().strip()
        return int(txt) if re.match(r"^-?\d+$", txt) else txt
    except Exception:
        return None

def parse_iso_ts(s):
    try:
        return int(datetime.datetime.fromisoformat(s).timestamp())
    except Exception:
        return None

def stat_dir_shallow(path):
    cnt = 0
    total = 0
    latest_mtime = 0
    if not os.path.isdir(path):
        return {"exists": False, "count": 0, "bytes": 0, "latest_mtime": 0}
    try:
        with os.scandir(path) as it:
            for e in it:
                try:
                    if e.is_file(follow_symlinks=False):
                        st = e.stat(follow_symlinks=False)
                        cnt += 1
                        total += st.st_size
                        if st.st_mtime > latest_mtime:
                            latest_mtime = int(st.st_mtime)
                except Exception:
                    pass
    except Exception:
        pass
    return {"exists": True, "count": cnt, "bytes": total, "latest_mtime": latest_mtime}

def parse_sens_log(log_path):
    res = {
        "exists": False, "size": 0, "mtime": 0, "start_iso": None, "start_ts": None,
        "resume_start_iso": None, "resume_start_ts": None, "session_idx": 0,
        "end_iso": None, "end_rc": None, "config": {}, "chunks": [],
        "total_rows": None, "total_chunks": None, "chunk_rows": None, "layers": 40, "probes": None,
        "offload_total": 0, "offload_cur_visits": 0, "offload_cur_seq": [],
        "warnings": [], "saved": [], "errors": [], "tail": [],
    }
    if not os.path.isfile(log_path):
        return res
    st = os.stat(log_path)
    res["exists"] = True
    res["size"] = st.st_size
    res["mtime"] = int(st.st_mtime)
    try:
        with open(log_path, "r", encoding="utf-8", errors="replace") as f:
            lines = f.read().splitlines()
    except Exception:
        return res

    re_start = re.compile(r"^\[start\]\s+(\S+)")
    re_end = re.compile(r"^\[end\]\s+(\S+)\s+rc=(-?\d+)")
    re_cfg = re.compile(r"\[fitq fisher_sens\]\s+\S+\s+start:\s+(\d+)\s+rows\s+x\s+(\d+)\s+tok,\s+(\d+)\s+chunks\s+\(chunk_rows=(\d+),\s+fwd_bs=(\d+),\s+bwd_bs=(\d+),\s+A=(\d+),\s+P=(\d+),\s+act_spill=(\w+),\s+g_cur=(\w+)\)")
    re_chunk = re.compile(r"\[fitq fisher_sens\]\s+\S+\s+chunk\s+(\d+)/(\d+)\s+\(rows\s+(\d+)\.\.(\d+)/(\d+),\s+Sc=(\d+)\):\s+fwd=([\d.]+)s\s+head=([\d.]+)s\s+bwd=([\d.]+)s\s+elapsed=([\d.]+)s")
    re_offload = re.compile(r"\[offload-experts\]\s+layer\s+(\d+):")
    re_warn = re.compile(r"\[fitq fisher_hout\]\s+WARNING:\s+L(\d+)\s+clamped\s+(\d+)/(\d+).*?max\s+([\d.]+)x\s+across\s+(\d+)")
    re_warn_tot = re.compile(r"\[fitq fisher_hout\]\s+WARNING:\s+clamped\s+(\d+)/(\d+)")

    cur_seq = []
    filtered_tail = []
    sess_idx = 0
    seen_r1 = set()
    for line in lines:
        m = re_start.match(line)
        if m:
            sess_idx += 1
            res["session_idx"] = sess_idx
            ts_val = parse_iso_ts(m.group(1))
            if res["start_iso"] is None:
                res["start_iso"] = m.group(1)
                res["start_ts"] = ts_val
            res["resume_start_iso"] = m.group(1)
            res["resume_start_ts"] = ts_val
            res["end_iso"] = None
            res["end_rc"] = None
            cur_seq = []
            filtered_tail.append(line)
            continue
        m = re_end.match(line)
        if m:
            res["end_iso"] = m.group(1)
            res["end_ts"] = parse_iso_ts(m.group(1))
            res["end_rc"] = int(m.group(2))
            filtered_tail.append(line)
            continue
        m = re_cfg.search(line)
        if m:
            tot_rows = int(m.group(1))
            ch_rows = max(1, int(m.group(4)))
            tot_chunks = (tot_rows + ch_rows - 1) // ch_rows
            res["total_rows"] = tot_rows
            res["total_chunks"] = tot_chunks
            res["chunk_rows"] = ch_rows
            res["layers"] = int(m.group(7))
            res["probes"] = int(m.group(8))
            res["config"] = {
                "rows": tot_rows, "tokens": int(m.group(2)),
                "chunks": tot_chunks, "chunk_rows": ch_rows,
                "fwd_bs": int(m.group(5)), "bwd_bs": int(m.group(6)),
                "layers": int(m.group(7)), "probes": int(m.group(8)),
                "act_spill": m.group(9), "g_cur": m.group(10),
            }
            filtered_tail.append(line)
            continue
        m = re_chunk.search(line)
        if m:
            r0, r1, tot_rows = int(m.group(3)), int(m.group(4)), int(m.group(5))
            ch_rows = max(1, int(res.get("chunk_rows") or max(1, r1 - r0)))
            tot_ch = (tot_rows + ch_rows - 1) // ch_rows
            g_idx = (r1 + ch_rows - 1) // ch_rows
            ch_rec = {
                "idx": g_idx, "total": tot_ch,
                "r0": r0, "r1": r1, "rows": tot_rows,
                "sc": int(m.group(6)), "fwd_s": float(m.group(7)),
                "head_s": float(m.group(8)), "bwd_s": float(m.group(9)),
                "elapsed_s": float(m.group(10)), "session": sess_idx,
            }
            if r1 in seen_r1:
                res["chunks"] = [c for c in res["chunks"] if c.get("r1") != r1]
            seen_r1.add(r1)
            res["chunks"].append(ch_rec)
            cur_seq = []
            filtered_tail.append(line)
            continue
        m = re_offload.search(line)
        if m:
            res["offload_total"] += 1
            cur_seq.append(int(m.group(1)))
            continue
        m = re_warn.search(line)
        if m:
            res["warnings"].append({
                "layer": int(m.group(1)), "clamped": int(m.group(2)),
                "total": int(m.group(3)), "max_ratio": float(m.group(4)),
                "linears": int(m.group(5)), "chunk_idx": len(res["chunks"]) + 1,
                "raw": line[:200],
            })
            filtered_tail.append(line)
            continue
        if re_warn_tot.search(line) or "[fitq fisher_sens] saved " in line or "merged " in line:
            if "saved " in line:
                res["saved"].append(line[:220])
            filtered_tail.append(line)
            continue
        if any(k in line for k in ("Traceback", "OutOfMemory", "OOM", "RuntimeError", "NV_ERR", "Killed", "ERROR")):
            res["errors"].append(line[:220])
            filtered_tail.append(line)
            continue
        if line.strip() and not line.startswith("[offload-experts]"):
            filtered_tail.append(line[:220])

    res["offload_cur_visits"] = len(cur_seq)
    res["offload_cur_seq"] = cur_seq[-85:]
    # Include last 3 raw lines (even offload) if filtered tail is sparse
    tail_out = filtered_tail[-22:]
    if lines:
        for rl in lines[-3:]:
            if rl.startswith("[offload-experts]") and rl not in tail_out:
                tail_out.append(rl[:220])
    res["tail"] = tail_out[-25:]
    return res

def parse_carry_dir(path):
    res = {"exists": False, "count": 0, "bytes": 0, "tag": None, "layers_done": [],
           "latest_layer": None, "latest_mtime": 0, "median_bwd_s": None, "points": []}
    if not os.path.isdir(path):
        return res
    res["exists"] = True
    re_c = re.compile(r"^(r\d+)(?:_loop\d+)?_layer(\d+)\.pt$")
    by_tag = {}
    try:
        with os.scandir(path) as it:
            for e in it:
                try:
                    if not e.is_file(follow_symlinks=False):
                        continue
                    m = re_c.match(e.name)
                    st = e.stat(follow_symlinks=False)
                    res["bytes"] += st.st_size
                    if m:
                        tag = m.group(1)
                        li = int(m.group(2))
                        by_tag.setdefault(tag, []).append((li, st.st_mtime, st.st_size))
                except Exception:
                    pass
    except Exception:
        pass
    if not by_tag:
        return res
    # Pick highest r<N> tag (active chunk)
    best_tag = max(by_tag.keys(), key=lambda t: int(t[1:]) if t[1:].isdigit() else 0)
    items = sorted(by_tag[best_tag], key=lambda x: x[1])
    res["tag"] = best_tag
    res["count"] = len(items)
    res["layers_done"] = sorted({x[0] for x in items})
    res["latest_layer"] = items[-1][0]
    res["latest_mtime"] = int(items[-1][1])
    # Compute median delta between consecutive backward layer saves (exclude outliers)
    deltas = []
    for i in range(1, len(items)):
        dt = items[i][1] - items[i - 1][1]
        if 5.0 < dt < 3600.0:
            deltas.append(dt)
    if deltas:
        deltas.sort()
        mid = len(deltas) // 2
        res["median_bwd_s"] = round(deltas[mid] if len(deltas) % 2 else (deltas[mid - 1] + deltas[mid]) / 2.0, 1)
    return res

def parse_generic_log(path, max_lines=22):
    if not os.path.isfile(path):
        return {"exists": False, "mtime": 0, "size": 0, "tail": [], "errors": []}
    st = os.stat(path)
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            lines = f.read().splitlines()
    except Exception:
        return {"exists": True, "mtime": int(st.st_mtime), "size": st.st_size, "tail": [], "errors": []}
    errs = [l[:220] for l in lines[-300:] if any(k in l for k in ("Traceback", "OOM", "OutOfMemory", "RuntimeError", "Killed", "ERROR"))]
    return {
        "exists": True, "mtime": int(st.st_mtime), "size": st.st_size,
        "tail": [l[:220] for l in lines[-max_lines:]], "errors": errs[-10:],
    }

def sens_out_info(sens_dir):
    info = {"exists": os.path.isdir(sens_dir), "json_files": [], "ckpts": [], "act_spill": {"exists": False, "count": 0, "bytes": 0}}
    if not info["exists"]:
        return info
    try:
        with os.scandir(sens_dir) as it:
            for e in it:
                try:
                    if e.is_dir(follow_symlinks=False) and e.name.startswith(".act_spill_"):
                        info["act_spill"] = stat_dir_shallow(e.path)
                    elif e.is_file(follow_symlinks=False):
                        st = e.stat(follow_symlinks=False)
                        if e.name.endswith(".json"):
                            info["json_files"].append({"name": e.name, "bytes": st.st_size, "mtime": int(st.st_mtime)})
                        elif "ckpt" in e.name or e.name.endswith(".pt"):
                            info["ckpts"].append({"name": e.name, "bytes": st.st_size, "mtime": int(st.st_mtime)})
                except Exception:
                    pass
    except Exception:
        pass
    return info

# Disk free on workspace filesystem
disk = {"free_gb": None, "total_gb": None, "used_pct": None}
try:
    sv = os.statvfs(WORK)
    tot = sv.f_frsize * sv.f_blocks
    avail = sv.f_frsize * sv.f_bavail
    used = tot - avail
    if tot > 0:
        disk = {
            "free_gb": round(avail / (1024 ** 3), 1),
            "total_gb": round(tot / (1024 ** 3), 1),
            "used_pct": round(used * 100.0 / tot, 1),
        }
except Exception:
    pass

# Phase 1: Calibration ingest
def calib_summary(subdir):
    d = os.path.join(WORK, subdir)
    m = read_json(os.path.join(d, "manifest.json"), max_bytes=2000000)
    if not m or m.get("_truncated"):
        # fallback partial regex read if manifest is huge (>2MB)
        mp = os.path.join(d, "manifest.json")
        if os.path.isfile(mp):
            try:
                head = open(mp, "r", encoding="utf-8", errors="replace").read(4096)
                at = re.search(r'"active_tokens"\s*:\s*(\d+)', head)
                br = re.search(r'"base_rows"\s*:\s*(\d+)', head)
                rw = re.search(r'"rows"\s*:\s*(\d+)', head)
                ds = re.search(r'"base_distinct_sessions"\s*:\s*(\d+)', head)
                return {
                    "exists": True,
                    "rows": int(rw.group(1)) if rw else (int(br.group(1)) if br else None),
                    "base_rows": int(br.group(1)) if br else None,
                    "active_tokens": int(at.group(1)) if at else None,
                    "distinct_sessions": int(ds.group(1)) if ds else None,
                }
            except Exception:
                pass
        return {"exists": False}
    tok_meta = (m.get("files") or {}).get("tokens.pt") or {}
    return {
        "exists": True,
        "rows": m.get("rows") or tok_meta.get("rows") or m.get("base_rows"),
        "base_rows": m.get("base_rows"),
        "active_tokens": m.get("active_tokens"),
        "distinct_sessions": m.get("base_distinct_sessions"),
        "domains": m.get("active_tokens_by_domain") or {},
    }

# Phase 2 merge
plan_res = read_json(os.path.join(WORK, "plan_map_result.json"))
width_map_exists = os.path.isfile(os.path.join(WORK, "auto_width_map.json"))
width_map_size = os.path.getsize(os.path.join(WORK, "auto_width_map.json")) if width_map_exists else 0
blend_calib = calib_summary("calib_personal_blend")
hout_merged_manifest = read_json(os.path.join(WORK, "hout", "manifest.json"))

# Phase 3 convert (read-only, zero traversal of capture/*.spill/*.pt)
def parse_convert_log(path, max_lines=32):
    res = {
        "exists": False, "mtime": 0, "size": 0,
        "first_start_iso": None, "first_start_ts": None, "restarts": 0,
        "start_iso": None, "start_ts": None, "end_iso": None, "end_rc": None,
        "elapsed_s": None, "role": None, "width_map_summary": None,
        "valid_mask_line": None, "long_ctx_line": None, "below_3b_line": None,
        "captures": {}, "open_chunks_max": {}, "open_chunks_last": {},
        "dense_shards": {}, "dense_last": None, "layer_captured": {},
        "layers_rounded": {},
        "last_activity": None, "last_ts_s": None, "errors": [], "prev_errors": 0, "tail": [],
    }
    if not os.path.isfile(path):
        return res
    st = os.stat(path)
    res["exists"] = True
    res["mtime"] = int(st.st_mtime)
    res["size"] = st.st_size
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            lines = f.read().splitlines()
    except Exception:
        return res

    re_start = re.compile(r"^\[start\]\s+(\S+)")
    re_end = re.compile(r"^\[end\]\s+(\S+)\s+rc=(-?\d+)")
    re_ts = re.compile(r"^\[\s*([\d.]+)s\]\s*(.*)$")
    re_slice = re.compile(r"(lead|worker):\s+L(\d+)\s+capture slice\s+(\d+)/(\d+):.*?in\s+([\d.]+)s")
    re_cap_done = re.compile(r"layer\s+(\d+):\s+captured in\s+(\d+)\s+slices in\s+([\d.]+)s(?:,\s+merged in\s+([\d.]+)s)?")
    re_cap_single = re.compile(r"layer\s+(\d+):\s+captured in\s+([\d.]+)s,\s+open layers")
    re_open_ex = re.compile(r"(lead|worker):\s+L(\d+),\s+(\d+)\s+open expert chunks")
    re_dense = re.compile(r"(lead|worker):\s+L(\d+)\s+dense shard\s+(\S+)\s+\(([^)]+)\)\s+([\d.]+)s")
    re_rounded = re.compile(r"layers\.(\d+)\.:\s+(\d+)\s+experts rounded\s*(?:\((.+)\))?")
    re_route = re.compile(r"layer\s+(\d+):\s+base rows route\s+(\d+)\s+expert-tokens;\s+per expert min\s+(\d+)\s+median\s+(\d+)\s+max\s+(\d+),\s+(\d+)\s+experts without")

    seen_starts = 0
    dense_seen = {}
    for line in lines:
        m = re_start.match(line)
        if m:
            seen_starts += 1
            s_iso = m.group(1)
            s_ts = parse_iso_ts(s_iso)
            if res["first_start_iso"] is None:
                res["first_start_iso"] = s_iso
                res["first_start_ts"] = s_ts
            else:
                res["restarts"] += 1
                res["prev_errors"] += len(res["errors"])
            res["start_iso"] = s_iso
            res["start_ts"] = s_ts
            res["end_iso"] = None
            res["end_rc"] = None
            res["elapsed_s"] = None
            res["last_ts_s"] = None
            res["errors"] = []
            res["last_activity"] = None
            res["open_chunks_last"] = {}
            continue
        m = re_end.match(line)
        if m:
            res["end_iso"] = m.group(1)
            res["end_rc"] = int(m.group(2))
            continue
        mt = re_ts.match(line)
        body = line
        if mt:
            res["last_ts_s"] = float(mt.group(1))
            res["elapsed_s"] = float(mt.group(1))
            body = mt.group(2)
        if "width map:" in body:
            res["width_map_summary"] = body[:520]
        elif "valid_mask:" in body:
            res["valid_mask_line"] = body[:240]
        elif "long_context calibration pass:" in body:
            res["long_ctx_line"] = body[:240]
        elif "< 3-bit weights in this run:" in body:
            res["below_3b_line"] = body[:140]
        m = re_slice.search(body)
        if m:
            res["role"] = m.group(1)
            lk = str(int(m.group(2)))
            sl_idx = int(m.group(3))
            ent = res["captures"].setdefault(lk, {"slices": [], "total_slices": int(m.group(4))})
            ent["total_slices"] = int(m.group(4))
            sl_rec = {"idx": sl_idx, "host_role": m.group(1), "sec": float(m.group(5))}
            ent["slices"] = [x for x in ent["slices"] if x.get("idx") != sl_idx] + [sl_rec]
            ent["slices"].sort(key=lambda x: x["idx"])
            res["last_activity"] = body[:180]
            continue
        m = re_cap_done.search(body)
        if m:
            lk = str(int(m.group(1)))
            prev = res["layer_captured"].get(lk) or {}
            prev.update({
                "slices": int(m.group(2)),
                "sec": float(m.group(3)),
                "merge_s": float(m.group(4)) if m.group(4) else None,
            })
            res["layer_captured"][lk] = prev
            res["last_activity"] = body[:180]
            continue
        m = re_cap_single.search(body)
        if m:
            lk = str(int(m.group(1)))
            res["layer_captured"].setdefault(lk, {})["total_sec"] = float(m.group(2))
            res["last_activity"] = body[:180]
            continue
        m = re_route.search(body)
        if m:
            lk = str(int(m.group(1)))
            res["layer_captured"].setdefault(lk, {})["route_tokens"] = int(m.group(2))
            res["layer_captured"][lk]["route_min"] = int(m.group(3))
            res["layer_captured"][lk]["route_med"] = int(m.group(4))
            res["layer_captured"][lk]["route_max"] = int(m.group(5))
            res["layer_captured"][lk]["route_zero"] = int(m.group(6))
            continue
        m = re_open_ex.search(body)
        if m:
            res["role"] = m.group(1)
            lk = str(int(m.group(2)))
            n_open = int(m.group(3))
            res["open_chunks_last"][lk] = n_open
            if n_open > res["open_chunks_max"].get(lk, 0):
                res["open_chunks_max"][lk] = n_open
            res["last_activity"] = body[:180]
            continue
        m = re_dense.search(body)
        if m:
            res["role"] = m.group(1)
            lk = str(int(m.group(2)))
            tag = m.group(3)
            dense_seen.setdefault(lk, set()).add(tag)
            res["dense_shards"][lk] = len(dense_seen[lk])
            res["dense_last"] = {"layer": int(m.group(2)), "tag": tag, "name": m.group(4), "sec": float(m.group(5)), "host_role": m.group(1)}
            res["last_activity"] = body[:180]
            continue
        m = re_rounded.search(body)
        if m:
            lk = str(int(m.group(1)))
            res["layers_rounded"][lk] = {"experts": int(m.group(2)), "mode": (m.group(3) or "").strip()}
            res["last_activity"] = body[:180]
            continue
        if any(k in body for k in ("Traceback", "OOM", "OutOfMemory", "RuntimeError", "Killed", "ERROR", "NV_ERR")):
            res["errors"].append(body[:220])
        if body.strip() and not body.startswith("==="):
            res["last_activity"] = body[:180]

    res["errors"] = res["errors"][-12:]
    res["tail"] = [l[:220] for l in lines[-max_lines:]]
    return res

def read_driver_work(dw_dir):
    out = {
        "exists": os.path.isdir(dw_dir),
        "state": None, "clock": None, "elastic": None,
        "workers": [], "layers_assembled": [], "layer_parts": {},
        "mtp_assembled": False, "head_done": False,
        "capture_dirs": [],
    }
    if not out["exists"]:
        return out

    # state.json can exceed 1.8 MB because coverage[*].experts holds per-expert arrays.
    st_raw = read_json(os.path.join(dw_dir, "state.json"), max_bytes=16000000)
    if isinstance(st_raw, dict) and not st_raw.get("_truncated"):
        cov_sum = {}
        for lk, cv in (st_raw.get("coverage") or {}).items():
            if isinstance(cv, dict):
                cov_sum[str(lk)] = {
                    "N": cv.get("N"),
                    "below_before": cv.get("below_before"),
                    "below_after": cv.get("below_after"),
                    "zero_after": cv.get("zero_after"),
                    "min_n": cv.get("min_n"),
                    "tokens_base": cv.get("tokens_base"),
                    "tokens_topup": cv.get("tokens_topup"),
                }
        hout_man = ((st_raw.get("hout") or {}).get("manifest")) if isinstance(st_raw.get("hout"), dict) else None
        out["state"] = {
            "phase": st_raw.get("phase"),
            "next": st_raw.get("next"),
            "head_done": bool(st_raw.get("head_done")),
            "layers": st_raw.get("layers") if isinstance(st_raw.get("layers"), dict) else {},
            "coverage": cov_sum,
            "hout_version": hout_man.get("version") if isinstance(hout_man, dict) else None,
            "hout_estimator": hout_man.get("estimator") if isinstance(hout_man, dict) else None,
        }

    clk = read_json(os.path.join(dw_dir, "clock.json"), max_bytes=2000000)
    if isinstance(clk, dict) and not clk.get("_truncated"):
        all_jobs = [j for j in (clk.get("jobs") or []) if isinstance(j, dict)]
        host_phases = {}
        host_jobs = {}
        for j in all_jobs:
            h = str(j.get("host") or "")
            if not h:
                continue
            host_jobs[h] = host_jobs.get(h, 0) + 1
            hp = host_phases.setdefault(h, {})
            for pk, pv in (j.get("phases") or {}).items():
                hp[pk] = float(hp.get(pk, 0.0)) + float(pv or 0.0)
        out["clock"] = {
            "layers_done": clk.get("layers_done"),
            "layers_total": clk.get("layers_total"),
            "weights_packed": clk.get("weights_packed"),
            "complete": bool(clk.get("complete")),
            "code": clk.get("code"),
            "bits": clk.get("bits"),
            "effort": clk.get("effort"),
            "phases": clk.get("phases") if isinstance(clk.get("phases"), dict) else {},
            "host_phases": host_phases,
            "host_jobs": host_jobs,
            "jobs_total": len(all_jobs),
            "jobs": [
                {
                    "host": j.get("host"), "pid": j.get("pid"),
                    "start": j.get("start"), "end": j.get("end"),
                    "phases": j.get("phases") if isinstance(j.get("phases"), dict) else {},
                }
                for j in all_jobs
            ][-12:],
        }

    el = read_json(os.path.join(dw_dir, "elastic_sched.json"), max_bytes=64000)
    if isinstance(el, dict) and not el.get("_truncated"):
        out["elastic"] = {
            "enabled": bool(el.get("enabled")),
            "n_gpus": el.get("n_gpus"),
            "cap_gpus": el.get("cap_gpus"),
            "round_gpus": el.get("round_gpus"),
            "reason": el.get("reason"),
            "pending_count": el.get("pending_count"),
            "window": el.get("window"),
            "updated": el.get("updated"),
        }

    # Worker heartbeats
    wdir = os.path.join(dw_dir, "workers")
    if os.path.isdir(wdir):
        try:
            with os.scandir(wdir) as it:
                for e in it:
                    if e.is_file(follow_symlinks=False) and e.name.endswith(".json"):
                        wj = read_json(e.path, max_bytes=16000)
                        if isinstance(wj, dict):
                            out["workers"].append({
                                "file": e.name,
                                "host": wj.get("host"),
                                "pid": wj.get("pid"),
                                "t_start": wj.get("t_start"),
                                "t_active": wj.get("t_active"),
                            })
        except Exception:
            pass

    # Shallow scan of capture/ (never recurse into .spill.* directories!)
    cdir = os.path.join(dw_dir, "capture")
    if os.path.isdir(cdir):
        try:
            with os.scandir(cdir) as it:
                for e in it:
                    if e.name.startswith("L") and (e.name.endswith(".calls.pt") or ".spill." in e.name or ".slice" in e.name):
                        out["capture_dirs"].append(e.name)
            out["capture_dirs"] = sorted(out["capture_dirs"])[:24]
        except Exception:
            pass

    # Shallow scan of layers/ + active L###.parts/
    ldir = os.path.join(dw_dir, "layers")
    re_lpt = re.compile(r"^L(\d{3})\.pt$")
    re_lparts = re.compile(r"^L(\d{3})\.parts$")
    re_plan = re.compile(r"^d\d+_plan\.json$")
    if os.path.isdir(ldir):
        try:
            with os.scandir(ldir) as it:
                for e in it:
                    if e.name == "MTP.pt":
                        out["mtp_assembled"] = True
                        continue
                    if e.name == "HEAD.done":
                        out["head_done"] = True
                        continue
                    m = re_lpt.match(e.name)
                    if m and e.is_file(follow_symlinks=False):
                        st = e.stat(follow_symlinks=False)
                        out["layers_assembled"].append({
                            "layer": int(m.group(1)),
                            "bytes": st.st_size,
                            "mtime": int(st.st_mtime),
                        })
                        continue
                    m = re_lparts.match(e.name)
                    if m and e.is_dir(follow_symlinks=False):
                        li = int(m.group(1))
                        part = {
                            "dense_total": 0, "dense_done": 0, "dense_claims": 0,
                            "expert_sub_done": 0, "expert_enc_done": 0,
                            "expert_sub_bytes": 0, "expert_claims": [],
                            "expert_done_tags": [],
                            "experts_done_count": 0,
                            "trunc_reruns": 0,
                            "spot_mismatch": 0,
                        }
                        try:
                            with os.scandir(e.path) as pit:
                                for pe in pit:
                                    pn = pe.name
                                    if not pe.is_file(follow_symlinks=False):
                                        continue
                                    if re_plan.match(pn):
                                        pj = read_json(pe.path, max_bytes=200000)
                                        if isinstance(pj, dict) and isinstance(pj.get("tasks"), list):
                                            part["dense_total"] = len(pj["tasks"])
                                    elif pn.startswith("d") and pn.endswith(".pt"):
                                        part["dense_done"] += 1
                                    elif pn.startswith("d") and pn.endswith(".claim"):
                                        part["dense_claims"] += 1
                                    elif pn.startswith("e") and pn.endswith(".pt"):
                                        part["expert_sub_done"] += 1
                                        part["expert_done_tags"].append(pn[:-3])
                                        try:
                                            part["expert_sub_bytes"] += pe.stat(follow_symlinks=False).st_size
                                        except Exception:
                                            pass
                                    elif pn.startswith("e") and pn.endswith(".enc.json"):
                                        part["expert_enc_done"] += 1
                                        ej = read_json(pe.path, max_bytes=16000)
                                        if isinstance(ej, dict):
                                            part["trunc_reruns"] += int(ej.get("trunc_reruns") or 0)
                                            part["spot_mismatch"] += int(ej.get("spot_mismatch") or 0)
                                    elif pn.startswith("t") and pn.endswith(".claim"):
                                        cj = read_json(pe.path, max_bytes=2048)
                                        tag = pn[:-6]
                                        if isinstance(cj, dict):
                                            part["expert_claims"].append({
                                                "tag": tag,
                                                "host": cj.get("host"),
                                                "pid": cj.get("pid"),
                                                "ts": cj.get("ts"),
                                            })
                                        else:
                                            part["expert_claims"].append({"tag": tag, "host": None, "pid": None, "ts": None})
                        except Exception:
                            pass
                        done_set = set(part["expert_done_tags"])
                        for cl in part["expert_claims"]:
                            tnum = cl["tag"][1:]
                            cl["done"] = (f"e{tnum}" in done_set)
                        part["expert_claims"].sort(key=lambda x: x["tag"])
                        part["expert_done_tags"].sort()
                        out["layer_parts"][str(li)] = part
        except Exception:
            pass
    out["layers_assembled"].sort(key=lambda x: x["layer"])
    return out

p3_dw = read_driver_work(os.path.join(WORK, "driver_work"))
conv_msi_log = parse_convert_log(os.path.join(WORK, "logs", "03_convert_msi.log"))
conv_asus_log = parse_convert_log(os.path.join(WORK, "logs", "03_convert_asus.log"))

# Phase 4 verify, eval & NAS backup (read-only; NEVER traverses /mnt/nas_backup)
def _parse_iso_ts(s):
    if not s:
        return None
    try:
        return datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except Exception:
        return None

def parse_verify_log(path):
    res = {
        "exists": os.path.isfile(path), "status": None, "mtime": None, "size": 0,
        "format": None, "avg_bpw": None, "disk_gb": None, "disk_bytes": None,
        "text_gpu_gib": None, "sha256": None, "weights_sha256": None,
        "tensors_checked": None, "payload_hashes": None, "scales_finite": None,
        "sample_decoded": None, "storage_kinds": {}, "trellis_codes": {},
        "native_tp": None, "folder_files": None, "tail": [],
    }
    if not res["exists"]:
        return res
    try:
        st = os.stat(path)
        res["mtime"] = int(st.st_mtime)
        res["size"] = st.st_size
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            raw = f.read()
    except Exception:
        return res
    lines = [l.rstrip() for l in raw.splitlines() if l.strip()]
    res["tail"] = lines[-18:]
    for line in lines:
        if "FITQ Verification Receipt" in line:
            if "PASS" in line:
                res["status"] = "pass"
            elif "FAIL" in line:
                res["status"] = "fail"
        s = line.strip()
        if s.startswith("Format:"):
            res["format"] = s.split(":", 1)[1].strip()
        elif s.startswith("Average width:"):
            m = re.search(r"([\d.]+)\s*bpw", s)
            if m:
                res["avg_bpw"] = float(m.group(1))
        elif s.startswith("On-disk size:"):
            m1 = re.search(r"([\d.]+)\s*GB", s)
            if m1:
                res["disk_gb"] = float(m1.group(1))
            m2 = re.search(r"\(([\d,]+)\s*B\)", s)
            if m2:
                res["disk_bytes"] = int(m2.group(1).replace(",", ""))
        elif s.startswith("Text GPU weights:"):
            m = re.search(r"([\d.]+)\s*GiB", s)
            if m:
                res["text_gpu_gib"] = float(m.group(1))
        elif s.startswith("SHA-256:"):
            m = re.search(r"([0-9a-f]{16,64})", s)
            if m:
                res["sha256"] = m.group(1)
        elif s.startswith("Weights SHA-256:"):
            m = re.search(r"([0-9a-f]{16,64})", s)
            if m:
                res["weights_sha256"] = m.group(1)
        elif s.startswith("Tensors checked:"):
            m = re.search(r"Tensors checked:\s*([\d,]+)", s)
            if m:
                res["tensors_checked"] = int(m.group(1).replace(",", ""))
            mh = re.search(r"([\d,]+)\s+payload hashes", s)
            if mh:
                res["payload_hashes"] = int(mh.group(1).replace(",", ""))
            ms = re.search(r"([\d,]+)\s+FP32/FP16 scales finite", s)
            if ms:
                res["scales_finite"] = int(ms.group(1).replace(",", ""))
            md = re.search(r"([\d,]+)\s+sample-decoded", s)
            if md:
                res["sample_decoded"] = int(md.group(1).replace(",", ""))
        elif s.startswith("Storage kinds:"):
            body = s.split(":", 1)[1].strip()
            for km in re.finditer(r"([a-zA-Z0-9_]+):(\d+)", body):
                res["storage_kinds"][km.group(1)] = int(km.group(2))
        elif s.startswith("Trellis codes:"):
            body = s.split(":", 1)[1].strip()
            for km in re.finditer(r"([a-zA-Z0-9_]+):(\d+)", body):
                res["trellis_codes"][km.group(1)] = int(km.group(2))
        elif s.startswith("Native TP compat:"):
            res["native_tp"] = s.split(":", 1)[1].strip()
        elif s.startswith("Folder files:"):
            res["folder_files"] = s.split(":", 1)[1].strip()
    return res

def parse_out_readme(path):
    res = {}
    if not os.path.isfile(path):
        return res
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            txt = f.read(8192)
        for pat, key in (
            (r"\*\*Text GPU Weights\*\*\s*\|\s*([\d.]+)\s*GB", "text_gpu_gb"),
            (r"\*\*Total GPU Weights\*\*\s*\|\s*([\d.]+)\s*GB", "total_gpu_gb"),
            (r"\*\*Host Tables\*\*\s*\|\s*([\d.]+)\s*GB", "host_tables_gb"),
            (r"\*\*Total On-Disk Size\*\*\s*\|\s*([\d.]+)\s*GB", "total_disk_gb"),
            (r"\*\*Native TP Compatibility\*\*\s*\|\s*([^\n|]+)", "native_tp"),
            (r"\*\*Activation Quantization\*\*\s*\|\s*([^\n|]+)", "activation"),
        ):
            m = re.search(pat, txt)
            if m:
                val = m.group(1).strip()
                res[key] = float(val) if key.endswith("_gb") else val
    except Exception:
        pass
    return res

def parse_eval_and_backup_log(path):
    res = {
        "exists": os.path.isfile(path), "mtime": None, "size": 0, "name": os.path.basename(path),
        "start_eval_ts": None, "end_eval_ts": None, "eval_rc": None, "shard_spec": None,
        "host": None, "fitq_version": None, "abort_msg": None,
        "plan_published": False, "plan_state": None, "shard_saved": False, "shard_elapsed_s": None,
        "waiting_remote": [],
        "passes": [], "ref_cache_events": [],
        "layer_history": [], "last_layer": None,
        "backup": {
            "started": False, "start_ts": None, "end_ts": None, "rc": None,
            "stage": "pending", "bytes_done": None, "pct": None,
            "rate": None, "eta": None, "xfr": None, "last_line": None,
            "transfer_complete": False, "attr_only_errors": 0, "other_errors": 0,
        },
        "tail": [],
    }
    if not res["exists"]:
        return res
    try:
        st = os.stat(path)
        res["mtime"] = int(st.st_mtime)
        res["size"] = st.st_size
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            if st.st_size > 262144:
                head = f.read(65536)
                f.seek(st.st_size - 196608)
                tail_raw = f.read()
                raw = head + "\n" + tail_raw
            else:
                raw = f.read()
    except Exception:
        return res

    # Normalize \r progress updates so each line keeps its latest state
    norm_lines = []
    for chunk in raw.splitlines():
        if "\r" in chunk:
            sub = [x.strip() for x in chunk.split("\r") if x.strip()]
            if sub:
                norm_lines.append(sub[-1])
        else:
            s = chunk.strip()
            if s:
                norm_lines.append(s)
    res["tail"] = norm_lines[-20:]

    re_start_eval = re.compile(r"^\[start-eval(?:-(\d+/\d+))?\]\s+(\S+)(?:.*?host=(\S+))?(?:.*?fitq=(\S+))?")
    re_end_eval = re.compile(r"^\[end-eval(?:-(\d+/\d+))?\]\s+(\S+)\s+rc=(-?\d+)")
    re_pass = re.compile(
        r"\[fitq eval\]\s+pass=(\S+)\s+orig=(\S+)\s+quant=(\S+)\s+rows=(\d+)\s+seq_len=(\d+)\s+"
        r"batch_size=(\d+)\s+scored=([\d,]+)/([\d,]+)\s+score_tokens=(\S+)\s+\(([^)]+)\)\s+"
        r"activation=(\S+)(?:\s+sim_tp=(\d+))?\s+device=(\S+)\s+dtype=(\S+)"
    )
    re_layer = re.compile(
        r"\[fitq eval\]\s+layer\s+(\d+)/(\d+)\s+\(L(\d+)\):\s+([\d.]+)s\s+elapsed\s+"
        r"\(([\d.]+)s/layer,\s+ETA\s+([\d.]+)m(?:,\s+RAM\s+([\d.]+)\s+GiB\s+avail)?\)"
    )
    re_plan_pub = re.compile(r"\[fitq eval\]\s+multi-host\s+lead\s+(\d+/\d+):\s+published plan")
    re_plan_wait = re.compile(r"\[fitq eval\]\s+multi-host\s+worker\s+(\d+/\d+):\s+waiting for")
    re_plan_load = re.compile(r"\[fitq eval\]\s+multi-host\s+worker\s+(\d+/\d+):\s+loaded plan")
    re_shard_saved = re.compile(r"\[fitq eval\]\s+multi-host\s+worker\s+(\d+/\d+):\s+saved\s+\S+\s+\(([\d.]+)s\)")
    re_wait_remote = re.compile(r"\[fitq eval\]\s+multi-host\s+lead\s+(\d+/\d+):\s+local shard done;\s+waiting for remote shard\(s\)\s+\[([^\]]*)\]")
    re_start_bkp = re.compile(r"^\[start-backup\]\s+(\S+)")
    re_end_bkp = re.compile(r"^\[end-backup\]\s+(\S+)\s+rc=(-?\d+)")
    re_rsync = re.compile(r"^([\d,]+)\s+(\d+)%\s+(\S+/s)\s+(\d+:\d+(?::\d+)?)(?:.*?\(xfr#(\d+)[^)]*\))?")

    in_backup = False
    for line in norm_lines:
        ms = re_start_eval.match(line)
        if ms:
            if ms.group(1):
                res["shard_spec"] = ms.group(1)
            res["start_eval_ts"] = _parse_iso_ts(ms.group(2))
            if ms.group(3):
                res["host"] = ms.group(3)
            if ms.group(4):
                res["fitq_version"] = ms.group(4)
            continue
        me = re_end_eval.match(line)
        if me:
            if me.group(1):
                res["shard_spec"] = me.group(1)
            res["end_eval_ts"] = _parse_iso_ts(me.group(2))
            res["eval_rc"] = int(me.group(3))
            continue
        if line.startswith("[abort]"):
            res["abort_msg"] = line
            continue
        if re_plan_pub.search(line):
            res["plan_published"] = True
            res["plan_state"] = "published"
            continue
        if re_plan_wait.search(line):
            if res["plan_state"] != "loaded":
                res["plan_state"] = "waiting"
            continue
        if re_plan_load.search(line):
            res["plan_state"] = "loaded"
            continue
        mss = re_shard_saved.search(line)
        if mss:
            res["shard_saved"] = True
            res["shard_elapsed_s"] = float(mss.group(2))
            continue
        mwr = re_wait_remote.search(line)
        if mwr:
            res["waiting_remote"] = [int(x.strip()) for x in mwr.group(2).split(",") if x.strip().isdigit()]
            continue
        ml = re_layer.search(line)
        if ml:
            item = {
                "step": int(ml.group(1)),
                "total": int(ml.group(2)),
                "phys_l": int(ml.group(3)),
                "elapsed_s": float(ml.group(4)),
                "per_layer_s": float(ml.group(5)),
                "eta_s": int(round(float(ml.group(6)) * 60.0)),
                "ram_avail_gib": float(ml.group(7)) if ml.group(7) else None,
            }
            res["last_layer"] = item
            res["layer_history"].append(item)
            if len(res["layer_history"]) > 64:
                res["layer_history"] = res["layer_history"][-64:]
            continue
        mp = re_pass.search(line)
        if mp:
            pname = mp.group(1)
            base_name = re.sub(r":shard\d+/\d+$", "", pname)
            res["passes"].append({
                "name": pname,
                "base_name": base_name,
                "orig": mp.group(2),
                "quant": mp.group(3),
                "rows": int(mp.group(4)),
                "seq_len": int(mp.group(5)),
                "batch_size": int(mp.group(6)),
                "scored": int(mp.group(7).replace(",", "")),
                "total_valid": int(mp.group(8).replace(",", "")),
                "score_tokens": mp.group(9),
                "mode": mp.group(10),
                "activation": mp.group(11),
                "sim_tp": int(mp.group(12)) if mp.group(12) else None,
                "device": mp.group(13),
                "dtype": mp.group(14),
            })
            continue
        if "[fitq eval] ref-cache" in line:
            res["ref_cache_events"].append(line)
            if len(res["ref_cache_events"]) > 10:
                res["ref_cache_events"] = res["ref_cache_events"][-10:]
            continue
        msb = re_start_bkp.match(line)
        if msb:
            in_backup = True
            res["backup"]["started"] = True
            res["backup"]["start_ts"] = _parse_iso_ts(msb.group(1))
            res["backup"]["stage"] = "checkpoint"
            continue
        meb = re_end_bkp.match(line)
        if meb:
            res["backup"]["end_ts"] = _parse_iso_ts(meb.group(1))
            res["backup"]["rc"] = int(meb.group(2))
            res["backup"]["stage"] = "done" if res["backup"]["rc"] == 0 else "failed"
            continue
        if in_backup:
            if "auto_width_map.json" in line or "sensitivity_personal" in line:
                res["backup"]["stage"] = "metadata"
            if "rsync:" in line:
                if re.search(r"rsync:\s+\[\w+\]\s+(?:chgrp|chown|failed to set (?:times|permissions)).*Operation not permitted", line):
                    res["backup"]["attr_only_errors"] += 1
                else:
                    res["backup"]["other_errors"] += 1
            if "to-chk=0/" in line and "100%" in line:
                res["backup"]["transfer_complete"] = True
            mr = re_rsync.match(line)
            if mr:
                res["backup"]["bytes_done"] = int(mr.group(1).replace(",", ""))
                res["backup"]["pct"] = int(mr.group(2))
                res["backup"]["rate"] = mr.group(3)
                res["backup"]["eta"] = mr.group(4)
                if mr.group(5):
                    res["backup"]["xfr"] = int(mr.group(5))
                # Strip trailing concatenated rsync warning from display line
                res["backup"]["last_line"] = line.split("rsync:", 1)[0].strip() if "rsync:" in line else line
    return res

def _extract_suite_metrics(rep):
    if not isinstance(rep, dict):
        return None
    m = rep.get("metrics") if isinstance(rep.get("metrics"), dict) else rep
    txt = rep.get("text") if isinstance(rep.get("text"), dict) else {}
    return {
        "doc_count": m.get("doc_count") or txt.get("rows"),
        "tokens_evaluated": rep.get("tokens_evaluated") or m.get("tokens_evaluated"),
        "kl_mean": m.get("kl_mean") if m.get("kl_mean") is not None else m.get("kld_mean"),
        "kl_macro_mean": m.get("kl_macro_mean"),
        "rev_kl_mean": m.get("rev_kl_mean"),
        "kl_p95": m.get("kl_p95"),
        "kl_p99": m.get("kl_p99"),
        "kl_max": m.get("kl_max"),
        "top1_match": m.get("top1_match") if m.get("top1_match") is not None else m.get("top1"),
        "top5_match": m.get("top5_match"),
        "hc_flip_rate": m.get("hc_flip_rate"),
        "hc_flips": m.get("hc_flips"),
        "rel_delta_ppl_pct": m.get("rel_delta_ppl_pct"),
        "ppl_orig": m.get("ppl_orig"),
        "ppl_quant": m.get("ppl_quant"),
        "bpw": rep.get("bpw") or m.get("bpw"),
        "elapsed_s": rep.get("elapsed_s"),
        "in_sample_warning": rep.get("in_sample_warning"),
    }

mh_msi_fp = os.path.join(WORK, "logs", "04_eval_multihost_msi.log")
mh_asus_fp = os.path.join(WORK, "logs", "04_eval_multihost_asus.log")
legacy_eval_fp = os.path.join(WORK, "logs", "04_eval_and_backup_msi.log")
use_mh_msi = os.path.isfile(mh_msi_fp)

out_info = {
    "exists": os.path.isdir(OUT), "shards": 0, "bytes": 0,
    "manifest_exists": False, "manifest_name": None, "manifest_bytes": 0, "manifest_sha256": None,
    "readme": parse_out_readme(os.path.join(OUT, "README.md")),
    "verify_log": parse_verify_log(os.path.join(WORK, "logs", "04_verify_msi.log")),
    "verify_exit": read_exit(os.path.join(WORK, "logs", "04_verify_msi.exit")),
    "eval_log": parse_eval_and_backup_log(mh_msi_fp if use_mh_msi else legacy_eval_fp),
    "eval_asus_log": parse_eval_and_backup_log(mh_asus_fp),
    "eval_exit": read_exit(os.path.join(WORK, "logs", "04_eval_msi.exit")),
    "eval_asus_exit": read_exit(os.path.join(WORK, "logs", "04_eval_asus.exit")),
    "backup_exit": read_exit(os.path.join(WORK, "logs", "04_backup_msi.exit")),
    "script_exists": os.path.isfile(os.path.join(WORK, "scripts", "run_phase4_msi.sh")),
    "eval_shards": {"exists": False, "plan_meta": None, "shards": [], "spill_dirs": []},
    "spill": {"dir": None, "files": [], "pair_bytes": 0},
    "ref_cache": {"exists": False, "files": 0, "bytes": 0},
    "multisuite": None,
    "eval_reports": [],
}
if out_info["exists"]:
    try:
        with os.scandir(OUT) as it:
            for e in it:
                try:
                    if e.is_file(follow_symlinks=False):
                        st = e.stat(follow_symlinks=False)
                        out_info["bytes"] += st.st_size
                        if e.name.endswith(".safetensors") or e.name.endswith(".bin") or e.name.endswith(".fitq"):
                            out_info["shards"] += 1
                        if e.name in ("fitq_manifest.json", "manifest.json"):
                            if not out_info["manifest_exists"] or e.name == "fitq_manifest.json":
                                out_info["manifest_exists"] = True
                                out_info["manifest_name"] = e.name
                                out_info["manifest_bytes"] = st.st_size
                except Exception:
                    pass
    except Exception:
        pass
    sha_fp = os.path.join(OUT, "fitq_manifest.json.sha256")
    if os.path.isfile(sha_fp):
        try:
            with open(sha_fp, "r", encoding="utf-8", errors="replace") as sf:
                out_info["manifest_sha256"] = sf.read(256).strip().split()[0]
        except Exception:
            pass

shards_dir = os.path.join(WORK, "eval_shards")
if os.path.isdir(shards_dir):
    out_info["eval_shards"]["exists"] = True
    pm_fp = os.path.join(shards_dir, "plan_meta.json")
    if os.path.isfile(pm_fp):
        pmj = read_json(pm_fp)
        if isinstance(pmj, dict) and not pmj.get("_truncated"):
            suites_clean = []
            for sp in (pmj.get("suites") or []):
                p_list = []
                for pk in ("pass1", "pass2"):
                    pv = sp.get(pk)
                    if isinstance(pv, dict):
                        p_list.append({
                            "key": pk,
                            "name": pv.get("pass_name") or sp.get("name"),
                            "total_rows": pv.get("total_rows"),
                            "seq_len": pv.get("seq_len"),
                            "eff_bs": pv.get("eff_bs"),
                            "ranges": pv.get("ranges") or [],
                            "score_tokens_mode": pv.get("score_tokens_mode"),
                        })
                suites_clean.append({
                    "name": sp.get("name"),
                    "dual_pass": bool(sp.get("dual_pass")),
                    "passes": p_list,
                })
            out_info["eval_shards"]["plan_meta"] = {
                "format": pmj.get("format"),
                "multi_host": bool(pmj.get("multi_host")),
                "num_shards": int(pmj.get("num_shards") or 1),
                "activation": pmj.get("activation"),
                "dtype": pmj.get("dtype"),
                "sim_tp": pmj.get("sim_tp"),
                "max_host_ram_bytes": pmj.get("max_host_ram_bytes"),
                "suites": suites_clean,
            }
    try:
        with os.scandir(shards_dir) as it:
            for e in it:
                if e.is_file(follow_symlinks=False):
                    msz = re.match(r"^shard_(\d+)_of_(\d+)\.npz$", e.name)
                    if msz:
                        st = e.stat(follow_symlinks=False)
                        out_info["eval_shards"]["shards"].append({
                            "name": e.name,
                            "idx": int(msz.group(1)),
                            "total": int(msz.group(2)),
                            "bytes": st.st_size,
                            "mtime": int(st.st_mtime),
                        })
                elif e.is_dir(follow_symlinks=False) and e.name.startswith("fitq_eval_spill_"):
                    sfiles = []
                    pass_max = {}
                    try:
                        with os.scandir(e.path) as sit:
                            for se in sit:
                                if se.is_file(follow_symlinks=False) and se.name.endswith(".bin"):
                                    sst = se.stat(follow_symlinks=False)
                                    sfiles.append({"name": se.name, "bytes": sst.st_size, "mtime": int(sst.st_mtime)})
                                    mp2 = re.match(r"^(p\d+)_(?:orig|quant)\.bin$", se.name)
                                    if mp2 and sst.st_size > pass_max.get(mp2.group(1), 0):
                                        pass_max[mp2.group(1)] = sst.st_size
                    except Exception:
                        pass
                    sfiles.sort(key=lambda x: x["name"])
                    out_info["eval_shards"]["spill_dirs"].append({
                        "dir": e.name,
                        "files": sfiles,
                        "pair_bytes": sum(v * 2 for v in pass_max.values()),
                    })
        out_info["eval_shards"]["shards"].sort(key=lambda x: x["idx"])
    except Exception:
        pass

eval_dir = os.path.join(WORK, "eval_reports")
if os.path.isdir(eval_dir):
    spill_dirs = sorted(glob.glob(os.path.join(eval_dir, "fitq_eval_spill_*")))
    if spill_dirs:
        sd = spill_dirs[-1]
        out_info["spill"]["dir"] = os.path.basename(sd)
        pass_max = {}
        try:
            with os.scandir(sd) as it:
                for e in it:
                    if e.is_file(follow_symlinks=False) and e.name.endswith(".bin"):
                        st = e.stat(follow_symlinks=False)
                        out_info["spill"]["files"].append({
                            "name": e.name,
                            "bytes": st.st_size,
                            "mtime": int(st.st_mtime),
                        })
                        mp = re.match(r"^(p\d+)_(?:orig|quant)\.bin$", e.name)
                        if mp:
                            pk = mp.group(1)
                            if st.st_size > pass_max.get(pk, 0):
                                pass_max[pk] = st.st_size
            out_info["spill"]["files"].sort(key=lambda x: x["name"])
            out_info["spill"]["pair_bytes"] = sum(v * 2 for v in pass_max.values())
        except Exception:
            pass

    ms_fp = os.path.join(eval_dir, "multisuite_summary.json")
    if os.path.isfile(ms_fp):
        msj = read_json(ms_fp)
        if isinstance(msj, dict):
            suites_out = {}
            for sname, srep in (msj.get("suites") or {}).items():
                sm = _extract_suite_metrics(srep)
                if sm:
                    suites_out[sname] = sm
            out_info["multisuite"] = {
                "format": msj.get("format"),
                "orig_model": msj.get("orig_model"),
                "quant_model": msj.get("quant_model"),
                "device": msj.get("device"),
                "dtype": msj.get("dtype"),
                "activation_route": msj.get("activation_route"),
                "suite_count": msj.get("suite_count") or len(suites_out),
                "layers_evaluated": msj.get("layers_evaluated"),
                "elapsed_s": msj.get("elapsed_s"),
                "suites": suites_out,
            }

rc_dir = os.path.join(WORK, "eval_ref_cache")
if os.path.isdir(rc_dir):
    out_info["ref_cache"]["exists"] = True
    try:
        with os.scandir(rc_dir) as it:
            for e in it:
                if e.is_file(follow_symlinks=False):
                    out_info["ref_cache"]["files"] += 1
                    out_info["ref_cache"]["bytes"] += e.stat(follow_symlinks=False).st_size
    except Exception:
        pass

for pattern in (
    os.path.join(WORK, "eval_report*.json"),
    os.path.join(OUT, "eval_report*.json"),
    os.path.join(eval_dir, "*.json"),
):
    for fp in sorted(glob.glob(pattern)):
        bn = os.path.basename(fp)
        if bn == "multisuite_summary.json":
            continue
        ej = read_json(fp)
        if isinstance(ej, dict):
            sm = _extract_suite_metrics(ej) or {}
            out_info["eval_reports"].append({
                "name": bn,
                "mean_kld": sm.get("kl_mean"),
                "top1": sm.get("top1_match"),
                "bpw": sm.get("bpw"),
                "kl_macro_mean": sm.get("kl_macro_mean"),
                "rev_kl_mean": sm.get("rev_kl_mean"),
                "hc_flip_rate": sm.get("hc_flip_rate"),
                "rel_delta_ppl_pct": sm.get("rel_delta_ppl_pct"),
                "tokens_evaluated": sm.get("tokens_evaluated"),
            })

# Phase 4b: +0 B FP32 s_row healing (read-only; NEVER reads .pt/.safetensors contents)
def parse_heal_log(log_path):
    res = {
        "exists": False, "size": 0, "mtime": 0,
        "start_iso": None, "start_ts": None, "host": None, "rank": None, "world_size": None,
        "end_iso": None, "end_rc": None,
        "rollback": None,
        "listening": None, "connected": False, "peer_addr": None,
        "teacher_cache_reused": False, "teacher_cache_invalidated": False,
        "teacher_cache_progress": None, "teacher_cache_events": [],
        "plan": None, "layer_sync": None,
        "b0": None,
        "early_steps": [], "eval_trace": [],
        "last_step": None, "steps_total": None,
        "early_stopped": None,
        "patch": None, "done": None,
        "error": None,
        "tail": [],
    }
    if not os.path.isfile(log_path):
        return res
    try:
        st = os.stat(log_path)
        res["exists"] = True
        res["size"] = st.st_size
        res["mtime"] = int(st.st_mtime)
        if st.st_size > 524288:
            with open(log_path, "rb") as f:
                f.seek(st.st_size - 524288)
                txt = f.read().decode("utf-8", errors="replace")
        else:
            with open(log_path, "r", encoding="utf-8", errors="replace") as f:
                txt = f.read()
        lines = txt.splitlines()
    except Exception:
        return res

    res["tail"] = [ln[:260] for ln in lines[-40:]]
    re_start = re.compile(r"^\[start\]\s+(\S+)(?:.*?host=(\S+))?(?:.*?rank=(\d+)/(\d+))?")
    re_end = re.compile(r"^\[end\]\s+(\S+)\s+rc=(-?\d+)")
    re_rb = re.compile(r"\[fitq heal\]\s+Saved reversible rollback sidecar:\s+(\S+)\s+\((\d+)\s+tensors,\s+([\d.]+)\s+MiB\)")
    re_listen = re.compile(r"\[fitq heal multi-host r(\d+)/(\d+)\]\s+Listening on\s+(\S+)")
    re_conn_r0 = re.compile(r"\[fitq heal multi-host r(\d+)/(\d+)\]\s+Connected rank\s+(\d+)\s+from\s+(\S+)")
    re_conn_r1 = re.compile(r"\[fitq heal multi-host r(\d+)/(\d+)\]\s+Connected to master\s+(\S+)")
    re_tc = re.compile(r"\[TeacherCache\s+([^\]]+)\]\s+L(\d+)\s+\((\d+)/(\d+)\)\s+\((\d+)\s+rows\)\s+elapsed=([\d.]+)s")
    re_plan = re.compile(
        r"\[fitq heal[^\]]*\]\s+plan:\s+mode=(\S+)\s+\(free_vram=([\d.]+)/([\d.]+)\s+GiB,\s+"
        r"host_ram_avail=([\d.]+)\s+GiB,\s+q=([\d.]+)\s+GiB,\s+unified=(\w+)\)\s+->\s+"
        r"est_vram=([\d.]+)\s+GiB,\s+est_host_ram=([\d.]+)\s+GiB,\s+micro_bs=(\d+),\s+"
        r"ckpt=(\d+)/(\d+)L,\s+eval_bs=(\d+),\s+logit_chunk=(\d+)"
    )
    re_sync = re.compile(r"\[fitq heal[^\]]*\]\s+stream layer_sync:\s+train=(\w+)\s+val=(\w+)\s+guard=(\w+)")
    re_b0 = re.compile(r"\[fitq heal[^\]]*\]\s+B0\s+val_kl=([\d.]+)\s+macro=([\d.]+)\s+top1=([\d.]+)%\s+\(([\d.]+)s")
    re_early = re.compile(r"\[fitq heal s=(\d+)/(\d+)\]\s+train_fwd_kl=([\d.]+)\s+step_s=([\d.]+)s")
    re_eval = re.compile(
        r"\[fitq heal s=(\d+)/(\d+)\]\s+lr=([\deE.+-]+)\s+val_kl=([\d.]+)\s+\(([+-]?[\d.]+)%,\s+macro\s+([+-]?[\d.]+)%\)"
        r"(?:\s+guard=([\d.]+)\s+\(([+-]?[\d.]+)%,\s+(OK|REJECT)\))?\s+rms_d=([\d.]+)\s+avg_step=([\d.]+)s\s+t=([\d.]+)s"
    )
    re_estop = re.compile(r"\[fitq heal\]\s+Early stop at step\s+(\d+)\s+\(best_step=(\d+),\s+best_val_kl=([\d.]+)\)")
    re_patch = re.compile(
        r"\[fitq heal[^\]]*\]\s+Patched \+0 B FP32 s_row\s+\((\d+)\s+tensors,\s+sharded=(\w+),\s+verify_errors=(\d+)\)\s+->\s+(\S+)\s+\(([\d.]+)s\)"
    )
    re_done = re.compile(
        r"\[fitq heal DONE\]\s+val_kl:\s+([\d.]+)\s+->\s+([\d.]+)\s+\(([+-]?[\d.]+)%,\s+best_step=(\d+),\s+alpha=([\d.]+)\)\s+\|\s+"
        r"(\d+)\s+GPU\(s\),\s+([\d.]+)s/step,\s+train=([\d.]+)s,\s+total=([\d.]+)s,\s+peak_vram=([\d.]+)\s+GiB"
    )

    for ln in lines:
        m = re_start.search(ln)
        if m:
            res["start_iso"] = m.group(1)
            res["start_ts"] = parse_iso_ts(m.group(1))
            if m.group(2):
                res["host"] = m.group(2)
            if m.group(3):
                res["rank"] = int(m.group(3))
            if m.group(4):
                res["world_size"] = int(m.group(4))
            res["end_iso"] = None
            res["end_rc"] = None
            res["error"] = None
            res["early_steps"] = []
            res["eval_trace"] = []
            res["early_stopped"] = None
            res["patch"] = None
            res["done"] = None
            continue
        m = re_end.search(ln)
        if m:
            res["end_iso"] = m.group(1)
            res["end_rc"] = int(m.group(2))
            continue
        m = re_rb.search(ln)
        if m:
            res["rollback"] = {
                "path": m.group(1),
                "tensor_count": int(m.group(2)),
                "sidecar_mib": float(m.group(3)),
            }
            continue
        m = re_listen.search(ln)
        if m:
            res["listening"] = m.group(3)
            continue
        m = re_conn_r0.search(ln)
        if m:
            res["connected"] = True
            res["peer_addr"] = m.group(4)
            continue
        m = re_conn_r1.search(ln)
        if m:
            res["connected"] = True
            res["peer_addr"] = m.group(3)
            continue
        if "[TeacherCache]" in ln:
            if "Reusing verified cache" in ln:
                res["teacher_cache_reused"] = True
            if "Invalidating" in ln or "Rebuilding stale" in ln:
                res["teacher_cache_invalidated"] = True
            res["teacher_cache_events"].append(ln.strip()[:220])
            res["teacher_cache_events"] = res["teacher_cache_events"][-10:]
            continue
        m = re_tc.search(ln)
        if m:
            res["teacher_cache_progress"] = {
                "rank_label": m.group(1).strip(),
                "layer": int(m.group(2)),
                "cur": int(m.group(3)),
                "tot": int(m.group(4)),
                "rows": int(m.group(5)),
                "elapsed_s": float(m.group(6)),
            }
            continue
        m = re_plan.search(ln)
        if m:
            res["plan"] = {
                "weight_mode": m.group(1),
                "free_vram_gib": float(m.group(2)),
                "total_vram_gib": float(m.group(3)),
                "host_ram_avail_gib": float(m.group(4)),
                "q_bytes_gib": float(m.group(5)),
                "unified_memory": m.group(6).lower() == "true",
                "est_vram_gib": float(m.group(7)),
                "est_host_ram_gib": float(m.group(8)),
                "micro_bs": int(m.group(9)),
                "n_checkpointed_layers": int(m.group(10)),
                "n_layers": int(m.group(11)),
                "eval_bs": int(m.group(12)),
                "logit_chunk": int(m.group(13)),
            }
            continue
        m = re_sync.search(ln)
        if m:
            res["layer_sync"] = {
                "train": m.group(1).lower() == "true",
                "val": m.group(2).lower() == "true",
                "guard": m.group(3).lower() == "true",
            }
            continue
        m = re_b0.search(ln)
        if m:
            res["b0"] = {
                "val_kl": float(m.group(1)),
                "macro_kl": float(m.group(2)),
                "top1_pct": float(m.group(3)),
                "elapsed_s": float(m.group(4)),
            }
            continue
        m = re_early.search(ln)
        if m:
            st_i = int(m.group(1))
            tot_i = int(m.group(2))
            res["last_step"] = st_i
            res["steps_total"] = tot_i
            res["early_steps"].append({
                "step": st_i,
                "train_fwd_kl": float(m.group(3)),
                "step_s": float(m.group(4)),
            })
            res["early_steps"] = res["early_steps"][-10:]
            continue
        m = re_eval.search(ln)
        if m:
            st_i = int(m.group(1))
            tot_i = int(m.group(2))
            res["last_step"] = st_i
            res["steps_total"] = tot_i
            rec = {
                "step": st_i,
                "lr": float(m.group(3)),
                "val_kl": float(m.group(4)),
                "val_kl_delta_pct": float(m.group(5)),
                "val_macro_delta_pct": float(m.group(6)),
                "rms_delta": float(m.group(10)),
                "avg_step_s": float(m.group(11)),
                "elapsed_s": float(m.group(12)),
            }
            if m.group(7) is not None:
                rec["guard_val_kl"] = float(m.group(7))
                rec["guard_val_delta_pct"] = float(m.group(8))
                rec["guard_ok"] = (m.group(9) == "OK")
            res["eval_trace"].append(rec)
            res["eval_trace"] = res["eval_trace"][-60:]
            continue
        m = re_estop.search(ln)
        if m:
            res["early_stopped"] = {
                "step": int(m.group(1)),
                "best_step": int(m.group(2)),
                "best_val_kl": float(m.group(3)),
            }
            continue
        m = re_patch.search(ln)
        if m:
            res["patch"] = {
                "patched_packed_scales": int(m.group(1)),
                "sharded": m.group(2).lower() == "true",
                "verify_errors": int(m.group(3)),
                "out_path": m.group(4),
                "elapsed_s": float(m.group(5)),
            }
            continue
        m = re_done.search(ln)
        if m:
            res["done"] = {
                "b0_val_kl": float(m.group(1)),
                "best_val_kl": float(m.group(2)),
                "best_val_kl_delta_pct": float(m.group(3)),
                "best_step": int(m.group(4)),
                "best_alpha": float(m.group(5)),
                "n_gpus": int(m.group(6)),
                "sec_per_step": float(m.group(7)),
                "train_elapsed_s": float(m.group(8)),
                "total_elapsed_s": float(m.group(9)),
                "peak_vram_gib": float(m.group(10)),
            }
            continue
        if "fitq heal: FAILED:" in ln or "RuntimeError:" in ln or "Traceback (most recent call last):" in ln:
            res["error"] = ln.strip()[:240]
    return res

heal_dir = os.path.join(WORK, "heal_work")
heal_work_info = {"exists": False, "files": [], "bytes": 0, "teacher_cache_ready": False, "teacher_cache_meta": None}
if os.path.isdir(heal_dir):
    heal_work_info["exists"] = True
    try:
        with os.scandir(heal_dir) as it:
            for e in it:
                try:
                    if e.is_file(follow_symlinks=False):
                        st = e.stat(follow_symlinks=False)
                        heal_work_info["bytes"] += st.st_size
                        heal_work_info["files"].append({
                            "name": e.name,
                            "bytes": st.st_size,
                            "mtime": int(st.st_mtime),
                        })
                        if e.name.startswith("teacher_cache") and e.name.endswith(".pt"):
                            heal_work_info["teacher_cache_ready"] = True
                        if e.name.endswith(".meta.json") and st.st_size <= 65536:
                            mj = read_json(e.path, max_bytes=65536)
                            if isinstance(mj, dict) and not mj.get("_truncated"):
                                heal_work_info["teacher_cache_meta"] = {
                                    "requested_train_rows": mj.get("requested_train_rows"),
                                    "requested_val_rows": mj.get("requested_val_rows"),
                                    "requested_seq_len": mj.get("requested_seq_len"),
                                    "requested_guard_rows": mj.get("requested_guard_rows"),
                                    "elapsed_s": mj.get("elapsed_s"),
                                }
                except Exception:
                    pass
    except Exception:
        pass
    heal_work_info["files"].sort(key=lambda x: x["name"])

rb_path = os.path.join(OUT, "pre_heal_rollback.safetensors")
rb_info = {"exists": False, "bytes": 0, "mtime": 0}
if os.path.isfile(rb_path):
    try:
        st = os.stat(rb_path)
        rb_info = {"exists": True, "bytes": st.st_size, "mtime": int(st.st_mtime)}
    except Exception:
        pass

heal_report_raw = read_json(os.path.join(WORK, "heal_report.json"), max_bytes=400000)
heal_report = heal_report_raw if (isinstance(heal_report_raw, dict) and not heal_report_raw.get("_truncated")) else None
heal_info = {
    "script_msi_exists": os.path.isfile(os.path.join(WORK, "scripts", "run_phase4b_heal_msi.sh")),
    "script_asus_exists": os.path.isfile(os.path.join(WORK, "scripts", "run_phase4b_heal_asus.sh")),
    "rollback": rb_info,
    "heal_work": heal_work_info,
    "report": heal_report,
    "msi_log": parse_heal_log(os.path.join(WORK, "logs", "04b_heal_msi.log")),
    "asus_log": parse_heal_log(os.path.join(WORK, "logs", "04b_heal_asus.log")),
    "msi_exit": read_exit(os.path.join(WORK, "logs", "04b_heal_msi.exit")),
    "asus_exit": read_exit(os.path.join(WORK, "logs", "04b_heal_asus.exit")),
}

payload = {
    "work_dir": WORK,
    "out_dir": OUT,
    "disk": disk,
    "phase1": {
        "general": calib_summary("calib"),
        "personal": calib_summary("personal_calib"),
    },
    "phase2": {
        "general": {
            "log": parse_sens_log(os.path.join(WORK, "logs", "02_sens_general_msi.log")),
            "exit_code": read_exit(os.path.join(WORK, "logs", "02_sens_general_msi.exit")),
            "carry": parse_carry_dir(os.path.join(WORK, "hout_general", ".fisher_hout_carry")),
            "hout_done": os.path.isfile(os.path.join(WORK, "hout_general", "manifest.json")),
            "out": sens_out_info(os.path.join(WORK, "sensitivity")),
        },
        "personal": {
            "log": parse_sens_log(os.path.join(WORK, "logs", "02_sens_personal_asus.log")),
            "exit_code": read_exit(os.path.join(WORK, "logs", "02_sens_personal_asus.exit")),
            "carry": parse_carry_dir(os.path.join(WORK, "hout_personal", ".fisher_hout_carry")),
            "hout_done": os.path.isfile(os.path.join(WORK, "hout_personal", "manifest.json")),
            "out": sens_out_info(os.path.join(WORK, "sensitivity_personal")),
        },
    },
    "merge": {
        "width_map_exists": width_map_exists,
        "width_map_bytes": width_map_size,
        "plan_map_result": ({
            "predicted_bpw": plan_res.get("predicted_bpw"),
            "predicted_gb": plan_res.get("predicted_gb"),
            "native_tp": plan_res.get("native_tp"),
            "target_bpw": plan_res.get("target_bpw") or plan_res.get("final_bpw"),
            "expert_codes_per_layer_max": plan_res.get("expert_codes_per_layer_max"),
        } if isinstance(plan_res, dict) and not plan_res.get("_truncated") else None),
        "blend_calib": blend_calib,
        "hout_merged_exists": bool(hout_merged_manifest),
    },
    "phase3": {
        "driver_work_exists": p3_dw.get("exists"),
        "state": p3_dw.get("state"),
        "clock": p3_dw.get("clock"),
        "elastic": p3_dw.get("elastic"),
        "workers": p3_dw.get("workers"),
        "layers_assembled": p3_dw.get("layers_assembled"),
        "layer_parts": p3_dw.get("layer_parts"),
        "mtp_assembled": p3_dw.get("mtp_assembled"),
        "head_done": p3_dw.get("head_done"),
        "capture_dirs": p3_dw.get("capture_dirs"),
        "msi_log": conv_msi_log,
        "msi_exit": read_exit(os.path.join(WORK, "logs", "03_convert_msi.exit")),
        "asus_log": conv_asus_log,
        "asus_exit": read_exit(os.path.join(WORK, "logs", "03_convert_asus.exit")),
    },
    "phase4": out_info,
    "heal": heal_info,
}
print(json.dumps(payload, ensure_ascii=False))
"""
FITQ_WORK_PY_RENDERED = (
    FITQ_WORK_PY
    .replace("__FITQ_WORK_DIR__", json.dumps(FITQ_WORK_DIR))
    .replace("__FITQ_OUT_DIR__", json.dumps(FITQ_OUT_DIR))
)
FITQ_WORK_B64 = base64.b64encode(FITQ_WORK_PY_RENDERED.encode("utf-8")).decode("ascii")

REMOTE_PROBE_CMD = (
    "echo '===HOST==='; hostname; uptime -p 2>/dev/null || uptime; cat /proc/loadavg; "
    "echo '===CPU==='; head -n 1 /proc/stat; "
    "echo '===GPU==='; nvidia-smi --query-gpu=name,temperature.gpu,utilization.gpu,power.draw,clocks.gr --format=csv,noheader,nounits 2>/dev/null || true; "
    "echo '===GPU_APPS==='; nvidia-smi --query-compute-apps=pid,process_name,used_memory --format=csv,noheader,nounits 2>/dev/null || true; "
    "echo '===MEM==='; free -m; "
    "echo '===DISK==='; df -BG / | tail -n 1; "
    "echo '===THERMAL==='; for z in /sys/class/thermal/thermal_zone*/temp; do [ -r \"$z\" ] && cat \"$z\"; done 2>/dev/null || true; "
    "echo '===DOCKER==='; docker ps --format '{{.Names}}\t{{.Image}}\t{{.Status}}\t{{.RunningFor}}' 2>/dev/null || true; "
    "echo '===LLM_KV==='; docker inspect --format '{{range .Config.Env}}{{println .}}{{end}}' $(docker ps -q 2>/dev/null) 2>/dev/null | grep -E '^TF_DSV41_(CONTEXT|POOL_TOKENS)=' | sort -u; "
    "echo '===PROCS==='; ps -eo pid,pcpu,pmem,rss,etime,args --sort=-rss | head -n 45; "
    "echo '===VLLM_METRICS==='; "
    "mkey=''; for kf in \"$HOME/.local/state/dsv41-tf-surgical/api-key\" \"$HOME/.local/state/dsv41-surgical-v3/api-key\" \"$HOME/.config/dsv41-tf/api-key\"; do if [ -r \"$kf\" ]; then mkey=$(tr -d '\\r\\n' < \"$kf\" 2>/dev/null); break; fi; done; "
    "vports=$(ps -eo args 2>/dev/null | awk '/[v]llm serve|[v]llm\\.entrypoints|[t]ensorfold[^ ]* serve|[f]lare run/ {for(i=1;i<=NF;i++){if($i==\"--port\" && (i+1)<=NF && $(i+1) ~ /^[0-9]+$/) print $(i+1); else if($i ~ /^--port=[0-9]+$/) {sub(/^--port=/,\"\",$i); print $i}}}'); "
    "seen=''; "
    "for p in $vports 18402 18401 18400 18301 8000 8001 30000; do "
    "  case \" $seen \" in *\" $p \"*) continue ;; esac; "
    "  seen=\"$seen $p\"; "
    "  if [ -n \"$mkey\" ]; then out=$(curl -sS -m 2 -H \"Authorization: Bearer $mkey\" http://127.0.0.1:$p/metrics 2>/dev/null); else out=$(curl -sS -m 2 http://127.0.0.1:$p/metrics 2>/dev/null); fi; "
    "  if printf '%s\\n' \"$out\" | grep -Eq '^flare_'; then echo \"ENGINE:hyperflare\"; echo \"PORT:$p\"; printf '%s\\n' \"$out\" | grep -E '" + FLARE_METRIC_REGEX + "'; out2=$(curl -sS -m 2 http://127.0.0.1:$p/v1/models 2>/dev/null | tr '\\r\\n' ' '); echo \"MODELS:$out2\"; break; "
    "  elif printf '%s\\n' \"$out\" | grep -Eq '^(vllm|tensorfold):'; then echo \"PORT:$p\"; printf '%s\\n' \"$out\" | grep -E '" + VLLM_METRIC_REGEX + "'; if [ -n \"$mkey\" ]; then out2=$(curl -sS -m 2 -H \"Authorization: Bearer $mkey\" http://127.0.0.1:$p/ 2>/dev/null); else out2=$(curl -sS -m 2 http://127.0.0.1:$p/ 2>/dev/null); fi; echo \"LIVE:$out2\"; break; fi; "
    "done; "
    "echo '===STUDIO_JOBS==='; "
    "curl -sS -m 2 http://127.0.0.1:7870/api/jobs 2>/dev/null | python3 -c 'import sys,json; d=json.load(sys.stdin); print(json.dumps(d[:6]))' 2>/dev/null || true; "
    "echo '===COMFY_INSTANCES==='; "
    f"python3 -c 'import base64; exec(base64.b64decode(\"{COMFY_PROBE_B64}\"))' 2>/dev/null || true; "
    "echo '===CX7==='; "
    "for d in /sys/class/net/enp1s0f* /sys/class/net/enP2p1s0f*; do "
    "[ -d \"$d\" ] || continue; "
    "i=$(basename \"$d\"); "
    "os=$(cat \"$d/operstate\" 2>/dev/null || echo unknown); "
    "spd=$(cat \"$d/speed\" 2>/dev/null || echo -1); "
    "rx=$(cat \"$d/statistics/rx_bytes\" 2>/dev/null || echo 0); "
    "tx=$(cat \"$d/statistics/tx_bytes\" 2>/dev/null || echo 0); "
    "ip4=$(ip -4 -o addr show dev \"$i\" 2>/dev/null | awk '{print $4}' | cut -d/ -f1 | head -n1); "
    "echo \"$i $os $spd $rx $tx ${ip4:--}\"; "
    "done; "
    "for ib in /sys/class/infiniband/roce*/ports/1; do "
    "[ -d \"$ib/counters\" ] || continue; "
    "st=$(cat \"$ib/state\" 2>/dev/null || echo ''); "
    "case \"$st\" in *ACTIVE*) ;; *) continue ;; esac; "
    "dev=$(dirname \"$(dirname \"$ib\")\"); "
    "guid=$(cat \"$dev/sys_image_guid\" 2>/dev/null || basename \"$dev\"); "
    "irx=$(cat \"$ib/counters/port_rcv_data\" 2>/dev/null || echo 0); "
    "itx=$(cat \"$ib/counters/port_xmit_data\" 2>/dev/null || echo 0); "
    "echo \"IB $guid $irx $itx\"; "
    "done; "
    "echo '===FITQ_PROC==='; "
    f"python3 -c 'import base64; exec(base64.b64decode(\"{FITQ_PROC_B64}\"))' 2>/dev/null || true; "
    "echo '===FITQ_WORK==='; "
    f"python3 -c 'import base64; exec(base64.b64decode(\"{FITQ_WORK_B64}\"))' 2>/dev/null || true"
)

SERVER_START_TS = time.time()
STATE_LOCK = threading.Lock()
LIVE_STATE: Dict[str, Dict[str, Any]] = {}
PREV_LLM_RAW: Dict[str, Dict[str, Any]] = {}
LLM_HISTORY: Dict[str, Deque[Dict[str, Any]]] = {
    n["id"]: collections.deque(maxlen=120) for n in NODES
}
NODE_PATH_STATE: Dict[str, Dict[str, Any]] = {}
NODE_CPU_PREV: Dict[str, Dict[str, Any]] = {}
NODE_CX7_PREV: Dict[str, Dict[str, Any]] = {}
NODE_IB_PREV: Dict[str, Dict[str, Any]] = {}
LAST_POLL_TS: float = 0.0
LAST_POLL_DURATION_MS: int = 0
POLL_IN_PROGRESS = False

# Pre-serialized response caches
OVERVIEW_CACHE: Dict[str, Any] = {"raw": b"", "gz": b"", "etag": ""}
METRICS_CACHE: Dict[float, Dict[str, Any]] = {}
STATIC_CACHE: Dict[str, Any] = {"sig": None, "raw": b"", "gz": b"", "etag": ""}

# --- VPS + ASUS router probe state ---
VPS_LIVE: Dict[str, Any] = {}
ROUTER_LIVE: Dict[str, Any] = {}
VPS_PREV_RAW: Dict[str, Any] = {}
VPS_LAST_POLL_TS: float = 0.0
VPS_LAST_DURATION_MS: int = 0
VPS_POLL_IN_PROGRESS = False
VPS_METRICS_CACHE: Dict[float, Dict[str, Any]] = {}

# --- FITQ 2.0 in-memory state & 72h 1-min ring buffer (zero DB writes) ---
FITQ_PROC_BY_NODE: Dict[str, Dict[str, Any]] = {}
FITQ_WORK_RAW: Dict[str, Any] = {}
FITQ_HISTORY: Deque[Dict[str, Any]] = collections.deque(maxlen=4320)  # 72h @ 60s
FITQ_LAST_UPDATE_TS: float = 0.0
FITQ_CACHE: Dict[str, Any] = {"ts": 0.0, "raw": b"", "gz": b"", "etag": ""}

# --- Cluster mode switching (systemd user services + HyperFlare Orbit on the Sparks) ---
CLUSTER_MODE_HEAD_NODE = "sp2"    # Default for TensorFold/Qwen4: Spark Node 2 (rank 0 / API host)
CLUSTER_MODE_WORKER_NODE = "sp1"  # Default for TensorFold: Spark Node 1 (rank 1 + vision sidecar)
HF_CFG: Dict[str, Any] = CFG.get("hyperflare") if isinstance(CFG.get("hyperflare"), dict) else {}
HYPERFLARE_CLUSTER = str(HF_CFG.get("cluster", "sparks"))
HYPERFLARE_GROUP_NAME = str(HF_CFG.get("group_name", "dsv41-hyperflare"))
HYPERFLARE_CORE_ROOT = str(HF_CFG.get("core_root", "$HOME/.cache/flare/cores/models"))
HYPERFLARE_DEPLOYMENT = str(HF_CFG.get("deployment", "gb10-tp2-cluster"))
HYPERFLARE_PORT = int(HF_CFG.get("port", 8000))
HYPERFLARE_SERVED_MODEL = str(HF_CFG.get("served_model_name", "DeepSeek-V4.1-Flash-1214"))
HYPERFLARE_KV_LIMIT = str(HF_CFG.get("kv_cache_limit", "2097152"))
HYPERFLARE_MEM_LIMIT = str(HF_CFG.get("memory_limit", "-6GiB"))
HYPERFLARE_MAX_CONC = int(HF_CFG.get("max_concurrency", 6))
HYPERFLARE_MTP_DRAFTS = int(HF_CFG.get("mtp_draft_tokens", 7))
HYPERFLARE_EMBED_STORAGE = str(HF_CFG.get("embedding_table_storage", "disk"))
HYPERFLARE_TRANSFER_STREAMS = int(HF_CFG.get("transfer_streams", 8))
HYPERFLARE_FWD_UNIT = str(HF_CFG.get("lan_fwd_unit", "hyperflare-lan-fwd.service"))
CLUSTER_MODES: Dict[str, Dict[str, Any]] = {
    "dsv41-tf": {
        "label": "Two Sparks · TensorFold DeepSeek V4.1",
        "head_node": "sp2",
        "worker_node": "sp1",
        "head": "dsv41-tf-rank0.service",
        "worker": "dsv41-tf-rank1.service",
    },
    "qwen4": {
        "label": "One Spark · Qwen4 35B",
        "head_node": "sp2",
        "worker_node": "sp1",
        "head": "qwen4-35b-fp8.service",
        "worker": "",
    },
    "dsv41-hf": {
        "label": "Two Sparks · HyperFlare DeepSeek V4.1",
        "head_node": "sp1",
        "worker_node": "sp2",
        "head": "",
        "worker": "",
        "engine": "hyperflare",
    },
}
CLUSTER_MODE_STOP_UNITS: Dict[str, List[str]] = {
    "sp1": ["dsv41-tf-rank1.service", "dsv41-surgical-v3-rank1.service"],
    "sp2": [
        "dsv41-tf-rank0.service",
        "dsv41-surgical-v3-rank0.service",
        "qwen4-35b-fp8.service",
        HYPERFLARE_FWD_UNIT,
    ],
}
CLUSTER_MODE_ACTIVE_UNITS: Dict[str, List[str]] = {
    "sp1": ["dsv41-tf-rank1.service", "dsv41-surgical-v3-rank1.service", "flare-agent.service"],
    "sp2": [
        "dsv41-tf-rank0.service",
        "dsv41-surgical-v3-rank0.service",
        "qwen4-35b-fp8.service",
        "flare-agent.service",
        HYPERFLARE_FWD_UNIT,
    ],
}
MODE_SWITCH: Dict[str, Any] = {
    "running": False, "done": True, "mode": None, "started_ts": 0.0,
    "steps": [], "error": None, "result": None,
}
ABLIT_UNITS: Dict[str, str] = {
    "sp1": "dsv41-tf-rank1.service",
    "sp2": "dsv41-tf-rank0.service",
}
ABLIT_SWITCH: Dict[str, Any] = {
    "running": False, "done": True, "enabled": None, "started_ts": 0.0,
    "steps": [], "error": None, "result": None,
}
MODE_LOCK = threading.Lock()
DB_WRITE_LOCK = threading.Lock()


def get_db() -> sqlite3.Connection:
    os.makedirs(DATA_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_db() -> None:
    conn = get_db()
    with conn:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS samples (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                node_id TEXT NOT NULL,
                online INTEGER NOT NULL,
                gpu_temp REAL,
                gpu_util REAL,
                gpu_power REAL,
                gpu_clock REAL,
                gpu_mem_mib REAL,
                cpu_temp REAL,
                cpu_pct REAL,
                load_1m REAL,
                mem_total_mib REAL,
                mem_used_mib REAL,
                mem_avail_mib REAL,
                swap_used_mib REAL,
                disk_used_pct REAL,
                cx7_rx_bps REAL,
                cx7_tx_bps REAL,
                cx7_rx_bytes REAL,
                cx7_tx_bytes REAL
            );
            CREATE INDEX IF NOT EXISTS idx_samples_node_ts ON samples(node_id, ts);

            CREATE TABLE IF NOT EXISTS sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                fingerprint TEXT,
                node_id TEXT NOT NULL,
                category TEXT NOT NULL DEFAULT 'other',
                title TEXT NOT NULL,
                engine TEXT DEFAULT '',
                detail TEXT DEFAULT '',
                started_at INTEGER NOT NULL,
                last_seen_at INTEGER NOT NULL,
                ended_at INTEGER,
                status TEXT NOT NULL DEFAULT 'running',
                peak_gpu_mem_mib REAL DEFAULT 0,
                peak_ram_mib REAL DEFAULT 0,
                peak_gpu_temp REAL DEFAULT 0,
                tags TEXT DEFAULT '',
                notes TEXT DEFAULT '',
                source TEXT NOT NULL DEFAULT 'auto'
            );
            CREATE INDEX IF NOT EXISTS idx_sessions_status ON sessions(status, node_id);
            CREATE INDEX IF NOT EXISTS idx_sessions_started ON sessions(started_at DESC);

            CREATE TABLE IF NOT EXISTS schedules (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                node_id TEXT NOT NULL DEFAULT 'any',
                category TEXT NOT NULL DEFAULT 'llm',
                scheduled_start TEXT NOT NULL,
                estimated_hours REAL DEFAULT 2.0,
                est_mem_gb REAL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'planned',
                notes TEXT DEFAULT '',
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_schedules_start ON schedules(scheduled_start ASC);

            CREATE TABLE IF NOT EXISTS vps_samples (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                online INTEGER NOT NULL,
                cpu_pct REAL,
                load_1m REAL,
                mem_used_kb REAL,
                mem_total_kb REAL,
                mem_avail_kb REAL,
                swap_used_kb REAL,
                swap_total_kb REAL,
                disk_used_b REAL,
                disk_size_b REAL,
                disk_used_pct REAL,
                disk_read_bps REAL,
                disk_write_bps REAL,
                net_rx_bps REAL,
                net_tx_bps REAL,
                net_rx_bytes REAL,
                net_tx_bytes REAL,
                xray_running INTEGER,
                xray_restarts INTEGER,
                xray_conns INTEGER,
                xray_conns_v6 INTEGER,
                xray_cpu_pct REAL,
                xray_rss_kb REAL,
                xray_uptime_s REAL,
                xray_dns_errs INTEGER,
                router_online INTEGER,
                router_uptime_s REAL,
                router_load_1m REAL,
                router_mem_used_kb REAL,
                router_mem_total_kb REAL,
                ping4_ms REAL,
                ping6_ms REAL,
                fancyss_enabled INTEGER,
                fancyss_node_id TEXT,
                fancyss_node_name TEXT,
                fancyss_failover INTEGER,
                fancyss_backup_id TEXT,
                fancyss_backup_name TEXT,
                fancyss_health_age_s REAL,
                health_foreign4_ok INTEGER,
                health_foreign4_ms REAL,
                health_foreign6_ok INTEGER,
                health_foreign6_ms REAL,
                health_china_ok INTEGER,
                health_china_ms REAL,
                ssh_events_1h INTEGER,
                ssh_events_24h INTEGER,
                ssh_ips_1h INTEGER,
                ssh_ips_24h INTEGER,
                ssh_users_24h INTEGER,
                f2b_active INTEGER,
                f2b_currently_failed INTEGER,
                f2b_total_failed INTEGER,
                f2b_currently_banned INTEGER,
                f2b_total_banned INTEGER
            );
            CREATE INDEX IF NOT EXISTS idx_vps_samples_ts ON vps_samples(ts);
            """
        )
        # Migration for databases created before the SSH scanner / Fail2ban columns existed
        cols = {row["name"] for row in conn.execute("PRAGMA table_info(vps_samples)").fetchall()}
        for col_name, col_decl in (
            ("ssh_events_1h", "INTEGER"),
            ("ssh_events_24h", "INTEGER"),
            ("ssh_ips_1h", "INTEGER"),
            ("ssh_ips_24h", "INTEGER"),
            ("ssh_users_24h", "INTEGER"),
            ("f2b_active", "INTEGER"),
            ("f2b_currently_failed", "INTEGER"),
            ("f2b_total_failed", "INTEGER"),
            ("f2b_currently_banned", "INTEGER"),
            ("f2b_total_banned", "INTEGER"),
        ):
            if col_name not in cols:
                conn.execute(f"ALTER TABLE vps_samples ADD COLUMN {col_name} {col_decl}")
        # Migration for databases created before Spark CPU usage sampling existed
        sample_cols = {row["name"] for row in conn.execute("PRAGMA table_info(samples)").fetchall()}
        for col_name, col_decl in (
            ("cpu_pct", "REAL"),
            ("cx7_rx_bps", "REAL"),
            ("cx7_tx_bps", "REAL"),
            ("cx7_rx_bytes", "REAL"),
            ("cx7_tx_bytes", "REAL"),
            ("llm_decode_tok_s", "REAL"),
            ("llm_prefill_tok_s", "REAL"),
            ("llm_ttft_ms", "REAL"),
            ("llm_tpot_ms", "REAL"),
            ("llm_kv_pct", "REAL"),
            ("llm_kv_cached_pct", "REAL"),
            ("llm_running", "INTEGER"),
        ):
            if col_name not in sample_cols:
                conn.execute(f"ALTER TABLE samples ADD COLUMN {col_name} {col_decl}")
    conn.close()


def safe_float(val: str) -> Optional[float]:
    val = (val or "").strip()
    if not val or val.upper() in ("N/A", "[N/A]", "NONE", "-"):
        return None
    try:
        return float(val)
    except ValueError:
        return None


def parse_proc_stat_cpu(line: str) -> List[int]:
    """Parse the aggregate 'cpu' line from /proc/stat into tick counters."""
    parts = (line or "").split()
    if not parts or parts[0] != "cpu":
        return []
    ticks: List[int] = []
    for raw in parts[1:]:
        try:
            ticks.append(int(float(raw)))
        except ValueError:
            return []
    return ticks if len(ticks) >= 5 else []


def parse_sections(raw: str) -> Dict[str, List[str]]:
    sections: Dict[str, List[str]] = {}
    current = None
    for line in raw.splitlines():
        if line.startswith("===") and line.endswith("==="):
            current = line.strip("=")
            sections[current] = []
        elif current is not None:
            sections[current].append(line)
    return sections


def shorten_text(text: str, limit: int = 120) -> str:
    text = re.sub(r"\s+", " ", (text or "").strip())
    if len(text) <= limit:
        return text
    return text[: limit - 1] + "…"


def extract_flag_value(cmd: str, flag: str) -> Optional[str]:
    m = re.search(r"(?:^|\s)" + re.escape(flag) + r"(?:=|\s+)([^\s]+)", cmd)
    return m.group(1).strip("'\"") if m else None


def parse_flare_metrics(
    node_id: str,
    lines: List[str],
    now_ts: float,
    workload_meta: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    port = ""
    raw_vals: Dict[str, float] = {}
    spec_depths_raw: Dict[int, Dict[str, float]] = {}
    finish_reasons: Dict[str, int] = {}
    clamped_sampling: Dict[str, int] = {}
    models_payload: Optional[Dict[str, Any]] = None

    for line in lines:
        line = line.strip()
        if not line:
            continue
        if line.startswith("ENGINE:"):
            continue
        if line.startswith("PORT:"):
            port = line.split(":", 1)[1].strip()
            continue
        if line.startswith("MODELS:"):
            blob = line[7:].strip()
            if blob.startswith("{"):
                try:
                    models_payload = json.loads(blob)
                except Exception:
                    models_payload = None
            continue
        m = re.match(r"^flare_([a-zA-Z0-9_]+)(?:\{([^}]*)\})?\s+([0-9eE.+\-]+)$", line)
        if not m:
            continue
        metric, labels, val_s = m.group(1), m.group(2) or "", m.group(3)
        val = safe_float(val_s)
        if val is None:
            continue

        if metric == "speculative_drafts_total":
            md = re.search(r'depth="(\d+)"', labels)
            mo = re.search(r'outcome="([^"]+)"', labels)
            if md and mo:
                d_idx = int(md.group(1))
                entry = spec_depths_raw.setdefault(d_idx, {"offered": 0.0, "accepted": 0.0})
                if mo.group(1) in ("offered", "accepted"):
                    entry[mo.group(1)] += val
            continue
        if metric == "requests_finished_total":
            mr = re.search(r'finish_reason="([^"]+)"', labels)
            if mr and val > 0:
                finish_reasons[mr.group(1)] = finish_reasons.get(mr.group(1), 0) + int(round(val))
            continue
        if metric == "sampling_parameter_clamped_total":
            mp = re.search(r'parameter="([^"]+)"', labels)
            if mp and val > 0:
                clamped_sampling[mp.group(1)] = clamped_sampling.get(mp.group(1), 0) + int(round(val))
            continue
        raw_vals[metric] = raw_vals.get(metric, 0.0) + val

    if not raw_vals:
        return None

    wmeta = workload_meta or {}
    model_info: Dict[str, Any] = {}
    if isinstance(models_payload, dict):
        data_list = models_payload.get("data")
        if isinstance(data_list, list) and data_list and isinstance(data_list[0], dict):
            model_info = data_list[0]
    flare_meta = model_info.get("flare") if isinstance(model_info.get("flare"), dict) else {}
    arch_meta = model_info.get("architecture") if isinstance(model_info.get("architecture"), dict) else {}

    model_alias = str(model_info.get("id") or wmeta.get("served_model") or "HyperFlare")
    model_root = str(model_info.get("root") or wmeta.get("core") or "")
    max_model_len = int(model_info.get("max_model_len") or 0) or None
    prefill_chunk_size = int(flare_meta.get("prefill_chunk_size") or 0) or None
    modality = str(arch_meta.get("modality") or "")

    prev = PREV_LLM_RAW.get(node_id)
    same_engine = bool(prev and prev.get("engine") == "hyperflare")
    dt = (now_ts - prev["ts"]) if (same_engine and now_ts > prev["ts"]) else 0.0

    def delta(key: str) -> float:
        if not same_engine:
            return 0.0
        cur = raw_vals.get(key, 0.0)
        old = prev["vals"].get(key, 0.0)
        return max(0.0, cur - old) if cur >= old else 0.0

    def avg_ms(sum_key: str, cnt_key: str) -> Tuple[Optional[float], str]:
        ds = delta(sum_key)
        dc = delta(cnt_key)
        if dc > 0:
            return round((ds / dc) * 1000.0, 1), "live"
        tot_c = raw_vals.get(cnt_key, 0.0)
        if tot_c > 0:
            return round((raw_vals.get(sum_key, 0.0) / tot_c) * 1000.0, 1), "session"
        return None, "none"

    decode_tok_s = round(delta("generated_tokens_total") / dt, 1) if dt >= 1.0 else 0.0
    decode_1m_tok_s = round(raw_vals.get("generated_tokens_last_minute", 0.0) / 60.0, 1)
    prefill_tok_s = round(delta("prompt_tokens_total") / dt, 1) if dt >= 1.0 else 0.0
    prefill_new_kv_tok_s = round(delta("prefill_tokens_total") / dt, 1) if dt >= 1.0 else 0.0

    d_pf_tok = delta("request_prefill_computed_tokens_sum")
    d_pf_sec = delta("request_prefill_seconds_sum")
    if d_pf_sec > 0.05 and d_pf_tok > 0:
        prefill_avg_tok_s: Optional[float] = round(d_pf_tok / d_pf_sec, 1)
    elif raw_vals.get("request_prefill_seconds_sum", 0.0) > 0.05:
        prefill_avg_tok_s = round(
            raw_vals.get("request_prefill_computed_tokens_sum", 0.0) / raw_vals["request_prefill_seconds_sum"], 1
        )
    else:
        prefill_avg_tok_s = None

    ttft_ms, ttft_scope = avg_ms("time_to_first_token_seconds_sum", "time_to_first_token_seconds_count")
    ttfr_ms, _ = avg_ms("time_to_first_response_seconds_sum", "time_to_first_response_seconds_count")
    tpot_ms, tpot_scope = avg_ms("time_per_output_token_seconds_sum", "time_per_output_token_seconds_count")
    itl_ms, _ = avg_ms("inter_token_latency_seconds_sum", "inter_token_latency_seconds_count")
    queue_ms, _ = avg_ms("request_queue_seconds_sum", "request_queue_seconds_count")
    e2e_avg_ms, _ = avg_ms("request_e2e_seconds_sum", "request_e2e_seconds_count")

    decode_per_req_tok_s = round(1000.0 / tpot_ms, 1) if (tpot_ms is not None and tpot_ms > 0.1) else None

    d_spec_ns = delta("speculative_gpu_nanoseconds_total")
    d_spec_emit = delta("speculative_emitted_tokens_total")
    if d_spec_ns > 1e7 and d_spec_emit > 0:
        decode_gpu_tok_s: Optional[float] = round(d_spec_emit / (d_spec_ns / 1e9), 1)
    elif raw_vals.get("speculative_gpu_nanoseconds_total", 0.0) > 1e7:
        decode_gpu_tok_s = round(
            raw_vals.get("speculative_emitted_tokens_total", 0.0) / (raw_vals["speculative_gpu_nanoseconds_total"] / 1e9),
            1,
        )
    else:
        decode_gpu_tok_s = None

    # KV cache breakdown
    kv_page_tokens = int(raw_vals.get("kv_page_tokens", 128) or 128)
    kv_total_pages = int(raw_vals.get("total_kv_pages", 0))
    kv_device_pages = int(raw_vals.get("device_kv_pages", 0))
    kv_host_pages = int(raw_vals.get("host_kv_pages", 0))
    kv_pool_tokens = int(raw_vals.get("total_kv_tokens", 0)) or (kv_total_pages * kv_page_tokens)
    kv_free_tokens = int(raw_vals.get("free_kv_tokens", 0))
    kv_cached_tokens = int(raw_vals.get("cached_kv_tokens", 0))
    kv_req_tokens = int(raw_vals.get("request_kv_tokens", 0))
    kv_res_pages = int(raw_vals.get("reserved_kv_pages", 0))
    kv_used_tokens = kv_req_tokens + kv_res_pages * kv_page_tokens
    kv_backing_pages = int(raw_vals.get("snapshot_backing_pages", 0))
    kv_backing_tokens = kv_backing_pages * kv_page_tokens

    kv_cache_pct = round(raw_vals.get("kv_cache_usage_ratio", 0.0) * 100.0, 1)
    kv_cached_pct = round((kv_cached_tokens / kv_pool_tokens) * 100.0, 1) if kv_pool_tokens > 0 else 0.0
    kv_backing_pct = round((kv_backing_tokens / kv_pool_tokens) * 100.0, 1) if kv_pool_tokens > 0 else 0.0

    # Prefix cache hit rates (token reuse + request lookup hit rate)
    p_tot = raw_vals.get("prompt_tokens_total", 0.0)
    p_cached = raw_vals.get("prompt_tokens_cached_total", 0.0)
    cache_hit_total = round((p_cached / p_tot) * 100.0, 1) if p_tot > 0 else None
    dp_tot = delta("prompt_tokens_total")
    dp_cached = delta("prompt_tokens_cached_total")
    cache_hit_live = round((dp_cached / dp_tot) * 100.0, 1) if dp_tot > 0 else cache_hit_total

    c_lookups = raw_vals.get("cache_lookups_total", 0.0)
    c_hits = raw_vals.get("cache_hits_total", 0.0)
    cache_req_hit_pct = round((c_hits / c_lookups) * 100.0, 1) if c_lookups > 0 else None

    # Speculative decoding / MTP
    spec_draft_depth = int(raw_vals.get("speculative_draft_tokens", 0) or wmeta.get("mtp") or 0)
    d_ver_toks = delta("verification_draft_tokens_total")
    d_acc_toks = delta("accepted_draft_tokens_total")
    d_draft_rounds = delta("draft_request_rounds_total")
    tot_ver_toks = raw_vals.get("verification_draft_tokens_total", 0.0)
    tot_acc_toks = raw_vals.get("accepted_draft_tokens_total", 0.0)
    tot_draft_rounds = raw_vals.get("draft_request_rounds_total", 0.0)

    spec_accept_total_pct = round((tot_acc_toks / tot_ver_toks) * 100.0, 1) if tot_ver_toks > 0 else None
    if d_ver_toks > 0:
        spec_accept_pct = round((d_acc_toks / d_ver_toks) * 100.0, 1)
    else:
        spec_accept_pct = spec_accept_total_pct

    if d_draft_rounds > 0:
        spec_tok_per_draft = round(d_acc_toks / d_draft_rounds, 2)
    elif tot_draft_rounds > 0:
        spec_tok_per_draft = round(tot_acc_toks / tot_draft_rounds, 2)
    else:
        spec_tok_per_draft = None

    spec_depths: List[Dict[str, Any]] = []
    for d_idx in sorted(spec_depths_raw):
        off = spec_depths_raw[d_idx]["offered"]
        acc = spec_depths_raw[d_idx]["accepted"]
        pct = round((acc / off) * 100.0, 1) if off > 0 else 0.0
        spec_depths.append(
            {"depth": d_idx, "offered": int(round(off)), "accepted": int(round(acc)), "pct": pct}
        )

    # NVMe Engram (disk-backed embedding table)
    engram_out: Optional[Dict[str, Any]] = None
    eng_gathers = raw_vals.get("engram_gathers_total", 0.0)
    eng_cap_rows = raw_vals.get("engram_row_cache_capacity_rows", 0.0)
    if eng_gathers > 0 or eng_cap_rows > 0:
        eng_hits = raw_vals.get("engram_row_cache_hits_total", 0.0)
        eng_misses = raw_vals.get("engram_row_cache_misses_total", 0.0)
        eng_tot = eng_hits + eng_misses
        eng_hit_pct = round((eng_hits / eng_tot) * 100.0, 1) if eng_tot > 0 else None
        d_eh = delta("engram_row_cache_hits_total")
        d_em = delta("engram_row_cache_misses_total")
        eng_hit_live = round((d_eh / (d_eh + d_em)) * 100.0, 1) if (d_eh + d_em) > 0 else eng_hit_pct
        eng_res_rows = raw_vals.get("engram_row_cache_resident_rows", 0.0)
        eng_res_pct = round((eng_res_rows / eng_cap_rows) * 100.0, 1) if eng_cap_rows > 0 else 0.0
        eng_gather_ns = raw_vals.get("engram_gather_nanoseconds_total", 0.0)
        eng_avg_gather_ms = round((eng_gather_ns / eng_gathers) / 1e6, 2) if eng_gathers > 0 else None
        rep_gpu_ns = raw_vals.get("replay_gpu_nanoseconds_total", 0.0)
        rep_wait_ns = raw_vals.get("replay_readiness_wait_nanoseconds_total", 0.0)
        gpu_wait_pct = round((rep_wait_ns / rep_gpu_ns) * 100.0, 2) if rep_gpu_ns > 0 else None
        engram_out = {
            "hit_pct": eng_hit_pct,
            "hit_live_pct": eng_hit_live,
            "resident_rows": int(round(eng_res_rows)),
            "capacity_rows": int(round(eng_cap_rows)),
            "resident_pct": eng_res_pct,
            "cache_bytes": int(round(raw_vals.get("engram_row_cache_bytes", 0.0))),
            "disk_reads": int(round(raw_vals.get("engram_disk_reads_total", 0.0))),
            "disk_bytes": int(round(raw_vals.get("engram_disk_bytes_total", 0.0))),
            "prefetch_rows": int(round(raw_vals.get("engram_prefetch_rows_loaded_total", 0.0))),
            "prefetch_errors": int(round(raw_vals.get("engram_prefetch_errors_total", 0.0))),
            "evictions": int(round(raw_vals.get("engram_row_cache_evictions_total", 0.0))),
            "avg_gather_ms": eng_avg_gather_ms,
            "gpu_wait_pct": gpu_wait_pct,
        }

    running = int(round(raw_vals.get("active_requests", 0.0)))
    free_slots = int(round(raw_vals.get("free_request_slots", 0.0)))
    retiring_slots = int(round(raw_vals.get("retiring_request_slots", 0.0)))
    max_concurrency = (
        int(flare_meta.get("max_concurrency") or 0)
        or (running + free_slots + retiring_slots)
        or int(wmeta.get("max_concurrency") or 0)
    )
    sleeping = int(round(raw_vals.get("sleeping", 0.0)))

    PREV_LLM_RAW[node_id] = {"ts": now_ts, "vals": raw_vals, "engine": "hyperflare"}

    out: Dict[str, Any] = {
        "engine": "HyperFlare",
        "port": port,
        "model_alias": model_alias,
        "model_root": model_root,
        "max_model_len": max_model_len,
        "prefill_chunk_size": prefill_chunk_size,
        "modality": modality,
        "tp_size": wmeta.get("tp"),
        "deployment": wmeta.get("deployment") or "",
        "uptime_s": int(round(raw_vals.get("uptime_seconds", 0.0))),
        "running": running,
        "waiting": int(round(raw_vals.get("pending_requests", 0.0))),
        "max_concurrency": max_concurrency,
        "free_slots": free_slots,
        "retiring_slots": retiring_slots,
        "http_inflight": int(round(raw_vals.get("http_inflight_requests", 0.0))),
        "http_capacity": int(round(raw_vals.get("http_request_capacity", 0.0))),
        "frontend_workers": int(round(raw_vals.get("frontend_active_workers", 0.0))),
        "frontend_capacity": int(round(raw_vals.get("frontend_worker_capacity", 0.0))),
        "kv_cache_pct": kv_cache_pct,
        "kv_cache_used_tokens": kv_used_tokens,
        "kv_cache_pool_tokens": kv_pool_tokens or None,
        "kv_cache_context_tokens": max_model_len,
        "kv_cache_max_stream_pct": None,
        "kv_cache_free_tokens": kv_free_tokens,
        "kv_cache_cached_tokens": kv_cached_tokens,
        "kv_cache_cached_pct": kv_cached_pct,
        "kv_cache_backing_tokens": kv_backing_tokens,
        "kv_cache_backing_pct": kv_backing_pct,
        "kv_page_tokens": kv_page_tokens,
        "kv_total_pages": kv_total_pages,
        "kv_device_pages": kv_device_pages,
        "kv_host_pages": kv_host_pages,
        "kv_cached_checkpoints": int(round(raw_vals.get("cached_checkpoints", 0.0))),
        "kv_snapshot_capacity": int(round(raw_vals.get("snapshot_capacity", 0.0))),
        "kv_snapshot_publications": int(round(raw_vals.get("snapshot_publications_total", 0.0))),
        "kv_snapshot_evictions": int(round(raw_vals.get("snapshot_evictions_total", 0.0))),
        "kv_cached_pages_pinned": int(round(raw_vals.get("cached_kv_pages_pinned", 0.0))),
        "decode_tok_s": decode_tok_s,
        "decode_1m_tok_s": decode_1m_tok_s,
        "decode_per_req_tok_s": decode_per_req_tok_s,
        "decode_gpu_tok_s": decode_gpu_tok_s,
        "prefill_tok_s": prefill_tok_s,
        "prefill_new_kv_tok_s": prefill_new_kv_tok_s,
        "prefill_avg_tok_s": prefill_avg_tok_s,
        "cache_hit_live_pct": cache_hit_live,
        "cache_hit_total_pct": cache_hit_total,
        "cache_req_hit_pct": cache_req_hit_pct,
        "cache_req_hits": int(round(c_hits)),
        "cache_req_lookups": int(round(c_lookups)),
        "cached_prompt_tokens": int(round(p_cached)),
        "ttft_ms": ttft_ms,
        "ttft_scope": ttft_scope,
        "ttfr_ms": ttfr_ms,
        "tpot_ms": tpot_ms,
        "tpot_scope": tpot_scope,
        "itl_ms": itl_ms,
        "queue_ms": queue_ms,
        "e2e_avg_ms": e2e_avg_ms,
        "spec_draft_depth": spec_draft_depth,
        "spec_accept_pct": spec_accept_pct,
        "spec_accept_total_pct": spec_accept_total_pct,
        "spec_tok_per_draft": spec_tok_per_draft,
        "spec_rounds": int(round(tot_draft_rounds)),
        "spec_depths": spec_depths,
        "engram": engram_out,
        "total_requests": int(round(raw_vals.get("requests_completed_total", 0.0))),
        "admitted_requests": int(round(raw_vals.get("requests_admitted_total", 0.0))),
        "total_prompt_tokens": int(round(p_tot)),
        "total_prefill_tokens": int(round(raw_vals.get("prefill_tokens_total", 0.0))),
        "total_gen_tokens": int(round(raw_vals.get("generated_tokens_total", 0.0))),
        "finish_reasons": finish_reasons,
        "clamped_sampling": clamped_sampling,
        "vision_images": int(round(raw_vals.get("input_decoded_images_total", 0.0))),
        "device_mem_gib": 0.0,
        "device_mem_peak_gib": 0.0,
        "pinned_mem_gib": 0.0,
        "lanes": max_concurrency,
        "parked": sleeping,
        "sleeping": bool(sleeping),
        "parked_requests": int(round(raw_vals.get("parked_requests", 0.0))),
        "swapped_requests": int(round(raw_vals.get("swapped_requests", 0.0))),
        "waiting_prompt_tokens": 0,
        "preemptions": int(round(raw_vals.get("preemptions_total", 0.0))),
        "requeued": 0,
        "background_yields": 0,
        "restore_fallbacks": 0,
        "lost_cache_tokens": 0,
        "refusals": int(round(raw_vals.get("admission_rejections_total", 0.0))),
        "failures": int(round(raw_vals.get("requests_failed_total", 0.0))),
        "disconnections": int(round(raw_vals.get("requests_cancelled_total", 0.0))),
        "reasoning_budget_cuts": int(round(raw_vals.get("reasoning_budget_cuts_total", 0.0))),
    }

    LLM_HISTORY[node_id].append(
        {
            "ts": int(now_ts),
            "decode_tok_s": decode_tok_s,
            "prefill_tok_s": prefill_tok_s,
            "kv_cache_pct": kv_cache_pct,
            "kv_cached_pct": kv_cached_pct,
            "ttft_ms": ttft_ms,
            "tpot_ms": tpot_ms,
            "running": running,
        }
    )
    out["history"] = list(LLM_HISTORY[node_id])
    return out


def parse_vllm_metrics(
    node_id: str,
    lines: List[str],
    now_ts: float,
    kv_cfg: Optional[Dict[str, Any]] = None,
    workload_meta: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    if not lines:
        return None
    if any(l.strip() == "ENGINE:hyperflare" or l.strip().startswith("flare_") for l in lines):
        return parse_flare_metrics(node_id, lines, now_ts, workload_meta=workload_meta)
    port = ""
    raw_vals: Dict[str, float] = {}
    kv_stream_vals: List[float] = []
    model_name = ""
    engine_label = "vLLM"
    live_status: Optional[Dict[str, Any]] = None
    for line in lines:
        line = line.strip()
        if not line:
            continue
        if line.startswith("PORT:"):
            port = line.split(":", 1)[1].strip()
            continue
        if line.startswith("LIVE:"):
            blob = line[5:].strip()
            if blob.startswith("{"):
                try:
                    live_status = json.loads(blob)
                except Exception:
                    live_status = None
            continue
        m = re.match(r"^(vllm|tensorfold):([a-zA-Z0-9_]+)(?:\{([^}]*)\})?\s+([0-9eE.+\-]+)$", line)
        if not m:
            continue
        prefix, metric, labels, val_s = m.group(1), m.group(2), m.group(3) or "", m.group(4)
        if prefix == "tensorfold":
            engine_label = "TensorFold"
        val = safe_float(val_s)
        if val is None:
            continue
        if not model_name:
            mm = re.search(r'(?:model_name|model)="([^"]+)"', labels)
            if mm:
                model_name = mm.group(1)
        # TensorFold exposes one kv_cache_usage_perc series per live stream. Each
        # series is stream tokens / stream context window, so summing the series
        # is wrong: it can exceed 100% even while the shared KV pool has room.
        if metric == "kv_cache_usage_perc":
            kv_stream_vals.append(val)
            continue
        # scheduler_tokens_total: keep per-mode buckets (prefill_compute / prefill_cache / decode)
        if metric == "scheduler_tokens_total":
            mm2 = re.search(r'mode="([^"]+)"', labels)
            key = "sched_mode_" + (mm2.group(1) if mm2 else "all")
            raw_vals[key] = raw_vals.get(key, 0.0) + val
            continue
        raw_vals[metric] = raw_vals.get(metric, 0.0) + val

    if not raw_vals and not kv_stream_vals:
        return None

    kv_pool_tokens = int(kv_cfg.get("pool_tokens") or 0) if kv_cfg else 0
    kv_context_tokens = int(kv_cfg.get("context") or 0) if kv_cfg else 0
    kv_used_tokens: Optional[int] = None
    kv_max_stream_pct: Optional[float] = None
    if kv_stream_vals:
        kv_max_stream_pct = round(max(kv_stream_vals) * 100.0, 1)
        if kv_pool_tokens > 0 and kv_context_tokens > 0:
            # Convert per-stream ratios to actual occupancy of the shared KV pool.
            kv_used_tokens = int(round(sum(kv_stream_vals) * kv_context_tokens))
            kv_cache_pct = round((kv_used_tokens / kv_pool_tokens) * 100.0, 1)
        else:
            # Without pool/context config, report the fullest stream rather than
            # adding occupancy across independent context windows.
            kv_cache_pct = round(max(kv_stream_vals) * 100.0, 1)
    else:
        kv_cache_pct = 0.0

    prev = PREV_LLM_RAW.get(node_id)
    same_engine = bool(prev and prev.get("engine", engine_label.lower()) == engine_label.lower())
    dt = (now_ts - prev["ts"]) if (same_engine and now_ts > prev["ts"]) else 0.0

    def delta(key: str) -> float:
        if not same_engine:
            return 0.0
        cur = raw_vals.get(key, 0.0)
        old = prev["vals"].get(key, 0.0)
        return max(0.0, cur - old) if cur >= old else 0.0

    live_llm = (live_status or {}).get("live") or {}

    decode_tok_s = round(delta("generation_tokens_total") / dt, 1) if dt >= 1.0 else 0.0
    # Live decode work: tokens produced this window = finished counter growth + change in live-held tokens
    if dt >= 1.0 and prev and "generation_tokens_running" in raw_vals:
        g_cur = raw_vals.get("generation_tokens_running", 0.0)
        g_old = prev["vals"].get("generation_tokens_running", g_cur)
        work = delta("generation_tokens_total") + (g_cur - g_old)
        if work >= 0.0:
            decode_tok_s = round(work / dt, 1)
    live_decode = live_llm.get("decode_tokens_per_second")
    if isinstance(live_decode, (int, float)):
        decode_tok_s = round(float(live_decode), 1)  # engine's own live rate, as-work-happened

    prefill_tok_s = round(delta("prompt_tokens_total") / dt, 1) if dt >= 1.0 else 0.0
    live_prefill = live_llm.get("prefill_tokens_per_second")
    if isinstance(live_prefill, (int, float)):
        prefill_tok_s = round(float(live_prefill), 1)  # finished-request counters lag; engine reports live prefill

    # New-KV prefill work as it happens: scheduler tokens counted at prefill time, not at request finish
    d_new_kv = delta("sched_mode_prefill_compute")
    if d_new_kv <= 0.0:
        d_new_kv = delta("request_prefill_kv_computed_tokens_sum")
    if d_new_kv <= 0.0 and dt >= 1.0:
        d_new_kv = max(0.0, delta("prompt_tokens_total") - delta("prompt_tokens_cached_total"))
    prefill_new_kv_tok_s = round(d_new_kv / dt, 1) if dt >= 1.0 else 0.0

    q_total = raw_vals.get("prefix_cache_queries_total", 0.0)
    h_total = raw_vals.get("prefix_cache_hits_total", 0.0)
    cache_hit_total = round((h_total / q_total) * 100.0, 1) if q_total > 0 else None

    dq = delta("prefix_cache_queries_total")
    dh = delta("prefix_cache_hits_total")
    cache_hit_live = round((dh / dq) * 100.0, 1) if dq > 0 else cache_hit_total

    d_ttft_s = delta("time_to_first_token_seconds_sum")
    d_ttft_c = delta("time_to_first_token_seconds_count")
    if d_ttft_c > 0:
        ttft_ms = round((d_ttft_s / d_ttft_c) * 1000.0, 1)
    elif raw_vals.get("time_to_first_token_seconds_count", 0.0) > 0:
        ttft_ms = round((raw_vals.get("time_to_first_token_seconds_sum", 0.0) / raw_vals["time_to_first_token_seconds_count"]) * 1000.0, 1)
    else:
        ttft_ms = None

    # ITL: engine's own recommendation — decode seconds summed over generated tokens
    d_dec_s = delta("request_decode_seconds_sum")
    d_gen = delta("generation_tokens_total")
    if d_gen > 0:
        itl_ms = round((d_dec_s / d_gen) * 1000.0, 1)
    else:
        d_itl_s = delta("inter_token_latency_seconds_sum")
        d_itl_c = delta("inter_token_latency_seconds_count")
        if d_itl_c <= 0:
            d_itl_s = delta("request_time_per_output_token_seconds_sum")
            d_itl_c = delta("request_time_per_output_token_seconds_count")
        if d_itl_c > 0:
            itl_ms = round((d_itl_s / d_itl_c) * 1000.0, 1)
        elif raw_vals.get("inter_token_latency_seconds_count", 0.0) > 0:
            itl_ms = round((raw_vals.get("inter_token_latency_seconds_sum", 0.0) / raw_vals["inter_token_latency_seconds_count"]) * 1000.0, 1)
        elif raw_vals.get("request_time_per_output_token_seconds_count", 0.0) > 0:
            itl_ms = round((raw_vals.get("request_time_per_output_token_seconds_sum", 0.0) / raw_vals["request_time_per_output_token_seconds_count"]) * 1000.0, 1)
        else:
            itl_ms = None

    drafts = raw_vals.get("spec_decode_num_drafts_total", 0.0) or raw_vals.get("decode_rounds_total", 0.0)
    draft_toks = raw_vals.get("spec_decode_num_draft_tokens_total", 0.0)
    acc_toks = raw_vals.get("spec_decode_num_accepted_tokens_total", 0.0)
    spec_accept_pct = round((acc_toks / draft_toks) * 100.0, 1) if draft_toks > 0 else None
    spec_tok_per_draft = round(acc_toks / drafts, 2) if drafts > 0 else None

    # E2E latency per finished request (delta window, cumulative fallback)
    d_e2e_s = delta("request_latency_seconds_sum")
    d_e2e_c = delta("request_latency_seconds_count")
    if d_e2e_c > 0:
        e2e_avg_ms = round((d_e2e_s / d_e2e_c) * 1000.0, 1)
    elif raw_vals.get("request_latency_seconds_count", 0.0) > 0:
        e2e_avg_ms = round((raw_vals.get("request_latency_seconds_sum", 0.0) / raw_vals["request_latency_seconds_count"]) * 1000.0, 1)
    else:
        e2e_avg_ms = None

    GIB = 1024.0 ** 3
    PREV_LLM_RAW[node_id] = {"ts": now_ts, "vals": raw_vals, "engine": engine_label.lower()}

    out = {
        "engine": engine_label,
        "port": port,
        "model_alias": model_name,
        "running": int(raw_vals.get("num_requests_running", 0)),
        "waiting": int(live_llm.get("waiting", raw_vals.get("num_requests_waiting", 0))),
        "kv_cache_pct": kv_cache_pct,
        "kv_cache_used_tokens": kv_used_tokens,
        "kv_cache_pool_tokens": kv_pool_tokens or None,
        "kv_cache_context_tokens": kv_context_tokens or None,
        "kv_cache_max_stream_pct": kv_max_stream_pct,
        "decode_tok_s": decode_tok_s,
        "prefill_tok_s": prefill_tok_s,
        "prefill_new_kv_tok_s": prefill_new_kv_tok_s,
        "cache_hit_live_pct": cache_hit_live,
        "cache_hit_total_pct": cache_hit_total,
        "ttft_ms": ttft_ms,
        "itl_ms": itl_ms,
        "spec_accept_pct": spec_accept_pct,
        "spec_tok_per_draft": spec_tok_per_draft,
        "total_requests": int(raw_vals.get("e2e_request_latency_seconds_count", 0)),
        "total_prompt_tokens": int(raw_vals.get("prompt_tokens_total", 0)),
        "total_gen_tokens": int(raw_vals.get("generation_tokens_total", 0)),
        # memory / capacity
        "device_mem_gib": round(raw_vals.get("device_memory_bytes", 0.0) / GIB, 1),
        "device_mem_peak_gib": round(raw_vals.get("device_memory_peak_bytes", 0.0) / GIB, 1),
        "pinned_mem_gib": round(raw_vals.get("pinned_memory_bytes", 0.0) / GIB, 2),
        "lanes": int(raw_vals.get("lanes", 0)),
        "parked": int(raw_vals.get("engine_parked", 0)),
        "waiting_prompt_tokens": int(raw_vals.get("waiting_prompt_tokens", 0)),
        # engine health counters
        "preemptions": int(raw_vals.get("preemptions_total", 0)),
        "requeued": int(raw_vals.get("requests_requeued_total", 0)),
        "background_yields": int(raw_vals.get("background_yields_total", 0)),
        "restore_fallbacks": int(raw_vals.get("restore_fallbacks_total", 0)),
        "lost_cache_tokens": int(raw_vals.get("prompt_cache_lost_tokens_total", 0)),
        "refusals": int(raw_vals.get("request_refusals_total", 0)),
        "failures": int(raw_vals.get("request_failures_total", 0)),
        "disconnections": int(raw_vals.get("client_disconnections_total", 0)),
        "e2e_avg_ms": e2e_avg_ms,
    }

    LLM_HISTORY[node_id].append(
        {
            "ts": int(now_ts),
            "decode_tok_s": decode_tok_s,
            "prefill_tok_s": prefill_tok_s,
            "kv_cache_pct": out["kv_cache_pct"],
            "running": out["running"],
        }
    )
    out["history"] = list(LLM_HISTORY[node_id])
    return out


def parse_hms_to_sec(s: str) -> Optional[int]:
    s = (s or "").strip()
    if not s or "?" in s:
        return None
    parts = s.split(":")
    try:
        nums = [int(p) for p in parts]
    except ValueError:
        return None
    if len(nums) == 2:
        return nums[0] * 60 + nums[1]
    if len(nums) == 3:
        return nums[0] * 3600 + nums[1] * 60 + nums[2]
    return None


def parse_video_workflow(
    studio_lines: List[str],
    comfy_lines: List[str],
    gpu_apps: Optional[Dict[int, float]] = None,
) -> Optional[Dict[str, Any]]:
    gpu_apps = gpu_apps or {}
    studio_raw = "\n".join(studio_lines).strip()
    comfy_raw = "\n".join(comfy_lines).strip()

    raw_instances: List[Dict[str, Any]] = []
    if comfy_raw:
        try:
            parsed_c = json.loads(comfy_raw)
            if isinstance(parsed_c, list):
                raw_instances = parsed_c
        except Exception:
            pass

    studio_jobs: List[Dict[str, Any]] = []
    if studio_raw:
        try:
            parsed_s = json.loads(studio_raw)
            if isinstance(parsed_s, list):
                studio_jobs = parsed_s
        except Exception:
            pass

    if not studio_jobs and not raw_instances:
        return None

    def summarize_studio_job(j: Dict[str, Any]) -> Dict[str, Any]:
        log_text = j.get("log") or ""
        log_lines = [l.strip() for l in log_text.splitlines() if l.strip()]
        engine_desc = j.get("engine") or ""
        res_desc = ""
        step_at = None
        step_of = None
        for l in log_lines:
            m_eng = re.search(r"engine:\s*(.+?)(?:,\s*generating\s*(.+))?$", l)
            if m_eng:
                engine_desc = m_eng.group(1).strip()
                if m_eng.group(2):
                    res_desc = m_eng.group(2).strip()
            m_step = re.search(r"step\s+(\d+)\s*/\s*(\d+)", l, re.I)
            if m_step:
                step_at = int(m_step.group(1))
                step_of = int(m_step.group(2))

        prog = j.get("progress") or {}
        stage_raw = (prog.get("stage") or "").strip()
        status = (j.get("status") or "unknown").lower()

        # 5-stage pipeline: 0=INIT, 1=DIFFUSION, 2=AUDIO/MUX, 3=SHOT QA, 4=DONE
        if status == "done":
            stage_idx = 4
            now_doing = "Completed"
        elif status in ("failed", "error", "cancelled", "canceled"):
            stage_idx = 4
            now_doing = f"Stopped ({status})"
        else:
            last_l = log_lines[-1].lower() if log_lines else ""
            if "shot check" in stage_raw.lower() or "qa" in stage_raw.lower():
                stage_idx = 3
                now_doing = f"Shot QA check ({prog.get('at', 1)}/{prog.get('of', 1)})"
            elif "sound:" in last_l or "encode" in last_l or "mux" in last_l or "audio" in stage_raw.lower():
                stage_idx = 2
                now_doing = "Decoding audio & encoding output"
            elif step_at is not None and step_of:
                stage_idx = 1
                now_doing = f"Diffusion sampling · step {step_at}/{step_of}"
            elif stage_raw:
                stage_idx = 1 if ("gen" in stage_raw.lower() or "pass" in stage_raw.lower() or "render" in stage_raw.lower()) else 0
                now_doing = f"{stage_raw} ({prog.get('at')}/{prog.get('of')})" if prog.get("of") else stage_raw
            else:
                stage_idx = 0
                now_doing = "Initializing workflow & loading weights"

        elapsed = j.get("elapsed")
        if elapsed is None and j.get("started") and status not in ("done", "failed", "error"):
            elapsed = max(0.0, time.time() - float(j["started"]))
        estimate = j.get("estimate")
        eta_s = None
        if status not in ("done", "failed", "error") and estimate and elapsed is not None:
            eta_s = max(0, int(float(estimate) - float(elapsed)))

        shot = j.get("shot") or {}
        qa_passed = shot.get("passed") if isinstance(shot, dict) else None
        pct = 100 if status == "done" else (
            int(round((step_at / float(step_of)) * 100)) if (step_at and step_of) else (
                min(95, int(round((float(elapsed) / float(estimate)) * 100))) if (elapsed and estimate and float(estimate) > 0) else 0
            )
        )

        clean_tail = [l for l in log_lines if not l.startswith("[tensorfold] {\"output\"")][-6:]

        return {
            "source": "studio",
            "source_label": "Studio (:7870)",
            "port": 7870,
            "id": j.get("id", ""),
            "kind": j.get("kind", "video"),
            "status": status,
            "title": j.get("title") or j.get("kind") or "job",
            "workflow_name": j.get("title") or j.get("kind") or "Studio Job",
            "engine_desc": engine_desc,
            "res_desc": res_desc,
            "models": [],
            "node_count": 0,
            "pipeline_mode": "studio",
            "stage_idx": stage_idx,
            "stage_raw": stage_raw,
            "now_doing": now_doing,
            "step_at": step_at,
            "step_of": step_of,
            "it_speed": "",
            "pct": pct,
            "elapsed_s": int(elapsed) if elapsed is not None else None,
            "estimate_s": int(estimate) if estimate is not None else None,
            "eta_s": eta_s,
            "qa_passed": qa_passed,
            "spark": j.get("spark") or "",
            "finished": int(j["finished"]) if j.get("finished") else None,
            "started": int(j["started"]) if j.get("started") else None,
            "prompt_preview": "",
            "outputs": [],
            "log_tail": clean_tail,
        }

    def summarize_comfy_job(inst: Dict[str, Any], job: Dict[str, Any], is_running: bool) -> Dict[str, Any]:
        port = inst["port"]
        label = inst.get("label") or f"comfy:{port}"
        logs = inst.get("logs") or {}
        tail = logs.get("tail") or []
        tqdm = logs.get("tqdm") if is_running else None
        last_loading = logs.get("last_loading") or ""

        status = "running" if is_running else (job.get("status") or "done").lower()
        step_at = tqdm.get("step_at") if tqdm else None
        step_of = tqdm.get("step_of") if tqdm else None
        it_speed = (tqdm.get("speed") or "") if tqdm else ""
        eta_s = parse_hms_to_sec(tqdm.get("eta_str") or "") if tqdm else None

        # 5-stage ComfyUI pipeline: 0=Load, 1=Encode, 2=Sample, 3=Decode, 4=Save/Done
        if status == "done":
            stage_idx = 4
            now_doing = "Completed"
            pct = 100
        elif status in ("error", "failed", "interrupted"):
            stage_idx = 4
            now_doing = f"Stopped ({status})"
            pct = 0
        else:
            last_line_l = (tail[-1] if tail else "").lower()
            load_l = last_loading.lower()
            if tqdm and step_of:
                if step_at and step_at >= step_of and any(k in last_line_l for k in ("vae", "taehv", "decode", "save", "mux", "audio")):
                    stage_idx = 3
                    now_doing = f"Decoding & saving output ({last_loading or 'VAE/TAEHV'})"
                    pct = 92
                else:
                    stage_idx = 2
                    spd_str = f" · {it_speed}" if it_speed else ""
                    now_doing = f"Sampling · step {step_at}/{step_of}{spd_str}"
                    pct = int(tqdm.get("pct") or round((step_at / float(step_of)) * 100))
            elif any(k in load_l for k in ("vae", "taehv", "audiovae")) and "encode" not in last_line_l:
                stage_idx = 3
                now_doing = f"Decoding with {last_loading}"
                pct = 82
            elif any(k in load_l for k in ("clip", "te", "gemma", "qwen", "t5", "text")):
                stage_idx = 1
                now_doing = f"Encoding conditioning ({last_loading})"
                pct = 20
            elif last_loading:
                stage_idx = 0
                now_doing = f"Loading model ({last_loading})"
                pct = 12
            else:
                stage_idx = 0
                now_doing = "Initializing ComfyUI graph"
                pct = 5

        started = job.get("started")
        finished = job.get("finished")
        elapsed_s = job.get("elapsed_s")
        if is_running:
            if started:
                elapsed_s = max(0, int(time.time() - started))
            elif tqdm:
                elapsed_s = parse_hms_to_sec(tqdm.get("elapsed_str") or "")

        models = job.get("models") or []
        wf_name = job.get("workflow_name") or "ComfyUI Workflow"
        out_prefix = job.get("output_prefix") or ""
        title = out_prefix if out_prefix else wf_name
        node_types = job.get("node_types") or []
        kind = "image" if ("image" in wf_name.lower() or "flux" in wf_name.lower()) and "video" not in wf_name.lower() else "video"
        engine_desc = f"ComfyUI :{port} ({label})"
        if job.get("node_count"):
            engine_desc += f" · {job['node_count']} nodes"
        if models:
            engine_desc += f" · {len(models)} models"

        return {
            "source": f"comfy:{port}",
            "source_label": f"ComfyUI :{port} ({label})",
            "port": port,
            "id": (job.get("prompt_id") or "")[:8],
            "kind": kind,
            "status": status,
            "title": title,
            "workflow_name": wf_name,
            "engine_desc": engine_desc,
            "res_desc": job.get("res_desc") or "",
            "models": models,
            "node_count": job.get("node_count") or 0,
            "node_types": node_types,
            "pipeline_mode": "comfyui",
            "stage_idx": stage_idx,
            "stage_raw": now_doing,
            "now_doing": now_doing,
            "step_at": step_at,
            "step_of": step_of,
            "it_speed": it_speed,
            "pct": pct,
            "elapsed_s": elapsed_s,
            "estimate_s": None,
            "eta_s": eta_s,
            "qa_passed": None,
            "spark": "",
            "finished": finished,
            "started": started,
            "prompt_preview": job.get("prompt_preview") or "",
            "outputs": job.get("outputs") or [],
            "log_tail": tail[-6:] if is_running else [],
        }

    # Summarize all discovered ComfyUI instances
    instances_out: List[Dict[str, Any]] = []
    total_comfy_running = 0
    total_comfy_pending = 0
    all_recent: List[Dict[str, Any]] = []

    for inst in raw_instances:
        port = inst["port"]
        pid = inst.get("pid")
        r_cnt = int(inst.get("running_count") or 0)
        p_cnt = int(inst.get("pending_count") or 0)
        total_comfy_running += r_cnt
        total_comfy_pending += p_cnt

        cur_job = None
        if inst.get("running"):
            cur_job = summarize_comfy_job(inst, inst["running"][0], is_running=True)
        elif inst.get("history"):
            cur_job = summarize_comfy_job(inst, inst["history"][0], is_running=False)

        inst_recent = []
        for h in (inst.get("history") or [])[:5]:
            s = summarize_comfy_job(inst, h, is_running=False)
            rec = {
                "source": f":{port}",
                "id": s["title"] or s["id"],
                "kind": s["kind"],
                "status": s["status"],
                "title": s["workflow_name"],
                "res_desc": s["res_desc"],
                "elapsed_s": s["elapsed_s"],
                "qa_passed": None,
                "finished": s["finished"],
            }
            inst_recent.append(rec)
            all_recent.append(rec)

        instances_out.append(
            {
                "port": port,
                "pid": pid,
                "label": inst.get("label") or f"comfy:{port}",
                "cwd": inst.get("cwd") or "",
                "version": inst.get("version") or "",
                "gpu_mem_mib": round(gpu_apps.get(pid, 0.0), 1) if pid else 0.0,
                "active": r_cnt > 0,
                "running_count": r_cnt,
                "pending_count": p_cnt,
                "workflows": inst.get("workflows") or [],
                "current": cur_job,
                "recent": inst_recent,
                "log_tail": ((inst.get("logs") or {}).get("tail") or [])[-6:],
            }
        )

    # Summarize Studio jobs
    active_studio_job = None
    for j in studio_jobs:
        if (j.get("status") or "").lower() not in ("done", "failed", "error", "cancelled", "canceled"):
            active_studio_job = j
            break
    studio_focus = summarize_studio_job(active_studio_job or studio_jobs[0]) if studio_jobs else None
    studio_recent = []
    for j in studio_jobs[:5]:
        s = summarize_studio_job(j)
        rec = {
            "source": "studio",
            "id": s["id"],
            "kind": s["kind"],
            "status": s["status"],
            "title": s["title"],
            "res_desc": s["res_desc"],
            "elapsed_s": s["elapsed_s"],
            "qa_passed": s["qa_passed"],
            "finished": s["finished"],
        }
        studio_recent.append(rec)
        all_recent.append(rec)

    # Deduplicate / sort unified recent list (prefer Studio entry if same finish window as :8190)
    studio_finishes = [r["finished"] for r in studio_recent if r.get("finished")]
    dedup_recent = []
    for r in all_recent:
        if r["source"] == ":8190" and r.get("finished"):
            if any(abs(r["finished"] - sf) <= 25 for sf in studio_finishes):
                continue
        dedup_recent.append(r)
    dedup_recent.sort(key=lambda x: x.get("finished") or 0, reverse=True)

    # Choose highest-priority focus job across standalone ComfyUI, Studio, and other ComfyUI
    focus = None
    # 1. Actively running standalone ComfyUI (non-8190 or any ComfyUI when Studio isn't running)
    running_insts = [i for i in instances_out if i["active"] and i["current"]]
    standalone_running = [i for i in running_insts if i["port"] != 8190 or active_studio_job is None]
    if standalone_running:
        focus = standalone_running[0]["current"]
    elif active_studio_job and studio_focus:
        focus = studio_focus
    elif running_insts:
        focus = running_insts[0]["current"]
    else:
        # Pick most recently finished across ComfyUI instances and Studio
        candidates = [i["current"] for i in instances_out if i["current"]]
        if studio_focus:
            candidates.append(studio_focus)
        if candidates:
            candidates.sort(key=lambda c: c.get("finished") or c.get("started") or 0, reverse=True)
            focus = candidates[0]

    return {
        "active": active_studio_job is not None or total_comfy_running > 0,
        "comfy_running": total_comfy_running,
        "comfy_pending": total_comfy_pending,
        "instances": instances_out,
        "studio_current": studio_focus,
        "current": focus,
        "recent": dedup_recent[:6],
    }


def detect_workloads(
    node_id: str,
    procs: List[Dict[str, Any]],
    containers: List[Dict[str, Any]],
    gpu_apps: Dict[int, float],
) -> List[Dict[str, Any]]:
    workloads: List[Dict[str, Any]] = []
    seen_fingerprints = set()
    matched_pids = set()
    matched_containers = set()

    def add_workload(item: Dict[str, Any]) -> None:
        fp = item["fingerprint"]
        if fp in seen_fingerprints:
            for existing in workloads:
                if existing["fingerprint"] == fp:
                    existing["gpu_mem_mib"] = max(existing["gpu_mem_mib"], item["gpu_mem_mib"])
                    existing["ram_mib"] = max(existing["ram_mib"], item["ram_mib"])
            return
        seen_fingerprints.add(fp)
        workloads.append(item)

    vllm_gpu_mib = 0.0
    for p in procs:
        if "vllm" in p["args"].lower():
            vllm_gpu_mib += gpu_apps.get(p["pid"], 0.0)

    # 1. Detect vLLM
    for p in procs:
        args = p["args"]
        cmd_l = args.lower()
        if "===vllm_metrics===" in cmd_l or "===host===" in cmd_l:
            matched_pids.add(p["pid"])
            continue
        if "vllm serve" in cmd_l or "vllm.entrypoints" in cmd_l:
            matched_pids.add(p["pid"])
            model_name = None
            served_names: List[str] = []
            m_served = re.search(r"--served-model-name\s+(.+?)(?:\s+--|$)", args)
            if m_served:
                served_names = [
                    n.strip("'\"")
                    for n in m_served.group(1).strip().split()
                    if n and not n.startswith("-")
                ]
                if served_names:
                    def _served_name_rank(name: str) -> Tuple[int, int, int, int]:
                        nl = name.lower()
                        has_slash = 1 if "/" in name else 0
                        has_family = 1 if any(
                            k in nl
                            for k in ("deepseek", "qwen", "llama", "glm", "mistral", "gemma", "kimi", "phi", "gpt", "claude")
                        ) else 0
                        has_upper = 1 if any(c.isupper() for c in name) else 0
                        return (has_slash, has_family, has_upper, len(name))

                    model_name = max(served_names, key=_served_name_rank)
            if not model_name:
                m_pos = re.search(r"vllm\s+serve\s+([^\s]+)", args)
                if m_pos:
                    model_name = os.path.basename(m_pos.group(1).rstrip("/"))
            model_name = model_name or "vLLM Model"
            port = extract_flag_value(args, "--port") or ""
            max_len = extract_flag_value(args, "--max-model-len") or ""
            tp_size = extract_flag_value(args, "--tensor-parallel-size") or extract_flag_value(args, "-tp") or ""
            node_rank = extract_flag_value(args, "--node-rank") or ""
            is_headless = "--headless" in cmd_l
            container_match = None
            name_hints = ("vllm", "qwen", "llama", "deepseek", "dsv41", "glm", "mistral", "surgical")
            served_l = [n.lower() for n in served_names if len(n) >= 3]
            for c in containers:
                cn_l = c["name"].lower()
                ci_l = c["image"].lower()
                if any(k in cn_l or k in ci_l for k in name_hints) or any(s in cn_l or s in ci_l for s in served_l):
                    container_match = c["name"]
                    matched_containers.add(c["name"])
                    break
            detail_parts = []
            if port:
                detail_parts.append(f"port :{port}")
            elif is_headless:
                detail_parts.append(f"rank {node_rank} worker" if node_rank else "TP worker")
            if tp_size and tp_size != "1":
                detail_parts.append(f"TP{tp_size}")
            if max_len:
                detail_parts.append(f"ctx {max_len}")
            if container_match:
                detail_parts.append(f"docker:{container_match}")
            add_workload(
                {
                    "fingerprint": f"{node_id}:llm:vllm:{model_name}",
                    "category": "llm",
                    "engine": "vLLM",
                    "title": model_name,
                    "detail": " · ".join(detail_parts) or "OpenAI-compatible LLM server",
                    "gpu_mem_mib": round(max(vllm_gpu_mib, gpu_apps.get(p["pid"], 0.0)), 1),
                    "ram_mib": round(p["rss_mib"], 1),
                    "elapsed": p["etime"],
                    "pid": p["pid"],
                }
            )
        elif "vllm::" in cmd_l or "vllm-rs" in cmd_l:
            matched_pids.add(p["pid"])

    # 1b. Detect HyperFlare (flare run)
    for p in procs:
        if p["pid"] in matched_pids:
            continue
        args = p["args"]
        cmd_l = args.lower()
        if re.search(r"(?:^|/|\s)flare\s+run(?:\s|$)", cmd_l):
            matched_pids.add(p["pid"])
            served = extract_flag_value(args, "--served-model-name") or ""
            port = extract_flag_value(args, "--port") or ""
            rank = extract_flag_value(args, "--rank") or ""
            tp = extract_flag_value(args, "--tensor-parallel") or ""
            max_conc = extract_flag_value(args, "--max-concurrency") or ""
            mtp = extract_flag_value(args, "--mtp-draft-tokens") or ""
            kv_lim = extract_flag_value(args, "--kv-cache-limit") or ""
            deploy = extract_flag_value(args, "--deployment") or ""
            emb_store = extract_flag_value(args, "--embedding-table-storage") or ""
            core_name = ""
            m_core = re.search(r"(?:^|/|\s)flare\s+run\s+([^\s-][^\s]*)", args)
            if m_core:
                cpath = m_core.group(1).strip("'\"").rstrip("/")
                cparts = [seg for seg in cpath.split("/") if seg]
                if "models" in cparts:
                    mi = cparts.index("models")
                    if mi + 1 < len(cparts):
                        core_name = cparts[mi + 1]
                if not core_name and cparts:
                    core_name = cparts[-2] if (cparts[-1].endswith(".safetensors") and len(cparts) >= 2) else cparts[-1]

            rank_i = int(rank) if rank.isdigit() else None
            tp_i = int(tp) if tp.isdigit() else None
            mtp_i = int(mtp) if mtp.isdigit() else None
            conc_i = int(max_conc) if max_conc.isdigit() else None
            if served:
                title = served
            elif core_name:
                title = core_name
            elif rank_i is not None and tp_i and tp_i > 1:
                title = f"HyperFlare TP{tp_i} Rank {rank_i}"
            else:
                title = "HyperFlare Model"

            detail_parts = []
            if port:
                detail_parts.append(f"port :{port}")
            elif rank_i is not None:
                detail_parts.append(f"rank {rank_i} worker")
            if tp_i and tp_i > 1:
                detail_parts.append(f"TP{tp_i}")
            if mtp_i and mtp_i > 0:
                detail_parts.append(f"MTP-{mtp_i}")
            if conc_i:
                detail_parts.append(f"conc {conc_i}")
            if emb_store:
                detail_parts.append(f"engram:{emb_store}")
            if core_name and core_name != title:
                detail_parts.append(core_name)

            fp_key = served or deploy or f"rank{rank or '0'}"
            add_workload(
                {
                    "fingerprint": f"{node_id}:llm:hyperflare:{rank or '0'}:{fp_key}",
                    "category": "llm",
                    "engine": "HyperFlare",
                    "title": title,
                    "detail": " · ".join(detail_parts) or "HyperFlare inference engine",
                    "gpu_mem_mib": round(gpu_apps.get(p["pid"], 0.0), 1),
                    "ram_mib": round(p["rss_mib"], 1),
                    "elapsed": p["etime"],
                    "pid": p["pid"],
                    "meta": {
                        "rank": rank_i,
                        "tp": tp_i,
                        "port": port,
                        "mtp": mtp_i,
                        "max_concurrency": conc_i,
                        "kv_cache_limit": int(kv_lim) if kv_lim.isdigit() else None,
                        "deployment": deploy,
                        "embedding_storage": emb_store,
                        "core": core_name,
                        "served_model": served,
                    },
                }
            )

    # 2. Detect TensorFold / SGLang / TensorRT-LLM / llama.cpp / Ollama
    # Skip non-server shell/maintenance commands that merely reference paths containing these words.
    maint_prefixes = (
        "diff ", "ls ", "cat ", "cp ", "mv ", "rm ", "rsync ", "tar ", "find ", "grep ",
        "stat ", "du ", "sha256sum ", "md5sum ", "head ", "tail ", "less ", "wc ", "chmod ",
        "chown ", "ln ", "mkdir ", "rmdir ", "systemctl ", "journalctl ", "apt ", "dpkg ",
        "dracut", "/usr/lib/dracut/", "ssh ", "scp ",
    )
    for p in procs:
        if p["pid"] in matched_pids:
            continue
        args = p["args"]
        cmd_l = args.lower().lstrip()
        if cmd_l.startswith(maint_prefixes) or cmd_l.startswith(("sh -c ", "bash -c ", "/bin/sh -c ", "/bin/bash -c ")):
            continue
        if any(k in cmd_l for k in ("tensorfold", "sglang", "trtllm", "llama-server", "ollama serve")):
            if "tensorfold" in cmd_l and not any(x in cmd_l for x in ("serve", "tensorfold-dsv41", "python")):
                continue
            matched_pids.add(p["pid"])
            if "tensorfold" in cmd_l:
                engine = "TensorFold"
            elif "sglang" in cmd_l:
                engine = "SGLang"
            elif "trtllm" in cmd_l:
                engine = "TensorRT-LLM"
            elif "llama-server" in cmd_l:
                engine = "llama.cpp"
            else:
                engine = "Ollama"
            model = (
                extract_flag_value(args, "--model")
                or extract_flag_value(args, "--model-path")
                or extract_flag_value(args, "-m")
                or engine
            )
            model_short = os.path.basename(model.rstrip("/")) if "/" in model else model
            add_workload(
                {
                    "fingerprint": f"{node_id}:llm:{engine.lower()}:{model_short}",
                    "category": "llm",
                    "engine": engine,
                    "title": model_short,
                    "detail": shorten_text(args, 110),
                    "gpu_mem_mib": round(gpu_apps.get(p["pid"], 0.0), 1),
                    "ram_mib": round(p["rss_mib"], 1),
                    "elapsed": p["etime"],
                    "pid": p["pid"],
                }
            )

    # 3. Detect ImaginationStudio video/image generation jobs & ComfyUI
    for p in procs:
        args = p["args"]
        cmd_l = args.lower()
        if "spark_generate.py" in cmd_l:
            matched_pids.add(p["pid"])
            mode = "video" if " video " in f" {cmd_l} " else "image"
            width = extract_flag_value(args, "--width")
            height = extract_flag_value(args, "--height")
            frames = extract_flag_value(args, "--frames")
            steps = extract_flag_value(args, "--steps")
            prompt_m = re.search(r"--prompt\s+(.+)$", args)
            prompt_txt = shorten_text(prompt_m.group(1), 85) if prompt_m else ""
            meta = []
            if width and height:
                meta.append(f"{width}x{height}")
            if frames:
                meta.append(f"{frames}f")
            if steps:
                meta.append(f"{steps} steps")
            detail = " · ".join(meta)
            if prompt_txt:
                detail = f"{detail} — {prompt_txt}" if detail else prompt_txt
            out_path = extract_flag_value(args, "-o") or ""
            job_id = os.path.basename(out_path) if out_path else f"{mode}-job"
            add_workload(
                {
                    "fingerprint": f"{node_id}:{mode}:imagination:{job_id}",
                    "category": mode,
                    "engine": "ComfyUI / Studio",
                    "title": f"{mode.capitalize()} Gen ({job_id})" if out_path else f"{mode.capitalize()} Generation",
                    "detail": detail or "Active media generation",
                    "gpu_mem_mib": round(gpu_apps.get(p["pid"], 0.0), 1),
                    "ram_mib": round(p["rss_mib"], 1),
                    "elapsed": p["etime"],
                    "pid": p["pid"],
                }
            )
        elif (
            "comfyui" in cmd_l
            or ("main.py" in cmd_l and ("--listen" in cmd_l or "--port 8188" in cmd_l or "--port 8190" in cmd_l or "--use-ck-attention" in cmd_l))
        ):
            matched_pids.add(p["pid"])
            port = extract_flag_value(args, "--port") or "8188"
            add_workload(
                {
                    "fingerprint": f"{node_id}:video:comfyui:port-{port}",
                    "category": "video",
                    "engine": "ComfyUI",
                    "title": f"ComfyUI Server (:{port})",
                    "detail": "Image & Video Generation Engine",
                    "gpu_mem_mib": round(gpu_apps.get(p["pid"], 0.0), 1),
                    "ram_mib": round(p["rss_mib"], 1),
                    "elapsed": p["etime"],
                    "pid": p["pid"],
                }
            )

    # 4. Detect RL training: Isaac Lab / Sim / Gym, MuJoCo / MJX / Brax, general RL
    rl_patterns = [
        ("Isaac Lab / Sim", (r"\bisaaclab\b", r"\bisaacsim\b", r"\bisaacgym\b", r"omni\.isaac", r"\brsl_rl\b", r"\brl_games\b", r"\bskrl\b")),
        ("MuJoCo", (r"\bmujoco\b", r"\bmjx\b", r"\bbrax\b", r"\bdm_control\b", r"mujoco_playground")),
        ("RL Training", (r"\bverl\b", r"\bopenrlhf\b", r"\btrl\b", r"\bppo\.py\b", r"\bgrpo\b", r"\btrain_rl\b")),
    ]
    for p in procs:
        if p["pid"] in matched_pids:
            continue
        args = p["args"]
        cmd_l = args.lower().lstrip()
        if "memory_guard" in cmd_l or "server.py" in cmd_l or "spark-monitor" in cmd_l:
            continue
        if cmd_l.startswith(maint_prefixes) or cmd_l.startswith(("sh -c ", "bash -c ", "/bin/sh -c ", "/bin/bash -c ")):
            continue
        for engine, keywords in rl_patterns:
            if any(re.search(k, cmd_l) for k in keywords):
                matched_pids.add(p["pid"])
                task = (
                    extract_flag_value(args, "--task")
                    or extract_flag_value(args, "--env")
                    or extract_flag_value(args, "task=")
                )
                script_m = re.search(r"([^\s/]+\.py)", args)
                title = task or (script_m.group(1) if script_m else engine)
                add_workload(
                    {
                        "fingerprint": f"{node_id}:rl:{engine.lower().replace(' ', '_')}:{title}",
                        "category": "rl",
                        "engine": engine,
                        "title": title,
                        "detail": shorten_text(args, 110),
                        "gpu_mem_mib": round(gpu_apps.get(p["pid"], 0.0), 1),
                        "ram_mib": round(p["rss_mib"], 1),
                        "elapsed": p["etime"],
                        "pid": p["pid"],
                    }
                )
                break

    # 5. Detect other image/video diffusion scripts
    media_keywords = ("diffusers", "wan2", "hunyuan", "flux", "ltx", "cogvideo", "sdxl", "stable-diffusion")
    for p in procs:
        if p["pid"] in matched_pids:
            continue
        args = p["args"]
        cmd_l = args.lower()
        if any(k in cmd_l for k in media_keywords):
            matched_pids.add(p["pid"])
            cat = "video" if any(k in cmd_l for k in ("video", "wan", "hunyuan", "ltx", "cogvideo")) else "image"
            script_m = re.search(r"([^\s/]+\.py)", args)
            title = script_m.group(1) if script_m else f"{cat.capitalize()} Model"
            add_workload(
                {
                    "fingerprint": f"{node_id}:{cat}:diffusion:{title}",
                    "category": cat,
                    "engine": "Diffusion",
                    "title": title,
                    "detail": shorten_text(args, 110),
                    "gpu_mem_mib": round(gpu_apps.get(p["pid"], 0.0), 1),
                    "ram_mib": round(p["rss_mib"], 1),
                    "elapsed": p["etime"],
                    "pid": p["pid"],
                }
            )

    # 6. Fallback: any unmatched GPU compute app >= 500 MiB
    proc_by_pid = {p["pid"]: p for p in procs}
    for pid, gmib in gpu_apps.items():
        if pid in matched_pids or gmib < 500:
            continue
        p = proc_by_pid.get(pid)
        if not p or "vllm" in p["args"].lower():
            continue
        args = p["args"]
        script_m = re.search(r"([^\s/]+\.py)", args)
        title = script_m.group(1) if script_m else os.path.basename(args.split()[0])
        add_workload(
            {
                "fingerprint": f"{node_id}:other:gpu:{title}",
                "category": "other",
                "engine": "GPU Compute",
                "title": title,
                "detail": shorten_text(args, 110),
                "gpu_mem_mib": round(gmib, 1),
                "ram_mib": round(p["rss_mib"], 1),
                "elapsed": p["etime"],
                "pid": pid,
            }
        )

    # 7. Fallback: unmatched Docker containers
    for c in containers:
        if c["name"] in matched_containers:
            continue
        cname_l = (c["name"] + " " + c["image"]).lower()
        cat = "other"
        engine = "Docker"
        if any(k in cname_l for k in ("tensorfold", "vllm", "sglang", "ollama", "llama", "qwen", "glm", "deepseek", "dsv41", "surgical")):
            cat = "llm"
            engine = "TensorFold" if "tensorfold" in cname_l else "LLM Container"
        elif any(k in cname_l for k in ("comfy", "wan", "flux", "video", "diffusion")):
            cat = "video"
            engine = "Media Container"
        elif any(k in cname_l for k in ("isaac", "mujoco", "rl")):
            cat = "rl"
            engine = "RL Container"
        add_workload(
            {
                "fingerprint": f"{node_id}:{cat}:docker:{c['name']}",
                "category": cat,
                "engine": engine,
                "title": c["name"],
                "detail": f"{c['image']} · {c['status']}",
                "gpu_mem_mib": 0.0,
                "ram_mib": 0.0,
                "elapsed": c["running_for"],
                "pid": None,
            }
        )

    return workloads


def _ssh_mux_path(node_id: str, via: str) -> str:
    safe_id = re.sub(r"[^a-zA-Z0-9_-]", "_", node_id)
    return os.path.join(SSH_MUX_DIR, f"sm-{safe_id}-{via}.sock")


def _run_ssh_probe(node: Dict[str, Any], target_ip: str, via: str) -> Tuple[int, str, str]:
    sock = _ssh_mux_path(node["id"], via)
    base_cmd = [
        "ssh",
        "-o", "BatchMode=yes",
        "-o", "ConnectTimeout=5",
        "-o", "StrictHostKeyChecking=accept-new",
        "-o", "LogLevel=ERROR",
        "-o", "ControlMaster=auto",
        "-o", f"ControlPath={sock}",
        "-o", "ControlPersist=300",
        "-o", "ServerAliveInterval=15",
        "-o", "ServerAliveCountMax=2",
        "-i", SSH_KEY,
        f"{node['user']}@{target_ip}",
        REMOTE_PROBE_CMD,
    ]
    for attempt in range(2):
        try:
            proc = subprocess.run(
                base_cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                timeout=14,
            )
            if proc.returncode == 0:
                return 0, proc.stdout, ""
            err = (proc.stderr or "SSH connection failed").strip()
            # If mux socket went stale (e.g. node rebooted), clear it and retry once
            if attempt == 0 and os.path.exists(sock):
                try:
                    os.unlink(sock)
                except OSError:
                    pass
                continue
            return proc.returncode, "", err[:200]
        except Exception as exc:
            if attempt == 0 and os.path.exists(sock):
                try:
                    os.unlink(sock)
                except OSError:
                    pass
                continue
            return 255, "", str(exc)[:200]
    return 255, "", "SSH probe failed"


def _run_ssh_cmd(node: Dict[str, Any], cmd: str, timeout: float = 30.0) -> Tuple[int, str, str]:
    """Run one command on a node via SSH (muxed), LAN first, Tailscale failover."""
    targets = []
    for ip in ((node.get("ip") or "").strip(), (node.get("ts_ip") or "").strip()):
        if ip and ip not in targets:
            targets.append(ip)
    last = (255, "", "no target")
    for idx, ip in enumerate(targets):
        sock = _ssh_mux_path(f"{node['id']}-ctl", f"c{idx}")
        base_cmd = [
            "ssh",
            "-o", "BatchMode=yes",
            "-o", "ConnectTimeout=6",
            "-o", "StrictHostKeyChecking=accept-new",
            "-o", "LogLevel=ERROR",
            "-o", "ControlMaster=auto",
            "-o", f"ControlPath={sock}",
            "-o", "ControlPersist=600",
            "-o", "ServerAliveInterval=15",
            "-o", "ServerAliveCountMax=2",
            "-i", SSH_KEY,
            f"{node['user']}@{ip}",
            cmd,
        ]
        try:
            proc = subprocess.run(
                base_cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                timeout=timeout,
            )
            if proc.returncode == 0:
                return 0, proc.stdout, ""
            last = (proc.returncode, proc.stdout, (proc.stderr or "").strip()[:200])
        except Exception as exc:
            try:
                if os.path.exists(sock):
                    os.unlink(sock)
            except OSError:
                pass
            last = (255, "", str(exc)[:200])
        # Connection-level failure -> try next path; command-level failure -> stop
        if last[0] != 255:
            break
    return last


def _switch_status() -> Dict[str, Any]:
    with MODE_LOCK:
        s = dict(MODE_SWITCH)
    s["steps"] = list(MODE_SWITCH.get("steps") or [])[-30:]
    return s


def _log_step(text: str) -> None:
    with MODE_LOCK:
        MODE_SWITCH["steps"].append({"ts": int(time.time()), "text": text})


def _cluster_role_map(current: str) -> Dict[str, Dict[str, str]]:
    if current == "dsv41-hf":
        return {
            "sp1": {"role": "head", "badge": "HEAD · RANK 0", "detail": f"API :{HYPERFLARE_PORT}"},
            "sp2": {"role": "worker", "badge": "WORKER · RANK 1", "detail": f"fwd :18402 → :{HYPERFLARE_PORT}"},
        }
    if current == "dsv41-tf":
        return {
            "sp2": {"role": "head", "badge": "HEAD · RANK 0", "detail": "API :18402"},
            "sp1": {"role": "worker", "badge": "WORKER · RANK 1", "detail": "vision sidecar"},
        }
    if current == "qwen4":
        return {
            "sp2": {"role": "head", "badge": "HEAD · SOLO", "detail": "API :18301"},
            "sp1": {"role": "idle", "badge": "IDLE", "detail": "not in use"},
        }
    if current == "mixed":
        return {
            "sp2": {"role": "head", "badge": "CHECK UNITS", "detail": "mixed state"},
            "sp1": {"role": "worker", "badge": "CHECK UNITS", "detail": "mixed state"},
        }
    return {}


def get_cluster_state() -> Dict[str, Any]:
    nodes = {n["id"]: n for n in NODES}
    states: Dict[str, Dict[str, str]] = {}
    flare_running: Dict[str, bool] = {}
    for nid in ("sp1", "sp2"):
        node = nodes.get(nid)
        units = CLUSTER_MODE_ACTIVE_UNITS.get(nid) or []
        st: Dict[str, str] = {u: "unreachable" for u in units}
        fr = False
        if node and units:
            cmd = (
                "systemctl --user is-active " + " ".join(units) + " || true; "
                "echo __FLARE_RUN__=$(pgrep -fc 'flare run' 2>/dev/null || echo 0)"
            )
            _rc, out, _err = _run_ssh_cmd(node, cmd, timeout=10.0)
            lines = [l.strip() for l in (out or "").splitlines() if l.strip()]
            unit_lines = [l for l in lines if not l.startswith("__FLARE_RUN__=")]
            for i, u in enumerate(units):
                if i < len(unit_lines):
                    st[u] = unit_lines[i]
            for l in lines:
                if l.startswith("__FLARE_RUN__="):
                    try:
                        fr = int(l.split("=", 1)[1].strip()) > 0
                    except ValueError:
                        fr = False
        states[nid] = st
        flare_running[nid] = fr
    active_modes: List[str] = []
    if states.get("sp2", {}).get("dsv41-tf-rank0.service") == "active":
        active_modes.append("dsv41-tf")
    if states.get("sp2", {}).get("qwen4-35b-fp8.service") == "active":
        active_modes.append("qwen4")
    if flare_running.get("sp1") or flare_running.get("sp2"):
        active_modes.append("dsv41-hf")
    if len(active_modes) == 1:
        current = active_modes[0]
    elif len(active_modes) > 1:
        current = "mixed"
    else:
        current = "idle"
    mode_meta = CLUSTER_MODES.get(current) or {}
    head_node = mode_meta.get("head_node") or CLUSTER_MODE_HEAD_NODE
    worker_node = mode_meta.get("worker_node") or CLUSTER_MODE_WORKER_NODE
    return {
        "current": current,
        "states": states,
        "flare_running": flare_running,
        "switching": _switch_status(),
        "roles": _cluster_role_map(current),
        "head_node": head_node,
        "worker_node": worker_node,
    }


def _wait_flare_stopped(nodes: Dict[str, Dict[str, Any]], timeout_s: float = 45.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        busy = False
        for nid in ("sp1", "sp2"):
            n = nodes.get(nid)
            if not n:
                continue
            _rc, out, _err = _run_ssh_cmd(n, "pgrep -fc 'flare run' 2>/dev/null || echo 0", timeout=8.0)
            try:
                if int((out or "0").strip().splitlines()[-1]) > 0:
                    busy = True
            except Exception:
                pass
        if not busy:
            return
        time.sleep(2.0)


def _wait_hyperflare_ready(nodes: Dict[str, Dict[str, Any]], timeout_s: float = 360.0) -> None:
    deadline = time.time() + timeout_s
    t0 = time.time()
    last_log = -20
    while time.time() < deadline:
        _rc, out, _err = _run_ssh_cmd(
            nodes["sp1"],
            "echo RUN=$(pgrep -fc 'flare run' 2>/dev/null || echo 0); "
            f"echo HTTP=$(curl -s -m 3 -o /dev/null -w '%{{http_code}}' http://127.0.0.1:{HYPERFLARE_PORT}/v1/models 2>/dev/null || echo 000)",
            timeout=10.0,
        )
        parsed: Dict[str, str] = {}
        for line in (out or "").splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                parsed[k.strip()] = v.strip()
        run_cnt = 0
        try:
            run_cnt = int(parsed.get("RUN", "0"))
        except ValueError:
            run_cnt = 0
        http_code = parsed.get("HTTP", "000")
        if run_cnt > 0 and http_code == "200":
            _log_step(f"HyperFlare ready on sp1:{HYPERFLARE_PORT} (API 200 OK)")
            return
        elapsed = int(time.time() - t0)
        if elapsed - last_log >= 20:
            last_log = elapsed
            _log_step(f"waiting for HyperFlare model load... {elapsed}s (flare_run={run_cnt}, http={http_code})")
        time.sleep(4.0)
    raise RuntimeError(f"timed out waiting for HyperFlare /v1/models after {int(timeout_s)}s")


def _mode_switch_worker(mode: str) -> None:
    nodes = {n["id"]: n for n in NODES}
    spec = CLUSTER_MODES[mode]
    try:
        _log_step(f"target mode: {mode} ({spec['label']})")
        # 1. Stop any running HyperFlare Orbit groups on sp1 first.
        sp1_node = nodes.get("sp1")
        if sp1_node:
            _log_step("stopping any running HyperFlare Orbit groups...")
            stop_cmd = (
                f"groups=$($HOME/.local/bin/flare orbit ls --cluster {HYPERFLARE_CLUSTER} 2>/dev/null | "
                "awk 'NR>2 && $1!=\"\" {print $1}' | sort -u); "
                "if [ -n \"$groups\" ]; then "
                f"  for g in $groups; do echo \"stopping:$g\"; $HOME/.local/bin/flare orbit stop --cluster {HYPERFLARE_CLUSTER} \"$g\" || true; done; "
                "else echo 'no_groups'; fi"
            )
            rc, out, err = _run_ssh_cmd(sp1_node, stop_cmd, timeout=90.0)
            _log_step(f"orbit stop: {(out or '').strip().replace(chr(10), ' ') or ('ok' if rc == 0 else err[:120])}")
            _wait_flare_stopped(nodes, timeout_s=45.0)

        # 2. Stop systemd serving/forwarding units (including lan_fwd_unit on sp2 so :18402 is freed).
        for nid, units in CLUSTER_MODE_STOP_UNITS.items():
            node = nodes.get(nid)
            if not node:
                raise RuntimeError(f"node {nid} missing from config")
            _log_step(f"stopping on {nid}: " + ", ".join(u.replace(".service", "") for u in units))
            cmd = "systemctl --user stop " + " ".join(units) + " || true"
            rc, _out, err = _run_ssh_cmd(node, cmd, timeout=240.0)
            _log_step(f"stop on {nid} {'done' if rc == 0 else f'returned rc={rc}: {err[:120]}'}")

        # 3. Start target mode.
        if mode == "dsv41-hf":
            for nid in ("sp1", "sp2"):
                _log_step(f"ensuring flare-agent.service is active on {nid}")
                rc, _out, err = _run_ssh_cmd(nodes[nid], "systemctl --user start flare-agent.service", timeout=30.0)
                if rc != 0:
                    raise RuntimeError(f"flare-agent start failed on {nid} rc={rc}: {err[:160]}")
            _log_step(f"launching HyperFlare Orbit group {HYPERFLARE_GROUP_NAME} on cluster {HYPERFLARE_CLUSTER}...")
            launch_cmd = (
                f"core=$(ls -1dt {HYPERFLARE_CORE_ROOT}/gb10-tp2-*/model.safetensors {HYPERFLARE_CORE_ROOT}/*/gb10-tp2-*/model.safetensors 2>/dev/null | head -n1); "
                "if [ -z \"$core\" ]; then echo 'NO_CORE_FOUND' >&2; exit 2; fi; "
                "echo \"CORE=$core\"; "
                "$HOME/.local/bin/flare orbit run \"$core\" "
                f"--cluster {HYPERFLARE_CLUSTER} "
                f"--name {HYPERFLARE_GROUP_NAME} "
                f"--deployment {HYPERFLARE_DEPLOYMENT} "
                f"--host 0.0.0.0 --port {HYPERFLARE_PORT} "
                f"--served-model-name {HYPERFLARE_SERVED_MODEL} "
                f"--kv-cache-limit {HYPERFLARE_KV_LIMIT} "
                f"--memory-limit={HYPERFLARE_MEM_LIMIT} "
                f"--max-concurrency {HYPERFLARE_MAX_CONC} "
                f"--mtp-draft-tokens {HYPERFLARE_MTP_DRAFTS} "
                f"--embedding-table-storage {HYPERFLARE_EMBED_STORAGE} "
                f"--transfer-streams {HYPERFLARE_TRANSFER_STREAMS} "
                "--detach"
            )
            rc, out, err = _run_ssh_cmd(nodes["sp1"], launch_cmd, timeout=120.0)
            if rc != 0:
                raise RuntimeError(f"HyperFlare orbit run failed rc={rc}: {(err or out or '')[:240]}")
            if HYPERFLARE_FWD_UNIT:
                _log_step(f"starting {HYPERFLARE_FWD_UNIT} on sp2")
                rc, _out, err = _run_ssh_cmd(nodes["sp2"], f"systemctl --user start {HYPERFLARE_FWD_UNIT}", timeout=30.0)
                if rc != 0:
                    _log_step(f"warn: {HYPERFLARE_FWD_UNIT} start rc={rc}: {err[:120]}")
            _wait_hyperflare_ready(nodes, timeout_s=360.0)
        else:
            head_nid = spec.get("head_node") or CLUSTER_MODE_HEAD_NODE
            worker_nid = spec.get("worker_node") or CLUSTER_MODE_WORKER_NODE
            if spec["worker"]:
                node = nodes.get(worker_nid)
                if not node:
                    raise RuntimeError(f"node {worker_nid} missing from config")
                _log_step(f"starting worker on {worker_nid}: {spec['worker']}")
                rc, _out, err = _run_ssh_cmd(node, f"systemctl --user start {spec['worker']}", timeout=300.0)
                if rc != 0:
                    raise RuntimeError(f"worker start failed rc={rc}: {err[:200]}")
                _log_step("worker unit started")
            node = nodes.get(head_nid)
            if not node:
                raise RuntimeError(f"node {head_nid} missing from config")
            _log_step(f"starting head on {head_nid}: {spec['head']}")
            rc, _out, err = _run_ssh_cmd(node, f"systemctl --user start {spec['head']}", timeout=300.0)
            if rc != 0:
                raise RuntimeError(f"head start failed rc={rc}: {err[:200]}")
            _log_step("head unit started")

        time.sleep(2)
        try:
            run_poll_once()
        except Exception:
            pass
        st = get_cluster_state()
        with MODE_LOCK:
            MODE_SWITCH["done"] = True
            MODE_SWITCH["result"] = st["current"]
            MODE_SWITCH["error"] = None if st["current"] == mode else "verify mismatch; check node states"
        _log_step(f"switch finished: current={st['current']}")
    except Exception as exc:
        with MODE_LOCK:
            MODE_SWITCH["done"] = True
            MODE_SWITCH["error"] = str(exc)[:300]
        _log_step(f"error: {exc}")
    finally:
        with MODE_LOCK:
            MODE_SWITCH["running"] = False


# --- DeepSeek V4.1 Flash runtime abliteration toggle (TF_DSV41_ABLIT_SCALE) ---
def _ablog_step(text: str) -> None:
    with MODE_LOCK:
        ABLIT_SWITCH["steps"].append({"ts": int(time.time()), "text": text})


def _ablit_status() -> Dict[str, Any]:
    with MODE_LOCK:
        s = dict(ABLIT_SWITCH)
    s["steps"] = list(ABLIT_SWITCH.get("steps") or [])[-40:]
    return s


def _parse_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        return float(str(value).strip())
    except Exception:
        return None


def _ablit_probe_cmd(unit: str) -> str:
    return (
        f'f="$HOME/.config/systemd/user/{unit}"; '
        'printf "UNIT="; sed -n "s/.*TF_DSV41_ABLIT_SCALE=\\([^ ]*\\).*/\\1/p" "$f" 2>/dev/null | tail -n1; echo; '
        'printf "RUN="; docker inspect -f "{{range .Config.Env}}{{println .}}{{end}}" dsv41-tf 2>/dev/null | sed -n "s/^TF_DSV41_ABLIT_SCALE=//p" | head -n1; echo; '
        'printf "PATH="; sed -n "s/.*TF_DSV41_ABLIT_PATH=\\([^ ]*\\).*/\\1/p" "$f" 2>/dev/null | tail -n1; echo'
    )


def _ablit_probe_node(node: Dict[str, Any], unit: str) -> Dict[str, Any]:
    rc, out, err = _run_ssh_cmd(node, _ablit_probe_cmd(unit), timeout=10.0)
    parsed: Dict[str, str] = {}
    for line in (out or "").splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            parsed[k.strip()] = v.strip()
    return {
        "rc": rc,
        "unit": _parse_float(parsed.get("UNIT")),
        "run": _parse_float(parsed.get("RUN")),
        "path": parsed.get("PATH") or "",
        "err": err or "",
    }


def _ablit_update_cmd(unit: str, value: str) -> str:
    return (
        f'f="$HOME/.config/systemd/user/{unit}"; '
        'set -e; '
        'test -f "$f"; '
        'n=$(grep -c "TF_DSV41_ABLIT_SCALE=" "$f" || true); '
        'test "$n" = "1"; '
        'grep -q "TF_DSV41_ABLIT_PATH=" "$f"; '
        '[ -f "$f.bak-ablit" ] || cp -p "$f" "$f.bak-ablit"; '
        f'sed -i "s/TF_DSV41_ABLIT_SCALE=[^ ]*/TF_DSV41_ABLIT_SCALE={value}/" "$f"; '
        'systemctl --user daemon-reload; '
        'printf "UNIT="; sed -n "s/.*TF_DSV41_ABLIT_SCALE=\\([^ ]*\\).*/\\1/p" "$f" | tail -n1; echo'
    )


def get_abliteration_state() -> Dict[str, Any]:
    nodes = {n["id"]: n for n in NODES}
    probes: Dict[str, Dict[str, Any]] = {}
    for nid, unit in ABLIT_UNITS.items():
        node = nodes.get(nid)
        if node:
            probes[nid] = _ablit_probe_node(node, unit)
        else:
            probes[nid] = {"rc": 255, "unit": None, "run": None, "path": "", "err": "missing node"}
    unit_vals = {nid: p["unit"] for nid, p in probes.items()}
    run_vals = {nid: p["run"] for nid, p in probes.items()}
    unit_on = [v is not None and v > 0.0 for v in unit_vals.values()]
    unit_off = [v is not None and v <= 0.0 for v in unit_vals.values()]
    path_ok = all(bool(probes[nid]["path"]) for nid in unit_vals)
    configured_on = all(unit_on) if unit_vals else False
    configured_off = all(unit_off) if unit_vals else False
    consistent = configured_on or configured_off
    runtime_on = all(v is not None and v > 0.0 for v in run_vals.values()) if run_vals else False
    runtime_off = all(v is not None and v <= 0.0 for v in run_vals.values()) if run_vals else False
    active_mode = None
    try:
        active_mode = get_cluster_state().get("current")
    except Exception:
        pass
    supported_on_active = active_mode == "dsv41-tf"
    pending_restart = False
    reason = ""
    if active_mode == "dsv41-tf":
        effective_enabled = runtime_on
        for nid, uv in unit_vals.items():
            rv = run_vals.get(nid)
            if rv is None or uv is None or abs(rv - uv) > 1e-6:
                pending_restart = True
                break
    elif active_mode == "dsv41-hf":
        effective_enabled = False
        reason = "HyperFlare does not apply runtime abliteration"
    elif active_mode == "qwen4":
        effective_enabled = False
        reason = "Qwen4-35B uses separate uncensored weights; TensorFold abliteration does not apply"
    else:
        effective_enabled = False
        reason = "No TensorFold engine running; showing saved TensorFold preset"
    return {
        "enabled": effective_enabled,
        "preset_enabled": configured_on,
        "configured_off": configured_off,
        "runtime_on": runtime_on,
        "runtime_off": runtime_off,
        "consistent": consistent,
        "mixed": not consistent,
        "unit_values": unit_vals,
        "run_values": run_vals,
        "path_ok": path_ok,
        "pending_restart": pending_restart,
        "mode": active_mode,
        "supported_on_active": supported_on_active,
        "supported": path_ok and any(v is not None for v in unit_vals.values()),
        "reason": reason,
        "switching": _ablit_status(),
    }


def _wait_dsv41_tf_ready(nodes: Dict[str, Dict[str, Any]], enabled: bool) -> None:
    deadline = time.time() + 420.0
    t0 = time.time()
    last_log = -20
    while time.time() < deadline:
        rc1, out1, _err1 = _run_ssh_cmd(
            nodes["sp1"], "systemctl --user is-active dsv41-tf-rank1.service || true", timeout=8.0
        )
        rc2, out2, _err2 = _run_ssh_cmd(
            nodes["sp2"],
            "systemctl --user is-active dsv41-tf-rank0.service || true; "
            "curl -s -m 3 -o /dev/null -w '%{http_code}' http://127.0.0.1:18402/health || true",
            timeout=10.0,
        )
        worker_lines = [l.strip() for l in (out1 or "").splitlines() if l.strip()]
        head_lines = [l.strip() for l in (out2 or "").splitlines() if l.strip()]
        worker_state = worker_lines[0] if worker_lines else "unknown"
        head_state = head_lines[0] if head_lines else "unknown"
        health = head_lines[1] if len(head_lines) > 1 else "000"
        if worker_state == "failed" or head_state == "failed":
            raise RuntimeError("TensorFold service failed during restart; check journalctl --user")
        if worker_state == "active" and head_state == "active" and health == "200":
            _ablog_step(f"DeepSeek ready · abliteration {'ON' if enabled else 'OFF'}")
            return
        elapsed = int(time.time() - t0)
        if elapsed - last_log >= 20:
            last_log = elapsed
            _ablog_step(
                f"waiting for model reload... {elapsed}s "
                f"(worker={worker_state}, head={head_state}, health={health})"
            )
        time.sleep(4)
    raise RuntimeError("timed out waiting for DeepSeek health after 420s")


def _abliteration_worker(enabled: bool) -> None:
    nodes = {n["id"]: n for n in NODES}
    value = "1.0" if enabled else "0"
    ok = False
    try:
        _ablog_step(f"target: abliteration {'ON' if enabled else 'OFF'} (TF_DSV41_ABLIT_SCALE={value})")
        st = get_cluster_state()
        active_mode = st.get("current")
        for nid, unit in ABLIT_UNITS.items():
            node = nodes.get(nid)
            if not node:
                raise RuntimeError(f"node {nid} missing from config")
            _ablog_step(f"updating {unit} on {nid} -> TF_DSV41_ABLIT_SCALE={value}")
            rc, out, err = _run_ssh_cmd(node, _ablit_update_cmd(unit, value), timeout=30.0)
            parsed = None
            for line in (out or "").splitlines():
                if line.startswith("UNIT="):
                    parsed = _parse_float(line.split("=", 1)[1])
            if rc != 0 or parsed is None or abs(parsed - float(value)) > 1e-6:
                raise RuntimeError(
                    f"updating {unit} on {nid} failed rc={rc}: {(err or out or '')[:200]}"
                )
            _ablog_step(f"updated {unit} on {nid}")
        if active_mode == "dsv41-tf":
            for nid in ("sp1", "sp2"):
                unit = ABLIT_UNITS[nid]
                _ablog_step(f"stopping {unit.replace('.service', '')} on {nid}...")
                rc, _out, err = _run_ssh_cmd(
                    nodes[nid], f"systemctl --user stop {unit} || true", timeout=150.0
                )
                if rc != 0:
                    raise RuntimeError(f"stop {unit} on {nid} failed: {err[:200]}")
            _ablog_step("starting worker on sp1 (MSI Spark)...")
            rc, _out, err = _run_ssh_cmd(
                nodes["sp1"],
                "systemctl --user reset-failed dsv41-tf-rank1.service 2>/dev/null || true; "
                "systemctl --user start --no-block dsv41-tf-rank1.service",
                timeout=60.0,
            )
            if rc != 0:
                raise RuntimeError(f"worker start failed rc={rc}: {err[:200]}")
            _ablog_step("starting head on sp2 (ASUS Spark)...")
            rc, _out, err = _run_ssh_cmd(
                nodes["sp2"],
                "systemctl --user reset-failed dsv41-tf-rank0.service 2>/dev/null || true; "
                "systemctl --user start --no-block dsv41-tf-rank0.service",
                timeout=60.0,
            )
            if rc != 0:
                raise RuntimeError(f"head start failed rc={rc}: {err[:200]}")
            _wait_dsv41_tf_ready(nodes, enabled)
        else:
            _ablog_step(f"mode is {active_mode}; unit files updated, restart not needed")
        ok = True
        try:
            run_poll_once()
        except Exception:
            pass
        with MODE_LOCK:
            ABLIT_SWITCH["done"] = True
            ABLIT_SWITCH["result"] = enabled
            ABLIT_SWITCH["error"] = None
    except Exception as exc:
        with MODE_LOCK:
            ABLIT_SWITCH["done"] = True
            ABLIT_SWITCH["error"] = str(exc)[:300]
        _ablog_step(f"error: {exc}")
    finally:
        with MODE_LOCK:
            ABLIT_SWITCH["running"] = False
            if not ok and ABLIT_SWITCH.get("error") is None:
                ABLIT_SWITCH["error"] = "operation failed"


def poll_node(node: Dict[str, Any]) -> Dict[str, Any]:
    now_f = time.time()
    now_ts = int(now_f)
    nid = node["id"]
    lan_ip = (node.get("ip") or "").strip()
    ts_ip = (node.get("ts_ip") or "").strip()

    # Decide path order: prefer LAN, failover to Tailscale, periodically probe back to LAN
    pstate = NODE_PATH_STATE.get(nid) or {"via": "lan", "ts_since": 0.0}
    candidates: List[Tuple[str, str]] = []
    if pstate["via"] == "ts" and ts_ip and lan_ip and (now_f - pstate.get("ts_since", 0.0)) < 300:
        candidates = [("ts", ts_ip), ("lan", lan_ip)]
    else:
        if lan_ip:
            candidates.append(("lan", lan_ip))
        if ts_ip and ts_ip != lan_ip:
            candidates.append(("ts", ts_ip))

    result: Dict[str, Any] = {
        "id": nid,
        "name": node["name"],
        "hostname": node["hostname"],
        "ip": lan_ip or ts_ip,
        "ts_ip": ts_ip,
        "via": pstate["via"],
        "role": node["role"],
        "online": False,
        "ts": now_ts,
        "error": None,
        "uptime": "",
        "load": [None, None, None],
        "gpu": {
            "name": "NVIDIA GB10",
            "temp": None,
            "util": None,
            "power": None,
            "clock": None,
            "mem_mib": 0.0,
        },
        "cpu_temp": None,
        "cpu_pct": None,
        "memory": {
            "total_mib": None,
            "used_mib": None,
            "avail_mib": None,
            "swap_total_mib": None,
            "swap_used_mib": None,
        },
        "disk": {"used_gb": None, "total_gb": None, "used_pct": None},
        "containers": [],
        "workloads": [],
        "llm_metrics": None,
        "video_workflow": None,
        "cx7": None,
    }

    stdout = ""
    last_err = "No node IP configured"
    connected_via = None
    for via, target_ip in candidates:
        rc, out, err = _run_ssh_probe(node, target_ip, via)
        if rc == 0 and out:
            stdout = out
            connected_via = via
            break
        last_err = f"[{via}] {err}"

    if not connected_via:
        result["error"] = last_err
        return result

    if connected_via == "ts":
        if pstate.get("via") != "ts":
            NODE_PATH_STATE[nid] = {"via": "ts", "ts_since": now_f}
    else:
        NODE_PATH_STATE[nid] = {"via": "lan", "ts_since": 0.0}
    result["via"] = connected_via

    sec = parse_sections(stdout)
    result["online"] = True

    host_lines = [l.strip() for l in sec.get("HOST", []) if l.strip()]
    if len(host_lines) >= 1:
        result["hostname"] = host_lines[0]
    if len(host_lines) >= 2:
        result["uptime"] = host_lines[1].replace("up ", "")
    if len(host_lines) >= 3:
        parts = host_lines[2].split()
        if len(parts) >= 3:
            result["load"] = [safe_float(parts[0]), safe_float(parts[1]), safe_float(parts[2])]

    gpu_lines = [l.strip() for l in sec.get("GPU", []) if l.strip()]
    if gpu_lines:
        cols = [c.strip() for c in gpu_lines[0].split(",")]
        if len(cols) >= 5:
            result["gpu"]["name"] = cols[0] or "NVIDIA GB10"
            result["gpu"]["temp"] = safe_float(cols[1])
            result["gpu"]["util"] = safe_float(cols[2])
            result["gpu"]["power"] = safe_float(cols[3])
            result["gpu"]["clock"] = safe_float(cols[4])

    gpu_apps: Dict[int, float] = {}
    for line in sec.get("GPU_APPS", []):
        line = line.strip()
        if not line:
            continue
        cols = [c.strip() for c in line.split(",")]
        if len(cols) >= 3:
            try:
                pid = int(cols[0])
                mib = safe_float(cols[2]) or 0.0
                gpu_apps[pid] = gpu_apps.get(pid, 0.0) + mib
            except ValueError:
                pass
    result["gpu"]["mem_mib"] = round(sum(gpu_apps.values()), 1)

    for line in sec.get("MEM", []):
        parts = line.split()
        if not parts:
            continue
        if parts[0].startswith("Mem:") and len(parts) >= 7:
            result["memory"]["total_mib"] = safe_float(parts[1])
            result["memory"]["used_mib"] = safe_float(parts[2])
            result["memory"]["avail_mib"] = safe_float(parts[6])
        elif parts[0].startswith("Swap:") and len(parts) >= 4:
            result["memory"]["swap_total_mib"] = safe_float(parts[1])
            result["memory"]["swap_used_mib"] = safe_float(parts[2])

    disk_lines = [l.strip() for l in sec.get("DISK", []) if l.strip()]
    if disk_lines:
        parts = disk_lines[0].split()
        if len(parts) >= 5:
            result["disk"]["total_gb"] = safe_float(parts[1].rstrip("G"))
            result["disk"]["used_gb"] = safe_float(parts[2].rstrip("G"))
            result["disk"]["used_pct"] = safe_float(parts[4].rstrip("%"))

    temps = []
    for line in sec.get("THERMAL", []):
        v = safe_float(line)
        if v is not None and v > 0:
            c = v / 1000.0 if v > 200 else v
            if 10.0 <= c <= 120.0:
                temps.append(c)
    if temps:
        result["cpu_temp"] = round(max(temps), 1)

    cpu_lines = [l.strip() for l in sec.get("CPU", []) if l.strip()]
    cpu_ticks = parse_proc_stat_cpu(cpu_lines[0]) if cpu_lines else []
    if cpu_ticks:
        prev_cpu = NODE_CPU_PREV.get(nid)
        if prev_cpu and 0.0 < (now_f - prev_cpu.get("ts", 0.0)) <= 900.0:
            prev_ticks = prev_cpu.get("ticks") or []
            width = min(8, len(cpu_ticks), len(prev_ticks))
            if width >= 5:
                deltas = [cpu_ticks[i] - prev_ticks[i] for i in range(width)]
                if all(v >= 0 for v in deltas):
                    total = sum(deltas)
                    idle = deltas[3] + (deltas[4] if width > 4 else 0)
                    if total > 0:
                        result["cpu_pct"] = round(max(0.0, min(100.0, 100.0 * (total - idle) / total)), 1)
        NODE_CPU_PREV[nid] = {"ts": now_f, "ticks": cpu_ticks}

    cx7_ifaces: List[Dict[str, Any]] = []
    cx7_cur_map: Dict[str, Tuple[int, int]] = {}
    ib_cur_map: Dict[str, Tuple[int, int]] = {}
    prev_cx7 = NODE_CX7_PREV.get(nid)
    dt_cx7 = (now_f - prev_cx7.get("ts", 0.0)) if prev_cx7 else 0.0
    prev_if_map = (prev_cx7.get("ifaces") or {}) if prev_cx7 else {}
    prev_ib = NODE_IB_PREV.get(nid)
    dt_ib = (now_f - prev_ib.get("ts", 0.0)) if prev_ib else 0.0
    prev_ib_map = (prev_ib.get("guids") or {}) if prev_ib else {}
    total_rx_bytes = 0
    total_tx_bytes = 0
    total_rx_bps = 0.0
    total_tx_bps = 0.0
    have_any_bps = False
    ib_rx_bytes = 0
    ib_tx_bytes = 0
    ib_rx_bps = 0.0
    ib_tx_bps = 0.0
    have_ib_bps = False
    up_count = 0
    max_speed_mbps = 0
    total_speed_mbps = 0
    for line in sec.get("CX7", []):
        parts = line.split()
        if len(parts) < 4:
            continue
        if parts[0] == "IB":
            # Deduplicate Socket-Direct dual-PCIe-domain HCAs sharing one sys_image_guid
            guid = parts[1].strip()
            try:
                irx = int(parts[2]) * 4
                itx = int(parts[3]) * 4
            except ValueError:
                continue
            prev_pair = ib_cur_map.get(guid)
            if prev_pair is None:
                ib_cur_map[guid] = (irx, itx)
            else:
                ib_cur_map[guid] = (max(prev_pair[0], irx), max(prev_pair[1], itx))
            continue
        if len(parts) < 5:
            continue
        ifname = parts[0].strip()
        ifstate = parts[1].strip().lower()
        try:
            spd = int(parts[2])
        except ValueError:
            spd = 0
        if spd < 0:
            spd = 0
        try:
            rx_b = int(parts[3])
            tx_b = int(parts[4])
        except ValueError:
            continue
        ip4 = "" if len(parts) < 6 or parts[5] == "-" else parts[5].strip()
        cx7_cur_map[ifname] = (rx_b, tx_b)
        rx_bps: Optional[float] = None
        tx_bps: Optional[float] = None
        if 0.0 < dt_cx7 <= 900.0 and ifname in prev_if_map:
            prx, ptx = prev_if_map[ifname]
            if rx_b >= prx and tx_b >= ptx:
                rx_bps = round((rx_b - prx) / dt_cx7, 1)
                tx_bps = round((tx_b - ptx) / dt_cx7, 1)
                total_rx_bps += rx_bps
                total_tx_bps += tx_bps
                have_any_bps = True
        total_rx_bytes += rx_b
        total_tx_bytes += tx_b
        if ifstate == "up":
            up_count += 1
            if spd > max_speed_mbps:
                max_speed_mbps = spd
            total_speed_mbps += spd
        cx7_ifaces.append(
            {
                "name": ifname,
                "state": ifstate,
                "speed_mbps": spd,
                "ip": ip4,
                "rx_bytes": rx_b,
                "tx_bytes": tx_b,
                "rx_bps": rx_bps,
                "tx_bps": tx_bps,
            }
        )
    if ib_cur_map:
        for guid, (irx, itx) in ib_cur_map.items():
            ib_rx_bytes += irx
            ib_tx_bytes += itx
            if 0.0 < dt_ib <= 900.0 and guid in prev_ib_map:
                pirx, pitx = prev_ib_map[guid]
                if irx >= pirx and itx >= pitx:
                    ib_rx_bps += (irx - pirx) / dt_ib
                    ib_tx_bps += (itx - pitx) / dt_ib
                    have_ib_bps = True
        NODE_IB_PREV[nid] = {"ts": now_f, "guids": ib_cur_map}
    if cx7_ifaces:
        cx7_ifaces.sort(key=lambda x: x["name"])
        NODE_CX7_PREV[nid] = {"ts": now_f, "ifaces": cx7_cur_map}
        use_ib_bytes = ib_rx_bytes > total_rx_bytes or ib_tx_bytes > total_tx_bytes
        use_ib_bps = have_ib_bps and (not have_any_bps or (ib_rx_bps + ib_tx_bps) > (total_rx_bps + total_tx_bps))
        eff_rx_bps = round(ib_rx_bps, 1) if use_ib_bps else (round(total_rx_bps, 1) if have_any_bps else None)
        eff_tx_bps = round(ib_tx_bps, 1) if use_ib_bps else (round(total_tx_bps, 1) if have_any_bps else None)
        result["cx7"] = {
            "ifaces": cx7_ifaces,
            "up_count": up_count,
            "max_speed_mbps": max_speed_mbps,
            "total_speed_mbps": total_speed_mbps,
            "rx_bytes": max(total_rx_bytes, ib_rx_bytes) if use_ib_bytes else total_rx_bytes,
            "tx_bytes": max(total_tx_bytes, ib_tx_bytes) if use_ib_bytes else total_tx_bytes,
            "rx_bps": eff_rx_bps,
            "tx_bps": eff_tx_bps,
            "source": "roce" if (use_ib_bps or (use_ib_bytes and not have_any_bps)) else "netdev",
            "rdma_rx_bps": round(ib_rx_bps, 1) if have_ib_bps else None,
            "rdma_tx_bps": round(ib_tx_bps, 1) if have_ib_bps else None,
        }

    containers: List[Dict[str, Any]] = []
    for line in sec.get("DOCKER", []):
        if not line.strip():
            continue
        parts = line.split("\t")
        if len(parts) >= 4:
            containers.append(
                {
                    "name": parts[0].strip(),
                    "image": parts[1].strip(),
                    "status": parts[2].strip(),
                    "running_for": parts[3].strip(),
                }
            )
    result["containers"] = containers

    procs: List[Dict[str, Any]] = []
    for line in sec.get("PROCS", [])[1:]:
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 5)
        if len(parts) < 6:
            continue
        try:
            procs.append(
                {
                    "pid": int(parts[0]),
                    "pcpu": float(parts[1]),
                    "pmem": float(parts[2]),
                    "rss_mib": float(parts[3]) / 1024.0,
                    "etime": parts[4],
                    "args": parts[5],
                }
            )
        except ValueError:
            continue

    result["workloads"] = detect_workloads(node["id"], procs, containers, gpu_apps)
    kv_cfg: Dict[str, int] = {}
    for line in sec.get("LLM_KV", []):
        line = line.strip()
        if line.startswith("TF_DSV41_CONTEXT="):
            v = safe_float(line.split("=", 1)[1])
            if v is not None and v > 0:
                kv_cfg["context"] = int(v)
        elif line.startswith("TF_DSV41_POOL_TOKENS="):
            v = safe_float(line.split("=", 1)[1])
            if v is not None and v > 0:
                kv_cfg["pool_tokens"] = int(v)
    llm_workloads = [w for w in result["workloads"] if w["category"] == "llm"]
    has_local_llm = bool(llm_workloads)
    primary_llm_meta = next((w.get("meta") for w in llm_workloads if isinstance(w.get("meta"), dict)), None)
    result["llm_metrics"] = (
        parse_vllm_metrics(node["id"], sec.get("VLLM_METRICS", []), now_f, kv_cfg, workload_meta=primary_llm_meta)
        if has_local_llm
        else None
    )
    vw = parse_video_workflow(sec.get("STUDIO_JOBS", []), sec.get("COMFY_INSTANCES", []), gpu_apps)
    result["video_workflow"] = vw

    # Enrich ComfyUI workload entries with live workflow/model details
    if vw and vw.get("instances"):
        inst_by_port = {str(i["port"]): i for i in vw["instances"]}
        for w in result["workloads"]:
            if w.get("engine") == "ComfyUI":
                m_p = re.search(r":(\d+)", w.get("title") or "")
                inst = inst_by_port.get(m_p.group(1)) if m_p else None
                if inst:
                    w["title"] = f"ComfyUI (:{inst['port']} · {inst['label']})"
                    cur = inst.get("current")
                    if inst["active"] and cur:
                        parts = [f"RUNNING · {cur['workflow_name']}"]
                        if cur.get("res_desc"):
                            parts.append(cur["res_desc"])
                        if cur.get("step_at") is not None and cur.get("step_of"):
                            parts.append(f"step {cur['step_at']}/{cur['step_of']}")
                        w["detail"] = " · ".join(parts)
                    elif cur:
                        parts = [f"Idle · last: {cur['workflow_name']}"]
                        if cur.get("res_desc"):
                            parts.append(cur["res_desc"])
                        w["detail"] = " · ".join(parts)
                    elif inst.get("workflows"):
                        w["detail"] = "Idle · workflows: " + ", ".join(inst["workflows"][:3])
                    else:
                        w["detail"] = f"Idle · ComfyUI v{inst['version']}" if inst.get("version") else "Idle"
    try:
        fp_lines = [l for l in sec.get("FITQ_PROC", []) if l.strip()]
        result["_fitq_proc"] = json.loads(fp_lines[-1]) if fp_lines else {"tmux": [], "procs": []}
    except Exception:
        result["_fitq_proc"] = {"tmux": [], "procs": []}
    try:
        fw_lines = [l for l in sec.get("FITQ_WORK", []) if l.strip()]
        parsed_fw = json.loads(fw_lines[-1]) if fw_lines else {}
        if isinstance(parsed_fw, dict) and parsed_fw.get("work_dir"):
            result["_fitq_work"] = parsed_fw
    except Exception:
        pass
    return result


# --- VPS + ASUS router probes ---

def _run_ssh_probe_plain(host: str, user: str, cmd: str, timeout: float = 14.0, mux_key: str = "") -> Tuple[int, str, str]:
    """Run a read-only SSH probe. Forced-command keys; muxing is optional (VPS)."""
    base_cmd = [
        "ssh", "-T",
        "-o", "BatchMode=yes",
        "-o", "PreferredAuthentications=publickey",
        "-o", "ConnectTimeout=5",
        "-o", "StrictHostKeyChecking=accept-new",
        "-o", "LogLevel=ERROR",
        "-o", "IdentitiesOnly=yes",
        "-o", "ServerAliveInterval=10",
        "-o", "ServerAliveCountMax=2",
        "-i", SSH_KEY,
    ]
    sock = ""
    if mux_key:
        sock = os.path.join(SSH_MUX_DIR, f"sm-{re.sub(r'[^a-zA-Z0-9_-]', '_', mux_key)}.sock")
        base_cmd += ["-o", "ControlMaster=auto", "-o", f"ControlPath={sock}", "-o", "ControlPersist=300"]
    else:
        base_cmd += ["-o", "ControlMaster=no", "-o", "ControlPath=none"]
    base_cmd += [f"{user}@{host}", cmd]

    attempts = 2 if mux_key else 1
    last = (255, "", "SSH probe failed")
    for attempt in range(attempts):
        try:
            proc = subprocess.run(
                base_cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                timeout=timeout,
            )
            if proc.returncode == 0:
                return 0, proc.stdout, ""
            err = (proc.stderr or "SSH connection failed").strip()
            last = (proc.returncode, proc.stdout or "", err[:200])
        except subprocess.TimeoutExpired:
            last = (255, "", "SSH probe timed out")
        except Exception as exc:
            last = (255, "", str(exc)[:200])
        if mux_key and attempt == 0:
            try:
                if sock and os.path.exists(sock):
                    os.unlink(sock)
            except OSError:
                pass
            continue
    return last


def _opt_int(d: Dict[str, Any], key: str) -> Optional[int]:
    raw = str(d.get(key, "") or "").strip()
    if not raw:
        return None
    try:
        return int(float(raw))
    except Exception:
        return None


def _parse_kv_sections(raw: str) -> Dict[str, Dict[str, str]]:
    sections: Dict[str, Dict[str, str]] = {}
    current: Optional[str] = None
    for line in (raw or "").splitlines():
        s = line.strip()
        if s.startswith("===") and s.endswith("===") and len(s) > 6:
            current = s.strip("=").strip()
            sections.setdefault(current, {})
            continue
        if current is None or "=" not in s:
            continue
        key, val = s.split("=", 1)
        sections[current][key.strip()] = val.strip()
    return sections


def _counter_delta(prev: Optional[int], cur: Optional[int]) -> Optional[int]:
    if prev is None or cur is None:
        return None
    d = cur - prev
    return d if d >= 0 else None


def _classify_route_hop(ip: str) -> Dict[str, str]:
    """Classify a traceroute hop IP into carrier label, region, and route kind."""
    if not ip or ip == "*":
        return {"carrier": "No response", "region": "", "kind": "timeout"}
    s = ip.strip().lower()
    if (s.startswith("192.168.") or s.startswith("10.") or s.startswith("100.64.")
            or s.startswith("fe80:") or s.startswith("127.")):
        return {"carrier": "Local / LAN", "region": "Home", "kind": "local"}
    # China Unicom (AS4837 / Beijing)
    if (s.startswith("2408:8000:") or s.startswith("2408:820") or s.startswith("219.158.")
            or s.startswith("114.241.") or s.startswith("125.33.") or s.startswith("124.65.")
            or s.startswith("221.216.") or s.startswith("61.148.") or s.startswith("61.49.")):
        return {"carrier": "China Unicom AS4837", "region": "China", "kind": "cn"}
    if s.startswith("202.97.") or s.startswith("240e:"):
        return {"carrier": "China Telecom", "region": "China", "kind": "cn"}
    if s.startswith("221.183.") or s.startswith("2409:"):
        return {"carrier": "China Mobile", "region": "China", "kind": "cn"}
    # US / Trans-Pacific detour carriers
    if s.startswith("62.115.") or s.startswith("213.248.") or s.startswith("2001:2000:"):
        return {"carrier": "Arelion (Twelve99) AS1299", "region": "US Detour", "kind": "detour"}
    if s.startswith("2001:470:") or s.startswith("72.52.") or s.startswith("184.105.") or s.startswith("216.66."):
        return {"carrier": "Hurricane Electric AS6939", "region": "US Detour", "kind": "detour"}
    if s.startswith("154.54.") or s.startswith("38.") or s.startswith("2001:550:"):
        return {"carrier": "Cogent AS174", "region": "US Detour", "kind": "detour"}
    if s.startswith("4.68.") or s.startswith("4.69."):
        return {"carrier": "Lumen / Level3", "region": "US Detour", "kind": "detour"}
    # Direct Korea ISPs
    if s.startswith("112.174.") or s.startswith("211.233.") or s.startswith("1.208.") or s.startswith("211.40."):
        return {"carrier": "KT Kornet AS4766", "region": "Korea", "kind": "direct"}
    if s.startswith("1.213.") or s.startswith("203.233.") or s.startswith("165.243.") or s.startswith("210.114."):
        return {"carrier": "LG U+ / Boranet AS3786", "region": "Korea", "kind": "direct"}
    if s.startswith("210.180.") or s.startswith("115.68.") or s.startswith("211.115."):
        return {"carrier": "SK Broadband AS9318", "region": "Korea", "kind": "direct"}
    # International APAC transit
    if s.startswith("129.250.") or s.startswith("2001:218:") or s.startswith("61.251."):
        return {"carrier": "NTT Global AS2914", "region": "JP / KR", "kind": "intl"}
    if s.startswith("63.218.") or s.startswith("2400:8800:"):
        return {"carrier": "PCCW Global AS3491", "region": "APAC", "kind": "intl"}
    if s.startswith("2403:e800:"):
        return {"carrier": "Vultr / APAC Transit", "region": "APAC", "kind": "intl"}
    # Vultr Seoul
    if s.startswith("169.254."):
        return {"carrier": "Vultr Gateway", "region": "Seoul KR", "kind": "vps"}
    if (s.startswith("158.247.") or s.startswith("141.164.") or s.startswith("45.76.")
            or s.startswith("45.32.") or s.startswith("2001:19f0:") or s.startswith("2401:c080:")):
        return {"carrier": "Vultr Seoul AS20473", "region": "Seoul KR", "kind": "vps"}
    return {"carrier": "Transit", "region": "", "kind": "transit"}


def _parse_traceroute_b64(b64_str: str) -> Dict[str, Any]:
    """Decode base64 traceroute output into structured, carrier-annotated hops."""
    if not b64_str:
        return {"hops": [], "carriers": [], "detour_carriers": [], "max_jump": None, "responded": 0, "total": 0}
    try:
        raw = base64.b64decode(b64_str).decode("utf-8", "replace")
    except Exception:
        return {"hops": [], "carriers": [], "detour_carriers": [], "max_jump": None, "responded": 0, "total": 0}
    hops: List[Dict[str, Any]] = []
    for line in raw.splitlines():
        m = re.match(r"^\s*(\d+)\s+(.*)$", line)
        if not m:
            continue
        hop_num = int(m.group(1))
        rest = m.group(2).strip()
        if not rest or rest.startswith("*"):
            hops.append({"hop": hop_num, "ip": "*", "ms": None, "delta_ms": None,
                         "carrier": "No response", "region": "", "kind": "timeout"})
            continue
        ip_m = re.search(r"([0-9a-fA-F:]*:[0-9a-fA-F:]+|\d+\.\d+\.\d+\.\d+)", rest)
        ms_m = re.search(r"(\d+(?:\.\d+)?)\s*ms", rest)
        ip = ip_m.group(1) if ip_m else "*"
        ms = round(float(ms_m.group(1)), 1) if ms_m else None
        cls = _classify_route_hop(ip)
        hops.append({
            "hop": hop_num, "ip": ip, "ms": ms, "delta_ms": None,
            "carrier": cls["carrier"], "region": cls["region"], "kind": cls["kind"],
        })
    # Trim trailing consecutive timeout hops so the UI stays compact
    while hops and hops[-1]["kind"] == "timeout":
        hops.pop()
    prev_ms: Optional[float] = None
    max_jump: Optional[Dict[str, Any]] = None
    carriers: List[str] = []
    detour_carriers: List[str] = []
    responded = 0
    for h in hops:
        if h["kind"] != "timeout":
            responded += 1
            c = h["carrier"]
            if c not in ("No response", "Local / LAN") and (not carriers or carriers[-1] != c):
                carriers.append(c)
            if h["kind"] == "detour" and c not in detour_carriers:
                detour_carriers.append(c)
        if h["ms"] is not None:
            if prev_ms is not None:
                delta = round(h["ms"] - prev_ms, 1)
                h["delta_ms"] = delta
                if max_jump is None or delta > max_jump["delta_ms"]:
                    max_jump = {"hop": h["hop"], "ip": h["ip"], "carrier": h["carrier"],
                                "ms": h["ms"], "delta_ms": delta}
            prev_ms = h["ms"]
    return {
        "hops": hops,
        "carriers": carriers,
        "detour_carriers": detour_carriers,
        "max_jump": max_jump,
        "responded": responded,
        "total": len(hops),
    }


def _route_verdict(ping_ms: Optional[float], outbound: Dict[str, Any], ret: Dict[str, Any]) -> Dict[str, Any]:
    detours = list(dict.fromkeys((outbound.get("detour_carriers") or []) + (ret.get("detour_carriers") or [])))
    if detours or (ping_ms is not None and ping_ms >= 150.0):
        reason = ("Return/transit detour via " + ", ".join(detours)) if detours else f"High RTT ({ping_ms:.0f} ms) indicates non-direct routing"
        return {"status": "detour", "label": "US DETOUR" if detours else "HIGH RTT DETOUR", "reason": reason, "detour_carriers": detours}
    if ping_ms is not None and ping_ms >= 90.0:
        return {"status": "elevated", "label": "INDIRECT", "reason": f"Elevated RTT ({ping_ms:.0f} ms)", "detour_carriers": []}
    if ping_ms is not None:
        return {"status": "direct", "label": "DIRECT", "reason": f"Direct regional path ({ping_ms:.0f} ms)", "detour_carriers": []}
    return {"status": "unknown", "label": "PROBING", "reason": "Waiting for route trace", "detour_carriers": []}


def _fancyss_proto_name(node_type: str, node_name: str) -> str:
    t = str(node_type or "").strip()
    n = str(node_name or "").lower()
    if t == "8" or "hy2" in n or "hysteria" in n:
        return "Hysteria2"
    if t == "5" or "vless" in n or "reality" in n:
        return "VLESS"
    if t == "3" or "vmess" in n:
        return "VMess"
    if t == "4" or "trojan" in n:
        return "Trojan"
    if t == "0" or "ss" in n:
        return "Shadowsocks"
    return "Proxy"


def poll_vps() -> Dict[str, Any]:
    now = time.time()
    ts = int(now)
    result: Dict[str, Any] = {
        "id": "vps",
        "ts": ts,
        "online": False,
        "error": None,
        "hostname": "",
        "os": str(VPS_CFG.get("os") or ""),
        "kernel": "",
        "uptime_s": None,
        "load": [None, None, None],
        "nproc": None,
        "cpu_pct": None,
        "memory": {
            "total_kb": None, "used_kb": None, "avail_kb": None, "free_kb": None,
            "swap_total_kb": None, "swap_used_kb": None,
        },
        "disk": {
            "size_b": None, "used_b": None, "avail_b": None, "used_pct": None,
            "inodes_used": None, "inodes_total": None, "inodes_pct": None,
            "read_bps": None, "write_bps": None,
        },
        "net": {
            "iface": str(VPS_CFG.get("iface") or ""),
            "rx_bps": None, "tx_bps": None, "rx_bytes": None, "tx_bytes": None,
            "rx_packets": None, "tx_packets": None, "rx_errs": None, "tx_errs": None,
            "rx_drops": None, "tx_drops": None,
        },
        "xray": {
            "state": "unknown", "sub": "", "running": False, "restarts": None,
            "pid": None, "started_ts": None, "uptime_s": None, "rss_kb": None,
            "cpu_pct": None, "conns": None, "conns_v6": None, "listen": None,
            "listen_8443": None, "out_conns_v4": None, "out_conns_v6": None,
            "dns_errs_1h": None, "dial_timeouts_1h": None,
        },
        "security": _empty_security(),
        "route_return": {"ts": None, "v4": None, "v6": None},
        "egress_probes": {"ts": None, "targets": []},
    }
    host = str(VPS_CFG.get("ssh_host") or VPS_CFG.get("ip") or "").strip()
    user = str(VPS_CFG.get("ssh_user") or "monitor").strip()
    if not host:
        result["error"] = "VPS probe host not configured"
        return result

    rc, out, err = _run_ssh_probe_plain(host, user, VPS_PROBE_CMD, timeout=14.0, mux_key="vps-monitor")
    if rc != 0 or not out.strip():
        result["error"] = err or "VPS SSH probe failed"
        return result

    kv = _parse_kv_sections(out)
    h = kv.get("HOST", {})
    m = kv.get("MEM", {})
    d = kv.get("DISK", {})
    n = kv.get("NET", {})
    x = kv.get("XRAY", {})

    now_ts = _opt_int(h, "NOW_S") or ts
    result["online"] = True
    result["hostname"] = h.get("HOSTNAME") or str(VPS_CFG.get("hostname") or "")
    result["os"] = h.get("OS") or result["os"]
    result["kernel"] = h.get("KERNEL") or ""
    result["uptime_s"] = _opt_int(h, "UPTIME_S")
    result["nproc"] = _opt_int(h, "NPROC") or 1
    load_parts = (h.get("LOAD") or "").split()
    result["load"] = [safe_float(v) for v in (load_parts + ["", "", ""])[:3]]

    mem_total = _opt_int(m, "TOTAL_KB") or 0
    mem_avail = _opt_int(m, "AVAIL_KB")
    if mem_avail is None:
        mem_avail = _opt_int(m, "FREE_KB")
    mem_used = max(0, mem_total - mem_avail) if (mem_total and mem_avail is not None) else None
    swap_total = _opt_int(m, "SWAP_TOTAL_KB") or 0
    swap_free = _opt_int(m, "SWAP_FREE_KB")
    swap_used = max(0, swap_total - swap_free) if (swap_total and swap_free is not None) else None
    result["memory"] = {
        "total_kb": mem_total or None,
        "used_kb": mem_used,
        "avail_kb": mem_avail,
        "free_kb": _opt_int(m, "FREE_KB"),
        "swap_total_kb": swap_total or None,
        "swap_used_kb": swap_used,
    }

    size_b = _opt_int(d, "SIZE_B")
    used_b = _opt_int(d, "USED_B")
    result["disk"].update({
        "size_b": size_b,
        "used_b": used_b,
        "avail_b": _opt_int(d, "AVAIL_B"),
        "used_pct": safe_float(d.get("USED_PCT", "")),
        "inodes_used": _opt_int(d, "INODES_USED"),
        "inodes_total": _opt_int(d, "INODES_TOTAL"),
        "inodes_pct": safe_float(d.get("INODES_PCT", "")),
    })

    iface = n.get("IFACE") or result["net"]["iface"] or "eth0"
    rx_bytes = _opt_int(n, "RX_BYTES")
    tx_bytes = _opt_int(n, "TX_BYTES")
    result["net"].update({
        "iface": iface,
        "rx_bytes": rx_bytes,
        "tx_bytes": tx_bytes,
        "rx_packets": _opt_int(n, "RX_PACKETS"),
        "tx_packets": _opt_int(n, "TX_PACKETS"),
        "rx_errs": _opt_int(n, "RX_ERRS"),
        "tx_errs": _opt_int(n, "TX_ERRS"),
        "rx_drops": _opt_int(n, "RX_DROPS"),
        "tx_drops": _opt_int(n, "TX_DROPS"),
    })

    active_since = _opt_int(x, "ACTIVE_SINCE")
    pid = _opt_int(x, "PID") or 0
    listen_443 = _opt_int(x, "LISTEN_443") or 0
    rss_kb = _opt_int(x, "RSS_KB")
    if rss_kb is None:
        unit_mem = _opt_int(x, "UNIT_MEM_BYTES")
        if unit_mem and unit_mem > 0:
            rss_kb = unit_mem // 1024
    state = x.get("ACTIVE_STATE") or "unknown"
    result["xray"] = {
        "state": state,
        "sub": x.get("SUB_STATE") or "",
        "running": state == "active" and pid > 0 and (listen_443 > 0 or (_opt_int(x, "LISTEN_8443") or 0) > 0),
        "restarts": _opt_int(x, "NRESTARTS"),
        "pid": pid or None,
        "started_ts": active_since,
        "uptime_s": max(0, now_ts - active_since) if active_since else None,
        "rss_kb": rss_kb,
        "cpu_pct": None,
        "conns": _opt_int(x, "CONNS_443"),
        "conns_v6": _opt_int(x, "CONNS_443_V6"),
        "listen": listen_443,
        "listen_8443": _opt_int(x, "LISTEN_8443"),
        "out_conns_v4": _opt_int(x, "OUT_CONNS_V4"),
        "out_conns_v6": _opt_int(x, "OUT_CONNS_V6"),
        "dns_errs_1h": _opt_int(x, "DNS_ERRS_1H"),
        "dial_timeouts_1h": _opt_int(x, "DIAL_TIMEOUTS_1H"),
    }

    # --- SSH scanner + Fail2ban section (from the probe's SECURITY block) ---
    sec = kv.get("SECURITY", {})
    if sec:
        sec_out = _empty_security()
        sec_out["available"] = True
        ssh_out = sec_out["ssh"]
        f2b_out = sec_out["fail2ban"]
        ssh_out["events_1h"] = _opt_int(sec, "SSH_EVENTS_1H") or 0
        ssh_out["events_24h"] = _opt_int(sec, "SSH_EVENTS_24H") or 0
        ssh_out["ips_1h"] = _opt_int(sec, "SSH_IPS_1H") or 0
        ssh_out["ips_24h"] = _opt_int(sec, "SSH_IPS_24H") or 0
        ssh_out["users_24h"] = _opt_int(sec, "SSH_USERS_24H") or 0
        ssh_out["ufw_1h"] = _opt_int(sec, "SSH_UFW_1H") or 0
        ssh_out["ufw_24h"] = _opt_int(sec, "SSH_UFW_24H") or 0
        ssh_out["ufw_ips_24h"] = _opt_int(sec, "SSH_UFW_IPS_24H") or 0
        ssh_out["sshd_fail_1h"] = _opt_int(sec, "SSH_SSHD_FAIL_1H") or 0
        ssh_out["sshd_fail_24h"] = _opt_int(sec, "SSH_SSHD_FAIL_24H") or 0
        ssh_out["accepted_24h"] = _opt_int(sec, "SSH_ACCEPTED_24H") or 0
        ssh_out["posture"] = {
            "mode": str(sec.get("SSH_POSTURE_MODE") or ""),
            "public_closed": sec.get("SSH_PUBLIC_CLOSED") == "1",
            "key_only": sec.get("SSH_KEY_ONLY") == "1",
            "ts_ip": str(sec.get("SSH_TS_IP") or VPS_CFG.get("ts_ip") or ""),
            "allow_users": [u.strip() for u in str(sec.get("SSH_ALLOW_USERS") or "").split(",") if u.strip()],
            "max_tries": _opt_int(sec, "SSH_MAX_TRIES"),
        }

        def _json_val(key: str, fallback: Any) -> Any:
            try:
                v = json.loads(sec.get(key) or "")
            except Exception:
                return fallback
            return v if isinstance(v, type(fallback)) else fallback

        for item in _json_val("SSH_ACCEPTED_BY_SRC", []):
            if isinstance(item, list) and len(item) >= 4:
                try:
                    ssh_out["accepted_by_src"].append({
                        "user": str(item[0]), "ip": str(item[1]),
                        "count": int(item[2] or 0), "last_ts": int(item[3] or 0),
                    })
                except Exception:
                    pass
        for item in _json_val("SSH_ACTIVE_SESSIONS", []):
            if isinstance(item, list) and len(item) >= 2:
                try:
                    ssh_out["active_sessions"].append({
                        "user": str(item[0]), "ip": str(item[1]),
                        "since": str(item[2] if len(item) > 2 else ""),
                    })
                except Exception:
                    pass

        for item in _json_val("SSH_TOP_IPS", []):
            if isinstance(item, list) and len(item) >= 3:
                try:
                    ssh_out["top_ips"].append({
                        "ip": str(item[0]),
                        "events": int(item[1] or 0),
                        "last_ts": int(item[2] or 0),
                        "users": [u for u in str(item[3] if len(item) > 3 else "").split(",") if u],
                        "kinds": [k for k in str(item[4] if len(item) > 4 else "").split(",") if k],
                    })
                except Exception:
                    pass
        for item in _json_val("SSH_TOP_USERS", []):
            if isinstance(item, list) and len(item) >= 2:
                try:
                    ssh_out["top_users"].append({"user": str(item[0]), "count": int(item[1] or 0)})
                except Exception:
                    pass
        kinds = _json_val("SSH_KINDS", {})
        if isinstance(kinds, dict):
            ssh_out["kinds"] = {str(k): int(v or 0) for k, v in kinds.items()}

        f2b_out["active"] = (sec.get("F2B_ACTIVE") == "1")
        f2b_out["currently_failed"] = _opt_int(sec, "F2B_CURRENTLY_FAILED") or 0
        f2b_out["total_failed"] = _opt_int(sec, "F2B_TOTAL_FAILED") or 0
        f2b_out["currently_banned"] = _opt_int(sec, "F2B_CURRENTLY_BANNED") or 0
        f2b_out["total_banned"] = _opt_int(sec, "F2B_TOTAL_BANNED") or 0
        f2b_out["banned_ips"] = [str(x) for x in _json_val("F2B_BANNED", [])]
        f2b_out["maxretry"] = _opt_int(sec, "F2B_MAXRETRY")
        f2b_out["findtime_s"] = _opt_int(sec, "F2B_FINDTIME")
        f2b_out["bantime_s"] = _opt_int(sec, "F2B_BANTIME")
        f2b_out["bantime_max_s"] = _opt_int(sec, "F2B_BANTIME_MAX")
        recent = []
        for item in _json_val("F2B_RECENT", []):
            if isinstance(item, list) and len(item) >= 3:
                try:
                    recent.append({"ts": int(item[0] or 0), "action": str(item[1]), "ip": str(item[2])})
                except Exception:
                    pass
        f2b_out["recent"] = recent
        f2b_out["log_bans"] = _opt_int(sec, "F2B_LOG_BAN_COUNT") or 0
        f2b_out["log_unbans"] = _opt_int(sec, "F2B_LOG_UNBAN_COUNT") or 0
        result["security"] = sec_out

    rt = kv.get("ROUTE", {})
    if rt:
        result["route_return"] = {
            "ts": _opt_int(rt, "ROUTE_TS"),
            "v4": _parse_traceroute_b64(rt.get("ROUTE_RET_V4_B64") or ""),
            "v6": _parse_traceroute_b64(rt.get("ROUTE_RET_V6_B64") or ""),
        }
        eg_targets = []
        if rt.get("EGRESS_PROBES"):
            try:
                parsed_eg = json.loads(rt["EGRESS_PROBES"])
                if isinstance(parsed_eg, list):
                    eg_targets = parsed_eg
            except Exception:
                pass
        result["egress_probes"] = {
            "ts": _opt_int(rt, "EGRESS_PROBE_TS"),
            "targets": eg_targets,
        }

    # Rates from counter deltas
    prev = VPS_PREV_RAW
    dt = (now - prev.get("ts", 0.0)) if prev else 0.0
    if 0.0 < dt <= 900.0:
        cpu_raw = [int(float(v)) for v in (h.get("CPU_TICKS") or "").split() if re.match(r"^\d+(\.\d+)?$", v)]
        cpu_prev = prev.get("cpu_ticks") or []
        if len(cpu_raw) >= 5 and len(cpu_prev) >= 5:
            width = min(8, len(cpu_raw), len(cpu_prev))
            deltas = [cpu_raw[i] - cpu_prev[i] for i in range(width)]
            if all(v >= 0 for v in deltas):
                total = sum(deltas)
                idle = deltas[3] + (deltas[4] if width > 4 else 0)
                if total > 0:
                    result["cpu_pct"] = round(max(0.0, min(100.0, 100.0 * (total - idle) / total)), 1)

        read_s = _opt_int(d, "READ_SECTORS")
        write_s = _opt_int(d, "WRITE_SECTORS")
        dr = _counter_delta(prev.get("read_sectors"), read_s)
        dw = _counter_delta(prev.get("write_sectors"), write_s)
        if dr is not None and dw is not None:
            result["disk"]["read_bps"] = round(dr * 512.0 / dt, 1)
            result["disk"]["write_bps"] = round(dw * 512.0 / dt, 1)

        drx = _counter_delta(prev.get("rx_bytes"), rx_bytes)
        dtx = _counter_delta(prev.get("tx_bytes"), tx_bytes)
        if drx is not None and dtx is not None:
            result["net"]["rx_bps"] = round(drx / dt, 1)
            result["net"]["tx_bps"] = round(dtx / dt, 1)

        proc_ticks = _opt_int(x, "PROC_TICKS")
        clk = _opt_int(h, "CLK_TCK") or 100
        pticks_prev = prev.get("proc_ticks")
        if proc_ticks is not None and pticks_prev is not None and proc_ticks >= pticks_prev:
            pct = 100.0 * (proc_ticks - pticks_prev) / float(clk) / dt
            result["xray"]["cpu_pct"] = round(max(0.0, min(100.0 * (result["nproc"] or 1), pct)), 1)

    VPS_PREV_RAW.clear()
    VPS_PREV_RAW.update({
        "ts": now,
        "cpu_ticks": [int(float(v)) for v in (h.get("CPU_TICKS") or "").split() if re.match(r"^\d+(\.\d+)?$", v)],
        "read_sectors": _opt_int(d, "READ_SECTORS"),
        "write_sectors": _opt_int(d, "WRITE_SECTORS"),
        "rx_bytes": rx_bytes,
        "tx_bytes": tx_bytes,
        "proc_ticks": _opt_int(x, "PROC_TICKS"),
    })
    return result


def _empty_security() -> Dict[str, Any]:
    return {
        "available": False,
        "ssh": {
            "events_1h": 0, "events_24h": 0, "ips_1h": 0, "ips_24h": 0, "users_24h": 0,
            "ufw_1h": 0, "ufw_24h": 0, "ufw_ips_24h": 0, "sshd_fail_1h": 0, "sshd_fail_24h": 0,
            "accepted_24h": 0, "accepted_by_src": [], "active_sessions": [],
            "posture": {"mode": "", "public_closed": False, "key_only": False, "ts_ip": "", "allow_users": [], "max_tries": None},
            "top_ips": [], "top_users": [], "kinds": {},
        },
        "fail2ban": {
            "active": False, "currently_failed": 0, "total_failed": 0,
            "currently_banned": 0, "total_banned": 0, "banned_ips": [],
            "maxretry": None, "findtime_s": None, "bantime_s": None, "bantime_max_s": None,
            "recent": [], "log_bans": 0, "log_unbans": 0,
        },
    }


def _parse_health_value(raw: Optional[str]) -> Optional[Dict[str, Any]]:
    if not raw:
        return None
    parts = str(raw).split()
    if not parts:
        return None
    ok = parts[0] == "1"
    code = None
    if len(parts) > 1:
        try:
            code = int(float(parts[1]))
        except Exception:
            code = None
    ms = safe_float(parts[2]) if len(parts) > 2 else None
    return {"ok": ok, "code": code, "ms": ms}


def poll_router() -> Dict[str, Any]:
    now = time.time()
    ts = int(now)
    result: Dict[str, Any] = {
        "id": "router",
        "ts": ts,
        "online": False,
        "error": None,
        "model": str(ROUTER_CFG.get("model") or ROUTER_CFG.get("name") or "ASUS Router"),
        "firmware": "",
        "uptime_s": None,
        "load": [None, None, None],
        "memory": {"total_kb": None, "used_kb": None, "avail_kb": None},
        "ping4_ms": None,
        "ping6_ms": None,
        "wan_v4": "",
        "wan_v6": "",
        "route_outbound": {"ts": None, "v4": None, "v6": None},
        "fancyss": {
            "enabled": False, "mode": "", "node_id": "", "node_name": "", "node_type": "",
            "node_proto": "", "node_server": "", "node_port": "", "node_cg": "",
            "failover_enable": False, "failover_strategy": "", "backup_id": "", "backup_name": "",
            "xray_running": False, "xray_pid": None,
            "health_age_s": None,
            "health": {"foreign4": None, "foreign6": None, "china": None},
        },
    }
    host = str(ROUTER_CFG.get("host") or "").strip()
    user = str(ROUTER_CFG.get("user") or "").strip()
    if not host or not user:
        result["error"] = "Router probe not configured"
        return result

    rc, out, err = _run_ssh_probe_plain(host, user, ROUTER_PROBE_CMD, timeout=14.0)
    if rc != 0 or not out.strip():
        result["error"] = err or "Router SSH probe failed"
        return result

    kv = _parse_kv_sections(out)
    r = kv.get("ROUTER", {})
    f = kv.get("FANCYSS", {})
    hl = kv.get("HEALTH", {})
    pg = kv.get("PING", {})
    rt = kv.get("ROUTE", {})

    mem_total = _opt_int(r, "MEM_TOTAL_KB") or 0
    mem_avail = _opt_int(r, "MEM_AVAIL_KB")
    mem_used = max(0, mem_total - mem_avail) if (mem_total and mem_avail is not None) else None
    load_parts = (r.get("LOAD") or "").split()
    node_name = f.get("NODE_NAME") or ""
    node_type = f.get("NODE_TYPE") or ""
    result.update({
        "online": True,
        "model": r.get("MODEL") or result["model"],
        "firmware": r.get("FIRMWARE") or "",
        "uptime_s": _opt_int(r, "UPTIME_S"),
        "load": [safe_float(v) for v in (load_parts + ["", "", ""])[:3]],
        "memory": {"total_kb": mem_total or None, "used_kb": mem_used, "avail_kb": mem_avail},
        "ping4_ms": safe_float(pg.get("PING4_MS", "")),
        "ping6_ms": safe_float(pg.get("PING6_MS", "")),
        "wan_v4": r.get("WAN_V4") or "",
        "wan_v6": r.get("WAN_V6") or "",
        "route_outbound": {
            "ts": _opt_int(rt, "ROUTE_TS"),
            "v4": _parse_traceroute_b64(rt.get("ROUTE_OUT_V4_B64") or ""),
            "v6": _parse_traceroute_b64(rt.get("ROUTE_OUT_V6_B64") or ""),
        },
        "fancyss": {
            "enabled": (f.get("ENABLE") or "") == "1",
            "mode": f.get("MODE") or "",
            "node_id": f.get("NODE_ID") or "",
            "node_name": node_name,
            "node_type": node_type,
            "node_proto": _fancyss_proto_name(node_type, node_name),
            "node_server": f.get("NODE_SERVER") or "",
            "node_port": f.get("NODE_PORT") or "",
            "node_cg": f.get("NODE_CG") or "",
            "failover_enable": (f.get("FAILOVER_ENABLE") or "") == "1",
            "failover_strategy": f.get("FAILOVER_STRATEGY") or "",
            "backup_id": f.get("BACKUP_ID") or "",
            "backup_name": f.get("BACKUP_NAME") or "",
            "xray_running": (f.get("XRAY_RUNNING") or "") == "1",
            "xray_pid": _opt_int(f, "XRAY_PID"),
            "health_age_s": safe_float(hl.get("HEALTH_AGE_S", "")),
            "health": {
                "foreign4": _parse_health_value(hl.get("HEALTH_FOREIGN4")),
                "foreign6": _parse_health_value(hl.get("HEALTH_FOREIGN6")),
                "china": _parse_health_value(hl.get("HEALTH_CHINA")),
            },
        },
    })
    return result


def persist_vps_sample() -> None:
    with STATE_LOCK:
        v = VPS_LIVE
        r = ROUTER_LIVE
    if not v:
        return
    ts = int(v.get("ts") or time.time())
    mem = v.get("memory") or {}
    disk = v.get("disk") or {}
    net = v.get("net") or {}
    xray = v.get("xray") or {}
    router_ok = bool(r and r.get("online"))
    f = (r or {}).get("fancyss") or {}
    health = f.get("health") or {}
    h4 = health.get("foreign4") or {}
    h6 = health.get("foreign6") or {}
    hc = health.get("china") or {}
    rmem = (r or {}).get("memory") or {}
    rload = (r or {}).get("load") or [None, None, None]
    sec = v.get("security") or {}
    ssh = sec.get("ssh") or {}
    f2b = sec.get("fail2ban") or {}

    row: Dict[str, Any] = {
        "ts": ts,
        "online": 1 if v.get("online") else 0,
        "cpu_pct": v.get("cpu_pct"),
        "load_1m": (v.get("load") or [None])[0],
        "mem_used_kb": mem.get("used_kb"),
        "mem_total_kb": mem.get("total_kb"),
        "mem_avail_kb": mem.get("avail_kb"),
        "swap_used_kb": mem.get("swap_used_kb"),
        "swap_total_kb": mem.get("swap_total_kb"),
        "disk_used_b": disk.get("used_b"),
        "disk_size_b": disk.get("size_b"),
        "disk_used_pct": disk.get("used_pct"),
        "disk_read_bps": disk.get("read_bps"),
        "disk_write_bps": disk.get("write_bps"),
        "net_rx_bps": net.get("rx_bps"),
        "net_tx_bps": net.get("tx_bps"),
        "net_rx_bytes": net.get("rx_bytes"),
        "net_tx_bytes": net.get("tx_bytes"),
        "xray_running": 1 if xray.get("running") else 0,
        "xray_restarts": xray.get("restarts"),
        "xray_conns": xray.get("conns"),
        "xray_conns_v6": xray.get("conns_v6"),
        "xray_cpu_pct": xray.get("cpu_pct"),
        "xray_rss_kb": xray.get("rss_kb"),
        "xray_uptime_s": xray.get("uptime_s"),
        "xray_dns_errs": xray.get("dns_errs_1h"),
        "router_online": 1 if router_ok else 0,
        "router_uptime_s": (r or {}).get("uptime_s"),
        "router_load_1m": rload[0] if rload else None,
        "router_mem_used_kb": rmem.get("used_kb"),
        "router_mem_total_kb": rmem.get("total_kb"),
        "ping4_ms": (r or {}).get("ping4_ms"),
        "ping6_ms": (r or {}).get("ping6_ms"),
        "fancyss_enabled": 1 if f.get("enabled") else 0,
        "fancyss_node_id": f.get("node_id") or "",
        "fancyss_node_name": f.get("node_name") or "",
        "fancyss_failover": 1 if f.get("failover_enable") else 0,
        "fancyss_backup_id": f.get("backup_id") or "",
        "fancyss_backup_name": f.get("backup_name") or "",
        "fancyss_health_age_s": f.get("health_age_s"),
        "health_foreign4_ok": 1 if h4.get("ok") else (0 if h4 else None),
        "health_foreign4_ms": h4.get("ms"),
        "health_foreign6_ok": 1 if h6.get("ok") else (0 if h6 else None),
        "health_foreign6_ms": h6.get("ms"),
        "health_china_ok": 1 if hc.get("ok") else (0 if hc else None),
        "health_china_ms": hc.get("ms"),
        "ssh_events_1h": ssh.get("events_1h"),
        "ssh_events_24h": ssh.get("events_24h"),
        "ssh_ips_1h": ssh.get("ips_1h"),
        "ssh_ips_24h": ssh.get("ips_24h"),
        "ssh_users_24h": ssh.get("users_24h"),
        "f2b_active": 1 if f2b.get("active") else 0,
        "f2b_currently_failed": f2b.get("currently_failed"),
        "f2b_total_failed": f2b.get("total_failed"),
        "f2b_currently_banned": f2b.get("currently_banned"),
        "f2b_total_banned": f2b.get("total_banned"),
    }
    cols = ", ".join(row.keys())
    marks = ", ".join(["?"] * len(row))
    with DB_WRITE_LOCK:
        conn = get_db()
        try:
            with conn:
                conn.execute(f"INSERT INTO vps_samples ({cols}) VALUES ({marks})", list(row.values()))
                if ts % 300 < POLL_INTERVAL:
                    conn.execute("DELETE FROM vps_samples WHERE ts < ?", (ts - RETENTION_DAYS * 86400,))
        finally:
            conn.close()


def run_vps_poll_once() -> None:
    global VPS_LAST_POLL_TS, VPS_LAST_DURATION_MS, VPS_POLL_IN_PROGRESS
    if not VPS_CFG:
        return
    with STATE_LOCK:
        if VPS_POLL_IN_PROGRESS:
            return
        VPS_POLL_IN_PROGRESS = True
    t0 = time.time()
    try:
        results: Dict[str, Dict[str, Any]] = {}

        def worker(key: str, fn: Any) -> None:
            try:
                results[key] = fn()
            except Exception as exc:
                results[key] = {
                    "id": key, "ts": int(time.time()), "online": False,
                    "error": str(exc)[:200],
                }

        threads = [threading.Thread(target=worker, args=("vps", poll_vps), daemon=True)]
        if ROUTER_CFG:
            threads.append(threading.Thread(target=worker, args=("router", poll_router), daemon=True))
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=16)
        with STATE_LOCK:
            if "vps" in results:
                VPS_LIVE.clear()
                VPS_LIVE.update(results["vps"])
            if "router" in results:
                ROUTER_LIVE.clear()
                ROUTER_LIVE.update(results["router"])
            VPS_LAST_POLL_TS = time.time()
            VPS_LAST_DURATION_MS = int(round((VPS_LAST_POLL_TS - t0) * 1000))
            VPS_METRICS_CACHE.clear()
        persist_vps_sample()
    finally:
        with STATE_LOCK:
            VPS_POLL_IN_PROGRESS = False


def build_vps_summary() -> Dict[str, Any]:
    now = time.time()
    with STATE_LOCK:
        vps = dict(VPS_LIVE) if VPS_LIVE else None
        router = dict(ROUTER_LIVE) if ROUTER_LIVE else None
        last_ts = int(VPS_LAST_POLL_TS)
        poll_ms = VPS_LAST_DURATION_MS
    if not vps:
        vps = {
            "id": "vps", "ts": 0, "online": False,
            "error": "Waiting for first VPS poll..." if VPS_CFG else "VPS probe not configured",
            "load": [None, None, None],
            "memory": {}, "disk": {}, "net": {},
            "xray": {"state": "unknown", "running": False},
            "security": _empty_security(),
        }
    if router is None and ROUTER_CFG:
        router = {"id": "router", "ts": 0, "online": False, "error": "Waiting for first router poll..."}

    monthly = float(VPS_CFG.get("monthly_usd") or 0.0)
    cap_hours = float(VPS_CFG.get("month_hours_cap") or 672.0)
    created_ts = int(VPS_CFG.get("created_ts") or 0)
    hourly = (monthly / cap_hours) if (monthly and cap_hours) else 0.0
    elapsed_h = max(0.0, (now - created_ts) / 3600.0) if created_ts else None
    accrued = (elapsed_h * hourly) if (elapsed_h is not None and hourly) else None
    cost = {
        "monthly_usd": monthly,
        "hourly_usd": round(hourly, 6) if hourly else None,
        "month_hours_cap": cap_hours,
        "created_ts": created_ts or None,
        "elapsed_hours": round(elapsed_h, 3) if elapsed_h is not None else None,
        "accrued_usd": round(accrued, 4) if accrued is not None else None,
        "estimated": True,
    }
    meta = {
        "name": str(VPS_CFG.get("name") or "Seoul VPS"),
        "provider": str(VPS_CFG.get("provider") or "Vultr"),
        "region": str(VPS_CFG.get("region") or ""),
        "plan": str(VPS_CFG.get("plan") or ""),
        "os": str(VPS_CFG.get("os") or ""),
        "ip": str(VPS_CFG.get("ip") or ""),
        "ipv6": str(VPS_CFG.get("ipv6") or ""),
        "iface": str(VPS_CFG.get("iface") or ""),
        "router_name": str(ROUTER_CFG.get("name") or "ASUS Router"),
    }
    bandwidth = {
        "plan_gb": VPS_CFG.get("bandwidth_plan_gb"),
        "pool_gb": VPS_CFG.get("bandwidth_pool_gb"),
        "overage_usd_per_gb": VPS_CFG.get("bandwidth_overage_usd_per_gb"),
    }
    rc_live = (router or {}).get("fancyss") or {}
    r_out = (router or {}).get("route_outbound") or {}
    v_ret = (vps or {}).get("route_return") or {}
    out_v4 = r_out.get("v4") or {}
    out_v6 = r_out.get("v6") or {}
    ret_v4 = v_ret.get("v4") or {}
    ret_v6 = v_ret.get("v6") or {}
    p4 = (router or {}).get("ping4_ms")
    p6 = (router or {}).get("ping6_ms")
    srv = str(rc_live.get("node_server") or "")
    nname = str(rc_live.get("node_name") or "")
    active_family = "v6" if (":" in srv or "ipv6" in nname.lower()) else "v4"
    route_info = {
        "active_family": active_family,
        "active_proto": rc_live.get("node_proto") or "",
        "active_port": rc_live.get("node_port") or "",
        "active_cg": rc_live.get("node_cg") or "",
        "active_server": srv,
        "wan_v4": (router or {}).get("wan_v4") or "",
        "wan_v6": (router or {}).get("wan_v6") or "",
        "out_ts": r_out.get("ts"),
        "ret_ts": v_ret.get("ts"),
        "v4": {
            "ping_ms": p4,
            "outbound": out_v4,
            "ret": ret_v4,
            "verdict": _route_verdict(p4, out_v4, ret_v4),
        },
        "v6": {
            "ping_ms": p6,
            "outbound": out_v6,
            "ret": ret_v6,
            "verdict": _route_verdict(p6, out_v6, ret_v6),
        },
        "egress": (vps or {}).get("egress_probes") or {"ts": None, "targets": []},
    }
    return {
        "server_ts": int(now),
        "ts": last_ts,
        "poll_interval": POLL_INTERVAL,
        "poll_ms": poll_ms,
        "meta": meta,
        "vps": vps,
        "router": router,
        "route": route_info,
        "cost": cost,
        "bandwidth": bandwidth,
    }


def persist_poll_results(results: List[Dict[str, Any]]) -> None:
    now_ts = int(time.time())
    cutoff_ts = now_ts - RETENTION_DAYS * 86400
    with DB_WRITE_LOCK:
        conn = get_db()
        try:
            _persist_poll_results_locked(conn, results, now_ts, cutoff_ts)
        finally:
            conn.close()


def _persist_poll_results_locked(conn: sqlite3.Connection, results: List[Dict[str, Any]], now_ts: int, cutoff_ts: int) -> None:
    with conn:
        for r in results:
            cx7 = r.get("cx7") or {}
            lm = r.get("llm_metrics") or {}
            conn.execute(
                """
                INSERT INTO samples (
                    ts, node_id, online, gpu_temp, gpu_util, gpu_power, gpu_clock,
                    gpu_mem_mib, cpu_temp, cpu_pct, load_1m, mem_total_mib, mem_used_mib,
                    mem_avail_mib, swap_used_mib, disk_used_pct,
                    cx7_rx_bps, cx7_tx_bps, cx7_rx_bytes, cx7_tx_bytes,
                    llm_decode_tok_s, llm_prefill_tok_s, llm_ttft_ms, llm_tpot_ms,
                    llm_kv_pct, llm_kv_cached_pct, llm_running
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    r["ts"],
                    r["id"],
                    1 if r["online"] else 0,
                    r["gpu"]["temp"],
                    r["gpu"]["util"],
                    r["gpu"]["power"],
                    r["gpu"]["clock"],
                    r["gpu"]["mem_mib"],
                    r["cpu_temp"],
                    r.get("cpu_pct"),
                    r["load"][0],
                    r["memory"]["total_mib"],
                    r["memory"]["used_mib"],
                    r["memory"]["avail_mib"],
                    r["memory"]["swap_used_mib"],
                    r["disk"]["used_pct"],
                    cx7.get("rx_bps"),
                    cx7.get("tx_bps"),
                    cx7.get("rx_bytes"),
                    cx7.get("tx_bytes"),
                    lm.get("decode_tok_s"),
                    lm.get("prefill_tok_s"),
                    lm.get("ttft_ms"),
                    lm.get("tpot_ms") if lm.get("tpot_ms") is not None else lm.get("itl_ms"),
                    lm.get("kv_cache_pct"),
                    lm.get("kv_cache_cached_pct"),
                    lm.get("running"),
                ),
            )

            if not r["online"]:
                continue

            node_id = r["id"]
            gpu_temp = r["gpu"]["temp"] or 0.0
            active_fps = set()

            for w in r["workloads"]:
                fp = w["fingerprint"]
                active_fps.add(fp)
                row = conn.execute(
                    """
                    SELECT id, peak_gpu_mem_mib, peak_ram_mib, peak_gpu_temp
                    FROM sessions
                    WHERE fingerprint = ? AND status = 'running' AND source = 'auto'
                    ORDER BY id DESC LIMIT 1
                    """,
                    (fp,),
                ).fetchone()

                if row:
                    conn.execute(
                        """
                        UPDATE sessions
                        SET last_seen_at = ?,
                            detail = ?,
                            peak_gpu_mem_mib = ?,
                            peak_ram_mib = ?,
                            peak_gpu_temp = ?
                        WHERE id = ?
                        """,
                        (
                            now_ts,
                            w["detail"],
                            max(row["peak_gpu_mem_mib"] or 0.0, w["gpu_mem_mib"] or 0.0),
                            max(row["peak_ram_mib"] or 0.0, w["ram_mib"] or 0.0),
                            max(row["peak_gpu_temp"] or 0.0, gpu_temp),
                            row["id"],
                        ),
                    )
                else:
                    conn.execute(
                        """
                        INSERT INTO sessions (
                            fingerprint, node_id, category, title, engine, detail,
                            started_at, last_seen_at, status,
                            peak_gpu_mem_mib, peak_ram_mib, peak_gpu_temp, source
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'running', ?, ?, ?, 'auto')
                        """,
                        (
                            fp,
                            node_id,
                            w["category"],
                            w["title"],
                            w["engine"],
                            w["detail"],
                            now_ts,
                            now_ts,
                            w["gpu_mem_mib"] or 0.0,
                            w["ram_mib"] or 0.0,
                            gpu_temp,
                        ),
                    )

            running_rows = conn.execute(
                """
                SELECT id, fingerprint, last_seen_at
                FROM sessions
                WHERE node_id = ? AND status = 'running' AND source = 'auto'
                """,
                (node_id,),
            ).fetchall()
            for row in running_rows:
                if row["fingerprint"] not in active_fps and (now_ts - row["last_seen_at"]) >= 35:
                    conn.execute(
                        """
                        UPDATE sessions
                        SET status = 'completed', ended_at = ?
                        WHERE id = ?
                        """,
                        (row["last_seen_at"], row["id"]),
                    )

        if now_ts % 300 < POLL_INTERVAL:
            conn.execute("DELETE FROM samples WHERE ts < ?", (cutoff_ts,))
    if now_ts % 600 < POLL_INTERVAL:
        try:
            conn.execute("PRAGMA wal_checkpoint(PASSIVE);")
        except Exception:
            pass


def rebuild_overview_cache() -> None:
    nodes_out = []
    for n in NODES:
        d = LIVE_STATE.get(n["id"])
        if d:
            nodes_out.append({k: v for k, v in d.items() if not k.startswith("_fitq_")})
        else:
            nodes_out.append(
                {
                    "id": n["id"],
                    "name": n["name"],
                    "hostname": n["hostname"],
                    "ip": n.get("ip", ""),
                    "ts_ip": n.get("ts_ip", ""),
                    "via": "lan",
                    "role": n.get("role", "Standalone GB10"),
                    "online": False,
                    "ts": 0,
                    "error": "Initializing...",
                    "uptime": "",
                    "load": [None, None, None],
                    "gpu": {"name": "NVIDIA GB10", "temp": None, "util": None, "power": None, "clock": None, "mem_mib": 0},
                    "cpu_temp": None,
                    "cpu_pct": None,
                    "memory": {"total_mib": None, "used_mib": None, "avail_mib": None, "swap_total_mib": None, "swap_used_mib": None},
                    "disk": {"used_gb": None, "total_gb": None, "used_pct": None},
                    "containers": [],
                    "workloads": [],
                    "llm_metrics": None,
                    "video_workflow": None,
                    "cx7": None,
                }
            )
    payload = {
        "server_ts": int(time.time()),
        "last_poll_ts": int(LAST_POLL_TS),
        "poll_interval": POLL_INTERVAL,
        "poll_ms": LAST_POLL_DURATION_MS,
        "brand_subtitle": BRAND_SUBTITLE,
        "nodes": nodes_out,
    }
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    gz = gzip.compress(raw, compresslevel=5)
    etag = f'"{hashlib.md5(raw).hexdigest()[:16]}"'
    OVERVIEW_CACHE["raw"] = raw
    OVERVIEW_CACHE["gz"] = gz
    OVERVIEW_CACHE["etag"] = etag



def _build_fitq_layer_state(n_layers: int, offload_seq: List[int], carry_layers: List[int],
                            chunk_completed_now: bool = False,
                            act_spill_count: int = 0) -> Dict[str, Any]:
    """Compute exact per-layer fwd/bwd state for the active chunk.
    States: 0=pending, 1=fwd_active, 2=fwd_done, 3=bwd_active, 4=bwd_done.
    Works both with --offload-experts always (offload_seq) and --offload-experts never (act_spill + carry_layers).
    """
    states = [0] * n_layers
    carry_set = {li for li in carry_layers if 0 <= li < n_layers}
    n_vis = len(offload_seq)
    phase = "pending"
    active_layer = None

    if chunk_completed_now:
        return {
            "states": [4] * n_layers,
            "phase": "chunk_done",
            "active_layer": None,
            "visits": n_layers * 2,
            "total_visits": n_layers * 2,
        }

    if n_vis == 0:
        # --offload-experts never: derive exact progress from active carry files and act_spill files
        if carry_set:
            phase = "backward"
            for i in range(n_layers):
                states[i] = 2
            for li in carry_set:
                states[li] = 4
            next_li = min(carry_set) - 1
            if next_li >= 0:
                states[next_li] = 3
                active_layer = next_li
            else:
                active_layer = 0
            visits = min(n_layers * 2, n_layers + len(carry_set) + (1 if next_li >= 0 else 0))
            return {
                "states": states,
                "phase": phase,
                "active_layer": active_layer,
                "visits": visits,
                "total_visits": n_layers * 2,
            }
        if act_spill_count > 0:
            fwd_done = min(n_layers, int(act_spill_count))
            for i in range(fwd_done):
                states[i] = 2
            if fwd_done < n_layers:
                phase = "forward"
                states[fwd_done] = 1
                active_layer = fwd_done
            else:
                phase = "backward"
                states[n_layers - 1] = 3
                active_layer = n_layers - 1
            return {
                "states": states,
                "phase": phase,
                "active_layer": active_layer,
                "visits": min(n_layers * 2, fwd_done + (1 if fwd_done < n_layers else 0)),
                "total_visits": n_layers * 2,
            }
        return {"states": states, "phase": "pending", "active_layer": None, "visits": 0, "total_visits": n_layers * 2}

    if n_vis <= n_layers:
        phase = "forward"
        for idx, li in enumerate(offload_seq):
            if 0 <= li < n_layers:
                states[li] = 1 if idx == n_vis - 1 else 2
        if offload_seq:
            active_layer = offload_seq[-1]
    else:
        phase = "backward"
        for i in range(n_layers):
            states[i] = 2
        bwd_seq = offload_seq[n_layers:]
        for idx, li in enumerate(bwd_seq):
            if 0 <= li < n_layers:
                states[li] = 3 if idx == len(bwd_seq) - 1 else 4
        if bwd_seq:
            active_layer = bwd_seq[-1]

    for li in carry_set:
        states[li] = 4

    return {
        "states": states,
        "phase": phase,
        "active_layer": active_layer,
        "visits": min(n_layers * 2, n_vis),
        "total_visits": n_layers * 2,
    }


def _enrich_fitq_p2_run(key: str, node_id: str, label: str, session_name: str,
                        raw_run: Dict[str, Any], proc_info: Dict[str, Any],
                        node_live: Dict[str, Any], now_f: float) -> Dict[str, Any]:
    log = raw_run.get("log") or {}
    carry = raw_run.get("carry") or {}
    out = raw_run.get("out") or {}
    exit_code = raw_run.get("exit_code")
    if exit_code is None and log.get("end_rc") is not None:
        exit_code = log.get("end_rc")

    n_layers = int(log.get("layers") or 40)
    chunk_rows = max(1, int(log.get("chunk_rows") or 16))
    total_rows = int(log.get("total_rows") or 256)
    total_chunks = max(1, (total_rows + chunk_rows - 1) // chunk_rows)
    completed_chunks = log.get("chunks") or []
    n_done = len(completed_chunks)
    active_tag = f"r{(n_done + 1) * chunk_rows}"
    carry_matches_active = (carry.get("tag") == active_tag)
    carry_layers = (carry.get("layers_done") or []) if carry_matches_active else []
    offload_seq = log.get("offload_cur_seq") or []
    act_spill_count = int((out.get("act_spill") or {}).get("count") or 0)
    hout_done = bool(raw_run.get("hout_done"))
    saved = log.get("saved") or []

    # Match running process & tmux
    tmux_match = next((t for t in (proc_info.get("tmux") or []) if t.get("name") == session_name), None)
    pid_match = next((p for p in (proc_info.get("procs") or []) if p.get("module") == "fitq.budget.fisher_sens"), None)

    is_done = (exit_code == 0) or (hout_done and bool(saved))
    is_failed = (exit_code is not None and exit_code != 0)
    is_running = pid_match is not None

    if is_done:
        status = "done"
    elif is_failed:
        status = "failed"
    elif is_running:
        status = "running"
    elif log.get("exists"):
        status = "missing"
    else:
        status = "pending"

    layer_info = _build_fitq_layer_state(
        n_layers, offload_seq, carry_layers,
        chunk_completed_now=is_done, act_spill_count=act_spill_count,
    )
    if is_done:
        pct = 100.0
    else:
        cur_frac = (layer_info["visits"] / float(n_layers * 2)) if n_layers > 0 else 0.0
        pct = min(99.9, ((n_done + cur_frac) / float(max(1, total_chunks))) * 100.0)

    # Measured throughput & live ETA (prefer post-resume pace when available)
    eta_s = None
    eta_basis = "Collecting pace..."
    rate_bwd_s = carry.get("median_bwd_s")
    avg_chunk_s = None
    chunk_est_s = None
    start_ts = log.get("start_ts") or (tmux_match.get("created_ts") if tmux_match else None)
    resume_ts = log.get("resume_start_ts") or start_ts
    end_ts = log.get("end_ts")
    if is_done:
        stop_ts = end_ts or log.get("mtime") or now_f
        elapsed_s = max(0, int(stop_ts - start_ts)) if start_ts else 0
    else:
        elapsed_s = int(now_f - start_ts) if start_ts else (pid_match.get("elapsed_s") if pid_match else 0)
    sess_elapsed_s = int(now_f - resume_ts) if resume_ts else elapsed_s
    cur_sess = int(log.get("session_idx") or 0)
    recent_chunks = [c for c in completed_chunks if int(c.get("session") or 0) == cur_sess] if cur_sess > 0 else completed_chunks

    if is_done:
        eta_s = 0
        eta_basis = "Completed"
    elif recent_chunks:
        durs = [float(c.get("fwd_s", 0)) + float(c.get("head_s", 0)) + float(c.get("bwd_s", 0)) for c in recent_chunks]
        durs = [d for d in durs if d > 10.0]
        if durs:
            avg_chunk_s = sum(durs) / len(durs)
            cur_chunk_spent = max(0.0, sess_elapsed_s - float(recent_chunks[-1].get("elapsed_s", 0)))
            if rate_bwd_s and carry_matches_active and layer_info["phase"] == "backward" and len(carry_layers) >= 2:
                rem_cur = max(0, n_layers - len(carry_layers)) * float(rate_bwd_s)
            else:
                rem_cur = max(0.0, avg_chunk_s - cur_chunk_spent)
            rem_future = max(0, total_chunks - n_done - 1) * avg_chunk_s
            eta_s = int(rem_cur + rem_future)
            eta_basis = f"Current session pace ({len(durs)} chunk(s), {avg_chunk_s / 3600.0:.2f} h/chunk)"
    elif is_running and carry_matches_active and rate_bwd_s and len(carry_layers) >= 3:
        bwd_done_cnt = len(carry_layers)
        bwd_rem = max(0, n_layers - bwd_done_cnt)
        fwd_est_total_s = max(300.0, min(1200.0, sess_elapsed_s - bwd_done_cnt * float(rate_bwd_s)))
        chunk_est_s = fwd_est_total_s + n_layers * float(rate_bwd_s)
        avg_chunk_s = chunk_est_s
        rem_cur = bwd_rem * float(rate_bwd_s)
        rem_future = max(0, total_chunks - n_done - 1) * chunk_est_s
        eta_s = int(rem_cur + rem_future)
        eta_basis = f"Live carry pace: {float(rate_bwd_s):.0f}s/bwd layer ({chunk_est_s / 3600.0:.2f} h/chunk)"
    elif n_done > 0:
        durs = [float(c.get("fwd_s", 0)) + float(c.get("head_s", 0)) + float(c.get("bwd_s", 0)) for c in completed_chunks]
        durs = [d for d in durs if d > 10.0]
        if durs:
            avg_chunk_s = sum(durs) / len(durs)
            rem_cur = max(0.0, (1.0 - (layer_info["visits"] / float(max(1, n_layers * 2)))) * avg_chunk_s)
            rem_future = max(0, total_chunks - n_done - 1) * avg_chunk_s
            eta_s = int(rem_cur + rem_future)
            eta_basis = f"Measured from {len(durs)} completed chunk(s) ({avg_chunk_s / 3600.0:.2f} h/chunk)"
    elif is_running and layer_info["visits"] >= 4 and elapsed_s > 60:
        visits = layer_info["visits"]
        per_visit = elapsed_s / float(visits)
        chunk_est_s = per_visit * (n_layers * 2)
        eta_s = int(max(0.0, (n_layers * 2 - visits) * per_visit) + max(0, total_chunks - 1) * chunk_est_s)
        eta_basis = f"Live visit pace: {per_visit / 60.0:.2f} min/layer visit"

    # Memory / OOM safety
    mem = node_live.get("memory") or {}
    gpu = node_live.get("gpu") or {}
    avail_gib = round(mem["avail_mib"] / 1024.0, 1) if mem.get("avail_mib") is not None else None
    used_gib = round(mem["used_mib"] / 1024.0, 1) if mem.get("used_mib") is not None else None
    total_gib = round(mem["total_mib"] / 1024.0, 1) if mem.get("total_mib") is not None else None
    swap_used_gib = round(mem["swap_used_mib"] / 1024.0, 1) if mem.get("swap_used_mib") is not None else None
    swap_total_gib = round(mem["swap_total_mib"] / 1024.0, 1) if mem.get("swap_total_mib") is not None else None
    vm_rss_gib = round(pid_match["vm_rss_kb"] / (1024.0 * 1024.0), 1) if pid_match and pid_match.get("vm_rss_kb") is not None else None
    vm_hwm_gib = round(pid_match["vm_hwm_kb"] / (1024.0 * 1024.0), 1) if pid_match and pid_match.get("vm_hwm_kb") is not None else None
    vm_swap_gib = round(pid_match["vm_swap_kb"] / (1024.0 * 1024.0), 1) if pid_match and pid_match.get("vm_swap_kb") is not None else None

    alerts = []
    if is_failed:
        alerts.append({"level": "crit", "msg": f"Exited with rc={exit_code}"})
    elif status == "missing":
        alerts.append({"level": "crit", "msg": "Process not running (no .exit=0 found)"})
    if is_running and avail_gib is not None:
        if avail_gib < 8.0:
            alerts.append({"level": "crit", "msg": f"OOM RISK: MemAvailable {avail_gib:.1f} GiB (< 8 GiB)"})
        elif avail_gib < 15.0:
            alerts.append({"level": "warn", "msg": f"Low unified RAM: MemAvailable {avail_gib:.1f} GiB (< 15 GiB)"})
    if is_running and swap_used_gib is not None and swap_used_gib >= 10.0:
        alerts.append({"level": "warn", "msg": f"High swap usage: {swap_used_gib:.1f} GiB"})
    if is_running and node_live.get("online") and gpu.get("util") is not None and gpu.get("util") < 10 and (log.get("mtime") and (now_f - log["mtime"]) > 600):
        alerts.append({"level": "warn", "msg": "GPU idle <10% and log unchanged >10m"})

    return {
        "key": key,
        "node_id": node_id,
        "label": label,
        "session": session_name,
        "tmux_active": tmux_match is not None,
        "status": status,
        "exit_code": exit_code,
        "pid": pid_match.get("pid") if pid_match else None,
        "elapsed_s": elapsed_s,
        "start_iso": log.get("start_iso"),
        "log_mtime": log.get("mtime"),
        "config": log.get("config") or {},
        "chunk_idx": min(total_chunks, n_done + 1) if not is_done else total_chunks,
        "chunks_done": n_done,
        "total_chunks": total_chunks,
        "completed_chunks": completed_chunks,
        "pct": round(pct, 1),
        "layer_info": layer_info,
        "carry": {
            "tag": carry.get("tag"),
            "count": carry.get("count", 0),
            "bytes": carry.get("bytes", 0),
            "latest_layer": carry.get("latest_layer"),
            "latest_mtime": carry.get("latest_mtime"),
            "median_bwd_s": rate_bwd_s,
        },
        "act_spill": out.get("act_spill") or {},
        "hout_done": hout_done,
        "warnings": log.get("warnings") or [],
        "errors": log.get("errors") or [],
        "saved": saved,
        "tail": log.get("tail") or [],
        "eta_s": eta_s,
        "eta_basis": eta_basis,
        "avg_chunk_s": round(avg_chunk_s, 1) if avg_chunk_s else None,
        "chunk_est_s": round(chunk_est_s, 1) if chunk_est_s else None,
        "memory": {
            "total_gib": total_gib,
            "used_gib": used_gib,
            "avail_gib": avail_gib,
            "swap_used_gib": swap_used_gib,
            "swap_total_gib": swap_total_gib,
            "vm_rss_gib": vm_rss_gib,
            "vm_hwm_gib": vm_hwm_gib,
            "vm_swap_gib": vm_swap_gib,
        },
        "gpu": {
            "util": gpu.get("util"),
            "temp": gpu.get("temp"),
            "power": gpu.get("power"),
            "clock": gpu.get("clock"),
        },
        "disk": node_live.get("disk") or {},
        "online": bool(node_live.get("online")),
        "alerts": alerts,
    }


def _enrich_fitq_p3_node(role: str, node_id: str, label: str, session_name: str,
                         hostname: str, log_info: Dict[str, Any], exit_code: Any,
                         proc_info: Dict[str, Any], node_live: Dict[str, Any],
                         claims: List[Dict[str, Any]], host_phases: Optional[Dict[str, Any]],
                         worker_hb: Optional[Dict[str, Any]], now_f: float,
                         host_jobs_count: int = 0) -> Dict[str, Any]:
    tmux_names = [t.get("name") for t in (proc_info.get("tmux") or [])]
    tmux_active = session_name in tmux_names
    pid_match = next(
        (p for p in (proc_info.get("procs") or []) if p.get("module") == "fitq.convert.driver"),
        None,
    )
    live_pid = pid_match.get("pid") if pid_match else None
    mem_raw = node_live.get("memory") or {}
    gpu_raw = node_live.get("gpu") or {}
    disk_raw = node_live.get("disk") or {}
    avail_gib = round(mem_raw["avail_mib"] / 1024.0, 2) if mem_raw.get("avail_mib") is not None else None
    used_gib = round(mem_raw["used_mib"] / 1024.0, 2) if mem_raw.get("used_mib") is not None else None
    total_gib = round(mem_raw["total_mib"] / 1024.0, 2) if mem_raw.get("total_mib") is not None else None
    swap_used_gib = round(mem_raw["swap_used_mib"] / 1024.0, 2) if mem_raw.get("swap_used_mib") is not None else None
    vm_rss_gib = round(pid_match["vm_rss_kb"] / (1024.0 * 1024.0), 2) if pid_match and pid_match.get("vm_rss_kb") is not None else None
    vm_hwm_gib = round(pid_match["vm_hwm_kb"] / (1024.0 * 1024.0), 2) if pid_match and pid_match.get("vm_hwm_kb") is not None else None
    vm_swap_gib = round(pid_match["vm_swap_kb"] / (1024.0 * 1024.0), 2) if pid_match and pid_match.get("vm_swap_kb") is not None else None
    gpu_mem_gib = round(gpu_raw["mem_mib"] / 1024.0, 2) if gpu_raw.get("mem_mib") is not None else None

    active_claims = []
    done_claims = []
    stale_claims = []
    for cl in claims:
        if cl.get("done"):
            done_claims.append(cl)
        elif live_pid is not None and cl.get("pid") == live_pid:
            active_claims.append(cl)
        else:
            stale_claims.append(cl)

    hb_age_s = None
    if worker_hb and worker_hb.get("t_active") is not None:
        hb_age_s = max(0, int(now_f - float(worker_hb["t_active"])))

    if pid_match is not None:
        status = "running"
    elif exit_code == 0 or log_info.get("end_rc") == 0:
        status = "done"
    elif (exit_code is not None and exit_code != 0) or (log_info.get("end_rc") not in (None, 0)):
        status = "failed"
    elif log_info.get("exists"):
        status = "stopped"
    else:
        status = "pending"

    elapsed_s = pid_match.get("elapsed_s") if pid_match else None
    if elapsed_s is None and log_info.get("elapsed_s") is not None:
        elapsed_s = int(log_info["elapsed_s"])
    elif elapsed_s is None and log_info.get("start_ts") is not None:
        elapsed_s = max(0, int(now_f - int(log_info["start_ts"])))

    alerts = []
    if status == "failed":
        rc_val = exit_code if exit_code is not None else log_info.get("end_rc")
        alerts.append({"level": "crit", "node": node_id, "msg": f"{label} convert exited with rc={rc_val}"})
    elif status == "stopped" and role == "lead":
        alerts.append({"level": "crit", "node": node_id, "msg": f"{label} driver process stopped unexpectedly"})
    elif status == "stopped" and role == "worker":
        alerts.append({"level": "warn", "node": node_id, "msg": f"{label} worker process not running"})
    if status == "running" and avail_gib is not None:
        if avail_gib < 8.0:
            alerts.append({"level": "crit", "node": node_id, "msg": f"{label} low RAM: {avail_gib:.1f} GiB free"})
        elif avail_gib < 15.0:
            alerts.append({"level": "warn", "node": node_id, "msg": f"{label} tight RAM: {avail_gib:.1f} GiB free"})
    if status == "running" and swap_used_gib is not None and swap_used_gib >= 10.0:
        alerts.append({"level": "warn", "node": node_id, "msg": f"{label} swap high: {swap_used_gib:.1f} GiB"})
    if status == "running" and role == "worker" and hb_age_s is not None and hb_age_s > 900:
        alerts.append({"level": "warn", "node": node_id, "msg": f"{label} heartbeat stale ({hb_age_s // 60}m ago)"})
    errs = log_info.get("errors") or []
    if errs:
        alerts.append({"level": "warn", "node": node_id, "msg": f"{label} log error: {errs[-1][:140]}"})

    return {
        "role": role,
        "node_id": node_id,
        "label": label,
        "hostname": hostname,
        "session": session_name,
        "tmux_active": tmux_active,
        "status": status,
        "exit_code": exit_code if exit_code is not None else log_info.get("end_rc"),
        "pid": live_pid,
        "cpu_pct": pid_match.get("cpu_pct") if pid_match else None,
        "elapsed_s": elapsed_s,
        "first_start_iso": log_info.get("first_start_iso"),
        "start_iso": log_info.get("start_iso"),
        "restarts": int(log_info.get("restarts") or 0),
        "prev_errors": int(log_info.get("prev_errors") or 0),
        "jobs_count": int(host_jobs_count or 0),
        "log_mtime": log_info.get("mtime"),
        "last_activity": log_info.get("last_activity"),
        "hb_age_s": hb_age_s,
        "claims": active_claims,
        "claims_done_count": len(done_claims),
        "claims_stale_count": len(stale_claims),
        "phases": host_phases or {},
        "memory": {
            "total_gib": total_gib, "used_gib": used_gib, "avail_gib": avail_gib,
            "swap_used_gib": swap_used_gib, "vm_rss_gib": vm_rss_gib,
            "vm_hwm_gib": vm_hwm_gib, "vm_swap_gib": vm_swap_gib,
        },
        "gpu": {
            "util": gpu_raw.get("util"), "temp": gpu_raw.get("temp"),
            "power": gpu_raw.get("power"),
            "clock_gr": gpu_raw.get("clock") or gpu_raw.get("clock_gr"),
            "mem_gib": gpu_mem_gib,
        },
        "disk": disk_raw,
        "online": bool(node_live.get("online", True)),
        "errors": errs,
        "tail": log_info.get("tail") or [],
        "alerts": alerts,
    }


def _enrich_fitq_p4_node(role: str, node_id: str, label: str, session_name: str,
                         shard_idx: int, num_shards: int, e_log: Dict[str, Any],
                         e_exit: Optional[int], proc_info: Dict[str, Any],
                         host_state: Dict[str, Any], plan_meta: Optional[Dict[str, Any]],
                         shard_info: Optional[Dict[str, Any]], spill_info: Optional[Dict[str, Any]],
                         ms_done: bool, layers_total: int, now_f: float) -> Dict[str, Any]:
    ps_list = (proc_info.get("procs") or []) if isinstance(proc_info, dict) else []
    tmux_list = (proc_info.get("tmux") or []) if isinstance(proc_info, dict) else []
    has_tmux = any((t.get("name") or "") == session_name or (role == "lead" and (t.get("name") or "").startswith("fitq_phase4_msi")) or (role == "worker" and (t.get("name") or "").startswith("fitq_phase4_asus")) for t in tmux_list)
    eval_proc = next((p for p in ps_list if p.get("module") == "fitq eval"), None)
    bkp_proc = next((p for p in ps_list if p.get("module") == "rsync_backup"), None) if role == "lead" else None

    shard_spec = f"{shard_idx}/{num_shards}" if num_shards >= 2 else "1/1"
    e_rc = e_exit if e_exit is not None else e_log.get("eval_rc")
    shard_saved = bool((shard_info is not None) or e_log.get("shard_saved"))
    waiting_remote = e_log.get("waiting_remote") or []
    plan_state = e_log.get("plan_state")

    # Assigned row ranges from plan_meta.json
    assigned_passes = []
    assigned_rows_total = 0
    if isinstance(plan_meta, dict):
        for sp in (plan_meta.get("suites") or []):
            for pk in (sp.get("passes") or []):
                ranges = pk.get("ranges") or []
                r_pair = ranges[shard_idx] if shard_idx < len(ranges) and isinstance(ranges[shard_idx], list) and len(ranges[shard_idx]) == 2 else None
                r_cnt = (int(r_pair[1]) - int(r_pair[0])) if r_pair else None
                if r_cnt is not None:
                    assigned_rows_total += r_cnt
                assigned_passes.append({
                    "name": pk.get("name"),
                    "total_rows": pk.get("total_rows"),
                    "seq_len": pk.get("seq_len"),
                    "range": r_pair,
                    "rows": r_cnt,
                })

    # Node status
    if eval_proc:
        if role == "worker" and plan_state == "waiting":
            status = "running"
            substage = "waiting_plan"
        elif role == "lead" and waiting_remote:
            status = "running"
            substage = "waiting_remote"
        elif role == "lead" and shard_saved and not ms_done:
            status = "running"
            substage = "merging"
        else:
            status = "running"
            substage = "loading"
    elif (e_rc == 0) or (role == "lead" and ms_done) or (role == "worker" and shard_saved and e_rc is None):
        status = "done"
        substage = "done"
    elif e_rc is not None and e_rc != 0:
        status = "failed"
        substage = "failed"
    elif e_log.get("exists") and e_log.get("start_eval_ts") and not e_log.get("end_eval_ts") and not bkp_proc:
        status = "stopped"
        substage = "stopped"
    else:
        status = "pending"
        substage = "pending"

    start_ts = e_log.get("start_eval_ts")
    end_ts = e_log.get("end_eval_ts")
    if start_ts and end_ts:
        elapsed_s = max(0, int(end_ts - start_ts))
    elif start_ts and eval_proc:
        elapsed_s = max(0, int(now_f - start_ts))
    elif eval_proc:
        elapsed_s = int(eval_proc.get("elapsed_s") or 0)
    elif e_log.get("shard_elapsed_s") is not None:
        elapsed_s = int(round(e_log["shard_elapsed_s"]))
    else:
        elapsed_s = 0

    last_layer = e_log.get("last_layer")
    n_layers = int((last_layer or {}).get("total") or layers_total or 40)
    layers_done = None
    layers_frac = None
    per_layer_s = None
    eta_s = None
    pct = 0.0
    progress_source = "loading"

    io_info = (eval_proc or {}).get("io") or {}
    spill_info = spill_info or {}
    pair_bytes = int(spill_info.get("pair_bytes") or 0)
    wchar = io_info.get("wchar")

    if status == "done" or (role == "lead" and substage in ("waiting_remote", "merging")) or (role == "worker" and shard_saved):
        layers_done = n_layers
        layers_frac = float(n_layers)
        pct = 100.0 if status == "done" else (98.0 if substage == "merging" else 96.0)
        progress_source = "shard" if shard_saved else "log"
    elif status == "running":
        if last_layer:
            layers_done = int(last_layer["step"])
            layers_frac = float(layers_done)
            per_layer_s = last_layer.get("per_layer_s")
            eta_s = last_layer.get("eta_s")
            progress_source = "log"
            # Adjust ETA smoothly for time elapsed since the last printed checkpoint
            if layers_done >= n_layers:
                substage = "scoring"
                pct = 94.0
            else:
                substage = "layers"
                pct = round(4.0 + (layers_frac / max(1, n_layers)) * 90.0, 1)
        elif pair_bytes > 0 and wchar is not None and wchar >= pair_bytes:
            raw_frac = max(0.0, (float(wchar) - float(pair_bytes)) / float(pair_bytes))
            layers_frac = min(float(n_layers), raw_frac)
            layers_done = int(layers_frac)
            progress_source = "spill"
            if layers_done >= n_layers:
                substage = "scoring"
                pct = 94.0
            else:
                substage = "layers"
                pct = round(4.0 + (layers_frac / max(1, n_layers)) * 90.0, 1)
                if layers_frac >= 0.5 and elapsed_s > 0:
                    eta_s = int(max(0.0, (n_layers - layers_frac) * (elapsed_s / layers_frac)))
        elif substage == "waiting_plan":
            pct = 1.0
        else:
            pct = 2.0

    # Host telemetry
    mem = (host_state.get("memory") or {}) if isinstance(host_state, dict) else {}
    gpu = (host_state.get("gpu") or {}) if isinstance(host_state, dict) else {}
    avail_gib = round(mem["avail_mib"] / 1024.0, 1) if mem.get("avail_mib") is not None else None
    total_gib = round(mem["total_mib"] / 1024.0, 1) if mem.get("total_mib") is not None else None
    swap_gib = round(mem["swap_used_mib"] / 1024.0, 1) if mem.get("swap_used_mib") is not None else None

    alerts = []
    if status == "failed":
        alerts.append({"level": "crit", "msg": f"P4 eval {label} ({shard_spec}) failed (exit {e_rc})"})
    elif status == "stopped":
        alerts.append({"level": "warn", "msg": f"P4 eval {label} ({shard_spec}) log started but no running process"})
    if status == "running":
        if avail_gib is not None and avail_gib < 8.0:
            alerts.append({"level": "crit", "msg": f"{label} RAM avail low during P4 ({avail_gib:.1f} GiB)"})
        elif avail_gib is not None and avail_gib < 16.0:
            alerts.append({"level": "warn", "msg": f"{label} RAM avail tight during P4 ({avail_gib:.1f} GiB)"})
        if swap_gib is not None and swap_gib > 16.0:
            alerts.append({"level": "warn", "msg": f"{label} swap elevated during P4 ({swap_gib:.1f} GiB)"})
        if gpu.get("temp") is not None and gpu["temp"] >= 88:
            alerts.append({"level": "warn", "msg": f"{label} GPU temp high during P4 ({gpu['temp']}°C)"})

    return {
        "role": role,
        "node_id": node_id,
        "label": label,
        "session": session_name,
        "has_tmux": has_tmux,
        "shard_idx": shard_idx,
        "num_shards": num_shards,
        "shard_spec": shard_spec,
        "status": status,
        "substage": substage,
        "exit_code": e_rc,
        "elapsed_s": elapsed_s,
        "start_ts": start_ts,
        "end_ts": end_ts,
        "plan_state": plan_state,
        "plan_published": bool(e_log.get("plan_published")),
        "waiting_remote": waiting_remote,
        "shard_saved": shard_saved,
        "shard_bytes": int(shard_info["bytes"]) if isinstance(shard_info, dict) and shard_info.get("bytes") is not None else None,
        "shard_mtime": int(shard_info["mtime"]) if isinstance(shard_info, dict) and shard_info.get("mtime") is not None else None,
        "layers_done": layers_done,
        "layers_total": n_layers,
        "layers_frac": round(layers_frac, 2) if layers_frac is not None else None,
        "last_layer": last_layer,
        "layer_history": e_log.get("layer_history") or [],
        "per_layer_s": per_layer_s,
        "eta_s": eta_s,
        "pct": pct,
        "progress_source": progress_source,
        "assigned_passes": assigned_passes,
        "assigned_rows_total": assigned_rows_total,
        "passes": e_log.get("passes") or [],
        "ref_cache_events": e_log.get("ref_cache_events") or [],
        "proc": eval_proc,
        "io": io_info or None,
        "host": {
            "avail_gib": avail_gib,
            "total_gib": total_gib,
            "swap_gib": swap_gib,
            "gpu_util": gpu.get("util"),
            "gpu_temp": gpu.get("temp"),
            "gpu_power": gpu.get("power"),
            "cpu_pct": host_state.get("cpu_pct") if isinstance(host_state, dict) else None,
            "load1": (host_state.get("load") or [None])[0] if isinstance(host_state, dict) else None,
        },
        "log_name": e_log.get("name"),
        "log_tail": e_log.get("tail") or [],
        "log_mtime": e_log.get("mtime"),
        "log_size": e_log.get("size") or 0,
        "alerts": alerts,
    }


def _enrich_fitq_heal_node(role: str, node_id: str, label: str, session_name: str,
                           rank: int, world_size: int, log: Dict[str, Any], exit_code: Any,
                           procs_node: Dict[str, Any], host_state: Dict[str, Any],
                           now_f: float) -> Dict[str, Any]:
    log = log if isinstance(log, dict) else {}
    ps_list = (procs_node.get("procs") or []) if isinstance(procs_node, dict) else []
    tmux_list = (procs_node.get("tmux") or []) if isinstance(procs_node, dict) else []
    has_tmux = any((t.get("name") or "") == session_name for t in tmux_list)
    proc = next((p for p in ps_list if p.get("module") == "fitq heal"), None)

    rc = exit_code if exit_code is not None else log.get("end_rc")
    if proc:
        status = "running"
    elif rc == 0 or (rc is None and log.get("done")):
        status = "done"
    elif (rc is not None and rc != 0) or log.get("error"):
        status = "failed"
    elif log.get("exists"):
        status = "stopped"
    else:
        status = "pending"

    start_ts = log.get("start_ts")
    end_ts = None
    if log.get("end_iso"):
        try:
            end_ts = int(datetime.datetime.fromisoformat(log["end_iso"]).timestamp())
        except Exception:
            end_ts = None
    if proc and proc.get("elapsed_s") is not None:
        elapsed_s = int(proc["elapsed_s"])
    elif start_ts and end_ts:
        elapsed_s = max(0, end_ts - start_ts)
    elif start_ts and status == "running":
        elapsed_s = max(0, int(now_f - start_ts))
    elif log.get("done") and log["done"].get("total_elapsed_s") is not None:
        elapsed_s = int(round(float(log["done"]["total_elapsed_s"])))
    else:
        elapsed_s = 0

    mem = host_state.get("memory") or {}
    gpu = host_state.get("gpu") or {}
    host_info = {
        "hostname": host_state.get("hostname") or log.get("host"),
        "online": host_state.get("online"),
        "avail_gib": round(mem["avail_mib"] / 1024.0, 1) if mem.get("avail_mib") is not None else None,
        "used_gib": round(mem["used_mib"] / 1024.0, 1) if mem.get("used_mib") is not None else None,
        "total_gib": round(mem["total_mib"] / 1024.0, 1) if mem.get("total_mib") is not None else None,
        "swap_gib": round(mem["swap_used_mib"] / 1024.0, 1) if mem.get("swap_used_mib") is not None else None,
        "gpu_util": gpu.get("util"),
        "gpu_temp": gpu.get("temp"),
        "gpu_power": gpu.get("power"),
        "gpu_clock": gpu.get("clock"),
    }

    alerts = []
    if status == "failed":
        alerts.append({"level": "crit", "msg": f"Heal {label} failed (rc={rc if rc is not None else 'err'})"})
    elif status == "stopped":
        alerts.append({"level": "warn", "msg": f"Heal {label} log exists but no active process"})
    if status == "running":
        if host_info["swap_gib"] is not None and host_info["swap_gib"] >= 8.0:
            alerts.append({"level": "crit", "msg": f"Heal {label} high swap: {host_info['swap_gib']} GiB"})
        elif host_info["swap_gib"] is not None and host_info["swap_gib"] >= 4.0:
            alerts.append({"level": "warn", "msg": f"Heal {label} swap growing: {host_info['swap_gib']} GiB"})
        if host_info["avail_gib"] is not None and host_info["avail_gib"] < 6.0:
            alerts.append({"level": "crit", "msg": f"Heal {label} low RAM avail: {host_info['avail_gib']} GiB"})
        elif host_info["avail_gib"] is not None and host_info["avail_gib"] < 12.0:
            alerts.append({"level": "warn", "msg": f"Heal {label} tight RAM avail: {host_info['avail_gib']} GiB"})

    return {
        "role": role,
        "node_id": node_id,
        "label": label,
        "session_name": session_name,
        "rank": (proc or {}).get("shard_idx") if (proc or {}).get("shard_idx") is not None else (log.get("rank") if log.get("rank") is not None else rank),
        "world_size": (proc or {}).get("num_shards") or log.get("world_size") or world_size,
        "status": status,
        "has_tmux": has_tmux,
        "pid": (proc or {}).get("pid"),
        "cpu_pct": (proc or {}).get("cpu_pct"),
        "mem_pct": (proc or {}).get("mem_pct"),
        "vm_rss_kb": (proc or {}).get("vm_rss_kb"),
        "vm_hwm_kb": (proc or {}).get("vm_hwm_kb"),
        "vm_swap_kb": (proc or {}).get("vm_swap_kb"),
        "io": (proc or {}).get("io") or {},
        "open_shards": (proc or {}).get("open_shards"),
        "elapsed_s": elapsed_s,
        "exit_code": rc,
        "connected": bool(log.get("connected")),
        "listening": log.get("listening"),
        "peer_addr": log.get("peer_addr"),
        "teacher_cache_progress": log.get("teacher_cache_progress"),
        "error": log.get("error"),
        "host": host_info,
        "log_tail": log.get("tail") or [],
        "log_mtime": log.get("mtime"),
        "log_size": log.get("size") or 0,
        "log_exists": bool(log.get("exists")),
        "heal_cfg": (proc or {}).get("heal_cfg"),
        "alerts": alerts,
    }


def _enrich_fitq_heal(heal_raw: Dict[str, Any], procs_sp1: Dict[str, Any], procs_sp2: Dict[str, Any],
                      sp1: Dict[str, Any], sp2: Dict[str, Any], now_f: float) -> Dict[str, Any]:
    heal_raw = heal_raw if isinstance(heal_raw, dict) else {}
    msi_log = heal_raw.get("msi_log") or {}
    asus_log = heal_raw.get("asus_log") or {}
    msi_exit = heal_raw.get("msi_exit")
    asus_exit = heal_raw.get("asus_exit")
    rb_disk = heal_raw.get("rollback") or {}
    hw = heal_raw.get("heal_work") or {}
    rep = heal_raw.get("report") if isinstance(heal_raw.get("report"), dict) else None

    node_lead = _enrich_fitq_heal_node(
        "lead", "sp1", "MSI Spark", "fitq_heal_msi", 0, 2,
        msi_log, msi_exit, procs_sp1, sp1, now_f,
    )
    node_work = _enrich_fitq_heal_node(
        "worker", "sp2", "ASUS Spark", "fitq_heal_asus", 1, 2,
        asus_log, asus_exit, procs_sp2, sp2, now_f,
    )
    world_size = max(int(node_lead.get("world_size") or 1), int(node_work.get("world_size") or 1))
    multi_host = bool(
        world_size >= 2 or asus_log.get("exists") or node_work["status"] != "pending" or node_lead.get("listening")
    )
    active_nodes = [node_lead, node_work] if multi_host else [node_lead]

    started = bool(
        any(n["status"] != "pending" for n in active_nodes)
        or rb_disk.get("exists")
        or rep is not None
        or any(n["has_tmux"] for n in active_nodes)
    )
    active = any(n["status"] == "running" for n in active_nodes)
    failed = any(n["status"] == "failed" for n in active_nodes)
    done_by_rep = bool(rep and rep.get("ok"))
    done_by_log = bool(msi_log.get("done") and (msi_exit in (None, 0)) and (not multi_host or asus_exit in (None, 0)))
    done = bool((done_by_rep or done_by_log) and not active and not failed)
    stopped = bool(started and not done and not failed and not active)
    status = "done" if done else ("failed" if failed else ("running" if active else ("stopped" if stopped else "pending")))

    cfg = node_lead.get("heal_cfg") or node_work.get("heal_cfg") or {}
    steps_total = (
        (rep or {}).get("steps_run") if done and rep and rep.get("steps_run")
        else (msi_log.get("steps_total") or cfg.get("steps") or 60)
    )

    # Combine trace (prefer final report trace, fall back to parsed log eval_trace)
    trace = (rep.get("trace") if rep and isinstance(rep.get("trace"), list) else None) or (msi_log.get("eval_trace") or [])
    early_steps = msi_log.get("early_steps") or []
    last_step = (
        int(rep["steps_run"]) if (done and rep and rep.get("steps_run") is not None)
        else (msi_log.get("last_step") if msi_log.get("last_step") is not None else (int(trace[-1]["step"]) if trace else 0))
    )
    last_eval = trace[-1] if trace else None
    last_early = early_steps[-1] if early_steps else None

    b0_val = msi_log.get("b0") or {}
    b0_val_kl = (rep or {}).get("b0_val_kl") if (rep and rep.get("b0_val_kl") is not None) else b0_val.get("val_kl")
    b0_guard_kl = (rep or {}).get("guard_b0_kl")

    best_step = (rep or {}).get("best_step")
    best_val_kl = (rep or {}).get("best_val_kl")
    best_delta = (rep or {}).get("best_val_kl_delta_pct")
    best_alpha = (rep or {}).get("best_alpha")
    best_guard_kl = (rep or {}).get("guard_best_kl")
    guard_rejected_steps = int((rep or {}).get("guard_rejected_steps") or 0)
    guard_rejected = bool((rep or {}).get("guard_rejected"))
    if rep is None and trace:
        guard_rejected_steps = sum(1 for r in trace if r.get("guard_ok") is False)
        ok_rows = [r for r in trace if r.get("guard_ok") is not False and r.get("val_kl") is not None]
        if ok_rows:
            best_row = min(ok_rows, key=lambda r: float(r["val_kl"]))
            if b0_val_kl is None or float(best_row["val_kl"]) < float(b0_val_kl) - 1e-6:
                best_step = best_row.get("step")
                best_val_kl = best_row.get("val_kl")
                best_delta = best_row.get("val_kl_delta_pct")
                best_guard_kl = best_row.get("guard_val_kl")

    if done and not rep and msi_log.get("done"):
        dl = msi_log["done"]
        b0_val_kl = b0_val_kl if b0_val_kl is not None else dl.get("b0_val_kl")
        best_val_kl = best_val_kl if best_val_kl is not None else dl.get("best_val_kl")
        best_delta = best_delta if best_delta is not None else dl.get("best_val_kl_delta_pct")
        best_step = best_step if best_step is not None else dl.get("best_step")
        best_alpha = best_alpha if best_alpha is not None else dl.get("best_alpha")

    tc_prog = msi_log.get("teacher_cache_progress") or asus_log.get("teacher_cache_progress")
    tc_ready = bool(hw.get("teacher_cache_ready") or msi_log.get("teacher_cache_reused") or msi_log.get("plan") or rep)
    patch_rcpt = (rep.get("patch_receipt") if rep and isinstance(rep.get("patch_receipt"), dict) else None) or msi_log.get("patch")
    plan = (rep.get("vram_plan") if rep and isinstance(rep.get("vram_plan"), dict) else None) or msi_log.get("plan")

    # Estimate per-node TeacherCache streaming progress from /proc/<pid>/io read_bytes (zero extra SSH/disk reads)
    tc_total_layers = int((tc_prog or {}).get("tot") or 40)
    tc_confirmed_layers = tc_total_layers if tc_ready else int((tc_prog or {}).get("cur") or 0)
    est_fracs = []
    est_etas = []
    for n in active_nodes:
        rb_bytes = int(((n.get("io") or {}).get("read_bytes")) or 0)
        el_s = max(1, int(n.get("elapsed_s") or 0))
        io_mb_s = round(rb_bytes / (1024.0 * 1024.0) / el_s, 1) if rb_bytes > 0 else None
        raw_frac = min(0.98, max(0.0, rb_bytes / float(FITQ_RAW_MODEL_BYTES))) if rb_bytes > 0 else 0.0
        n_log_tc = n.get("teacher_cache_progress") or tc_prog
        n_conf = tc_total_layers if tc_ready else int((n_log_tc or {}).get("cur") or 0)
        n_est_l = tc_total_layers if tc_ready else min(tc_total_layers - 1, max(n_conf, int(raw_frac * tc_total_layers)))
        n_est_f = 1.0 if tc_ready else max(n_conf / float(max(1, tc_total_layers)), raw_frac)
        n_tc_eta = None
        if (not tc_ready) and n["status"] == "running" and rb_bytes > (20 * 1024 ** 3) and el_s >= 30:
            rate_bps = rb_bytes / float(el_s)
            rem_b = max(0.0, float(FITQ_RAW_MODEL_BYTES) - rb_bytes)
            n_tc_eta = int(rem_b / max(1.0, rate_bps))
        n["io_read_mb_s"] = io_mb_s
        n["tc_confirmed_layers"] = n_conf
        n["tc_est_layers"] = n_est_l
        n["tc_est_frac"] = round(n_est_f, 4)
        n["tc_eta_s"] = n_tc_eta
        if n["status"] == "running" and not tc_ready:
            est_fracs.append(n_est_f)
            if n_tc_eta is not None:
                est_etas.append(n_tc_eta)
    tc_est_frac = 1.0 if tc_ready else (min(est_fracs) if est_fracs else (tc_confirmed_layers / float(max(1, tc_total_layers))))
    tc_est_layers_done = tc_total_layers if tc_ready else max(tc_confirmed_layers, int(tc_est_frac * tc_total_layers))
    tc_est_eta_s = None if tc_ready else (max(est_etas) if est_etas else None)

    # Fine-grained stage
    if done:
        stage = "done"
    elif failed:
        stage = "failed"
    elif patch_rcpt or msi_log.get("early_stopped") or (steps_total and last_step >= steps_total and not active):
        stage = "patching"
    elif last_step > 0 or b0_val_kl is not None:
        stage = "training" if last_step > 0 else "b0_eval"
    elif msi_log.get("layer_sync") or msi_log.get("plan"):
        stage = "b0_eval"
    elif msi_log.get("connected") or tc_prog or hw.get("teacher_cache_ready"):
        stage = "teacher_cache"
    elif msi_log.get("listening") or asus_log.get("connected") or rb_disk.get("exists"):
        stage = "connecting" if (msi_log.get("listening") or rb_disk.get("exists")) else "rollback"
    elif active:
        stage = "rollback"
    elif stopped:
        stage = "stopped"
    else:
        stage = "pending"

    # Also detect active patching when final eval step finished while process still running
    if active and steps_total and last_eval and int(last_eval.get("step") or 0) >= int(steps_total):
        stage = "patching"
    elif active and msi_log.get("early_stopped"):
        stage = "patching"

    # Progress estimate (0..100): Rollback 2, Connect 3, TeacherCache 3->38, B0 Eval 38->44, Train 44->92, Patch 92->100
    avg_step_s = (
        float(rep["sec_per_step"]) if (rep and rep.get("sec_per_step") is not None)
        else (float(last_eval["avg_step_s"]) if (last_eval and last_eval.get("avg_step_s") is not None)
              else (float(last_early["step_s"]) if (last_early and last_early.get("step_s") is not None) else None))
    )
    eta_s = None
    if done:
        pct = 100.0
        eta_s = 0
    elif stage == "patching":
        pct = 95.0
    elif stage == "training":
        frac = min(1.0, max(0.0, float(last_step) / max(1, int(steps_total))))
        pct = round(44.0 + frac * 48.0, 1)
        if avg_step_s and avg_step_s > 0:
            rem_steps = max(0, int(steps_total) - int(last_step))
            eta_s = int(rem_steps * avg_step_s)
    elif stage == "b0_eval":
        pct = 40.0
    elif stage == "teacher_cache":
        if tc_prog and tc_prog.get("tot"):
            tc_f = max(tc_est_frac, min(1.0, float(tc_prog.get("cur") or 0) / max(1, int(tc_prog["tot"]))))
            pct = round(5.0 + tc_f * 33.0, 1)
            conf_f = float(tc_prog.get("cur") or 0) / max(1, int(tc_prog["tot"]))
            if conf_f > 0.05 and tc_prog.get("elapsed_s"):
                eta_s = int((float(tc_prog["elapsed_s"]) / conf_f) * (1.0 - conf_f))
            else:
                eta_s = tc_est_eta_s
        else:
            pct = round(5.0 + tc_est_frac * 33.0, 1)
            eta_s = tc_est_eta_s
    elif stage == "connecting":
        pct = 4.0
    elif stage == "rollback":
        pct = 2.0
    else:
        pct = 0.0

    # Rollback metadata merged from disk stat and log
    rb_log = msi_log.get("rollback") or {}
    rollback = {
        "exists": bool(rb_disk.get("exists") or rb_log),
        "bytes": int(rb_disk.get("bytes") or 0),
        "mtime": rb_disk.get("mtime"),
        "tensor_count": rb_log.get("tensor_count"),
        "sidecar_mib": rb_log.get("sidecar_mib"),
        "path": rb_log.get("path"),
    }

    alerts = []
    for n in active_nodes:
        alerts.extend(n["alerts"])
    if guard_rejected:
        alerts.append({"level": "warn", "msg": f"Heal guard rejected all improving steps ({guard_rejected_steps}); kept B0 scales"})

    return {
        "started": started,
        "active": active,
        "done": done,
        "failed": failed,
        "stopped": stopped,
        "status": status,
        "stage": stage,
        "pct": pct,
        "eta_s": eta_s,
        "multi_host": multi_host,
        "world_size": world_size,
        "script_msi_exists": bool(heal_raw.get("script_msi_exists")),
        "script_asus_exists": bool(heal_raw.get("script_asus_exists")),
        "config": cfg,
        "rollback": rollback,
        "teacher_cache": {
            "ready": tc_ready,
            "reused": bool(msi_log.get("teacher_cache_reused")),
            "invalidated": bool(msi_log.get("teacher_cache_invalidated")),
            "progress": tc_prog,
            "total_layers": tc_total_layers,
            "confirmed_layers": tc_confirmed_layers,
            "est_layers_done": tc_est_layers_done,
            "est_frac": round(tc_est_frac, 4),
            "est_eta_s": tc_est_eta_s,
            "raw_model_bytes": FITQ_RAW_MODEL_BYTES,
            "is_estimated": bool(not tc_ready and tc_est_layers_done > tc_confirmed_layers),
            "files": hw.get("files") or [],
            "bytes": int(hw.get("bytes") or 0),
            "meta": hw.get("teacher_cache_meta"),
            "events": msi_log.get("teacher_cache_events") or [],
        },
        "plan": plan,
        "layer_sync": msi_log.get("layer_sync"),
        "b0": {
            "val_kl": b0_val_kl,
            "macro_kl": b0_val.get("macro_kl"),
            "top1_pct": b0_val.get("top1_pct"),
            "elapsed_s": b0_val.get("elapsed_s"),
            "guard_val_kl": b0_guard_kl,
        },
        "training": {
            "step": last_step,
            "steps_total": int(steps_total),
            "avg_step_s": avg_step_s,
            "train_fwd_kl": (last_early or {}).get("train_fwd_kl") if last_early else None,
            "last_lr": (last_eval or {}).get("lr"),
            "last_rms_delta": (last_eval or {}).get("rms_delta"),
            "last_val_kl": (last_eval or {}).get("val_kl"),
            "last_val_kl_delta_pct": (last_eval or {}).get("val_kl_delta_pct"),
            "last_guard_val_kl": (last_eval or {}).get("guard_val_kl"),
            "last_guard_val_delta_pct": (last_eval or {}).get("guard_val_delta_pct"),
            "last_guard_ok": (last_eval or {}).get("guard_ok"),
            "best_step": best_step,
            "best_val_kl": best_val_kl,
            "best_val_kl_delta_pct": best_delta,
            "best_alpha": best_alpha,
            "guard_b0_kl": b0_guard_kl,
            "guard_best_kl": best_guard_kl,
            "guard_max_regress_pct": (rep or {}).get("guard_max_regress_pct") if (rep and rep.get("guard_max_regress_pct") is not None) else cfg.get("guard_max_regress_pct"),
            "guard_rejected_steps": guard_rejected_steps,
            "guard_rejected": guard_rejected,
            "early_stopped": msi_log.get("early_stopped"),
            "peak_vram_gib": (rep or {}).get("peak_vram_gib") or (msi_log.get("done") or {}).get("peak_vram_gib"),
            "train_elapsed_s": (rep or {}).get("train_elapsed_s") or (msi_log.get("done") or {}).get("train_elapsed_s"),
            "total_elapsed_s": (rep or {}).get("total_elapsed_s") or (msi_log.get("done") or {}).get("total_elapsed_s"),
            "trace": trace,
            "early_steps": early_steps,
        },
        "alpha_sweep": (rep or {}).get("alpha_sweep"),
        "patch_receipt": patch_rcpt,
        "report_exists": rep is not None,
        "controls": (rep or {}).get("controls"),
        "nodes": {
            "lead": node_lead,
            "worker": node_work if multi_host else None,
        },
        "alerts": alerts,
    }


def _enrich_fitq_p4(p4_raw: Dict[str, Any], procs_sp1: Dict[str, Any], procs_sp2: Dict[str, Any],
                    sp1: Dict[str, Any], sp2: Dict[str, Any],
                    layers_total: int, p3_done: bool, now_f: float) -> Dict[str, Any]:
    p4_raw = p4_raw if isinstance(p4_raw, dict) else {}
    ps1_list = (procs_sp1.get("procs") or []) if isinstance(procs_sp1, dict) else []
    ps2_list = (procs_sp2.get("procs") or []) if isinstance(procs_sp2, dict) else []
    tmux1 = (procs_sp1.get("tmux") or []) if isinstance(procs_sp1, dict) else []
    tmux2 = (procs_sp2.get("tmux") or []) if isinstance(procs_sp2, dict) else []
    has_p4_tmux = any((t.get("name") or "").startswith("fitq_phase4") for t in (tmux1 + tmux2))

    verify_proc = next((p for p in ps1_list if p.get("module") == "fitq verify"), None)
    eval_proc_msi = next((p for p in ps1_list if p.get("module") == "fitq eval"), None)
    eval_proc_asus = next((p for p in ps2_list if p.get("module") == "fitq eval"), None)
    bkp_proc = next((p for p in ps1_list if p.get("module") == "rsync_backup"), None)

    v_log = p4_raw.get("verify_log") or {}
    v_exit = p4_raw.get("verify_exit")
    e_log_msi = p4_raw.get("eval_log") or {}
    e_log_asus = p4_raw.get("eval_asus_log") or {}
    e_exit_msi = p4_raw.get("eval_exit")
    e_exit_asus = p4_raw.get("eval_asus_exit")
    b_raw = e_log_msi.get("backup") or {}
    b_exit = p4_raw.get("backup_exit")
    eval_shards = p4_raw.get("eval_shards") or {}
    plan_meta = eval_shards.get("plan_meta")
    shard_files = {int(s["idx"]): s for s in (eval_shards.get("shards") or []) if isinstance(s, dict) and s.get("idx") is not None}
    spill = p4_raw.get("spill") or {}
    ref_cache = p4_raw.get("ref_cache") or {}
    ms = p4_raw.get("multisuite")
    ms_done = bool(ms and ms.get("suites"))
    eval_reports = p4_raw.get("eval_reports") or []

    multi_host = bool(
        (isinstance(plan_meta, dict) and plan_meta.get("multi_host"))
        or e_log_asus.get("exists")
        or eval_proc_asus is not None
        or (eval_proc_msi and eval_proc_msi.get("num_shards") and eval_proc_msi["num_shards"] >= 2)
        or (e_log_msi.get("shard_spec") and "/" in str(e_log_msi.get("shard_spec")))
    )
    num_shards = int((plan_meta or {}).get("num_shards") or (2 if multi_host else 1))

    # 1. Verify status
    v_rc = v_exit if v_exit is not None else None
    if verify_proc:
        v_status = "running"
    elif v_rc == 0 or (v_rc is None and v_log.get("status") == "pass"):
        v_status = "done"
    elif (v_rc is not None and v_rc != 0) or v_log.get("status") == "fail":
        v_status = "failed"
    elif v_log.get("exists"):
        v_status = "running"
    else:
        v_status = "pending"
    v_done = v_status == "done"

    trellis_map = v_log.get("trellis_codes") or {}
    trellis_sorted = []
    if isinstance(trellis_map, dict) and trellis_map:
        def _code_bits(name: str) -> float:
            m = re.match(r"^fq(\d+)(?:p(\d+))?$", name)
            if m:
                return float(f"{m.group(1)}.{m.group(2) or '0'}")
            return 99.0
        tot_t = max(1, sum(int(v) for v in trellis_map.values()))
        for k, v in sorted(trellis_map.items(), key=lambda kv: _code_bits(kv[0])):
            trellis_sorted.append({
                "code": k,
                "count": int(v),
                "pct": round(int(v) * 100.0 / tot_t, 1),
            })

    # 2. Per-node eval enrichment
    node_lead = _enrich_fitq_p4_node(
        "lead", "sp1", "MSI Spark", "fitq_phase4_msi",
        0, num_shards, e_log_msi, e_exit_msi, procs_sp1, sp1,
        plan_meta, shard_files.get(0), spill if not multi_host else {},
        ms_done, layers_total, now_f
    )
    node_worker = _enrich_fitq_p4_node(
        "worker", "sp2", "ASUS Spark", "fitq_phase4_asus",
        1, 2, e_log_asus, e_exit_asus, procs_sp2, sp2,
        plan_meta, shard_files.get(1), {},
        ms_done, layers_total, now_f
    ) if multi_host else None

    # Combined eval metrics
    active_nodes = [n for n in (node_lead, node_worker) if n is not None]
    e_done = node_lead["status"] == "done" and (not multi_host or (node_worker and node_worker["status"] == "done"))
    if ms_done and node_lead["exit_code"] in (None, 0):
        e_done = True
    e_failed = any(n["status"] == "failed" for n in active_nodes)
    e_running = any(n["status"] == "running" for n in active_nodes)
    e_stopped = (not e_running and not e_done and not e_failed and any(n["status"] == "stopped" for n in active_nodes))
    e_status = "done" if e_done else ("failed" if e_failed else ("running" if e_running else ("stopped" if e_stopped else "pending")))

    eval_pct = 100.0 if e_done else round(sum(n["pct"] for n in active_nodes) / max(1, len(active_nodes)), 1)
    etas = [n["eta_s"] for n in active_nodes if n["eta_s"] is not None]
    eval_eta_s = max(etas) if etas else None
    eval_elapsed_s = max((n["elapsed_s"] for n in active_nodes), default=0)
    if ms_done and isinstance(ms, dict) and ms.get("elapsed_s"):
        eval_elapsed_s = max(eval_elapsed_s, int(ms["elapsed_s"]))

    if e_done:
        eval_substage = "done"
    elif e_failed:
        eval_substage = "failed"
    elif any(n["substage"] == "merging" for n in active_nodes):
        eval_substage = "merging"
    elif any(n["substage"] == "waiting_remote" for n in active_nodes):
        eval_substage = "waiting_remote"
    elif any(n["substage"] == "scoring" for n in active_nodes):
        eval_substage = "scoring"
    elif any(n["substage"] == "layers" for n in active_nodes):
        eval_substage = "layers"
    elif e_running:
        eval_substage = "loading"
    elif e_stopped:
        eval_substage = "stopped"
    else:
        eval_substage = "pending"

    # 3. Backup status (treat rsync exit 23 with 100% transfer & only chgrp/chown attr errors as done)
    b_rc = b_exit if b_exit is not None else b_raw.get("rc")
    b_attr_only = (
        b_rc == 23
        and bool(b_raw.get("transfer_complete"))
        and int(b_raw.get("attr_only_errors") or 0) > 0
        and int(b_raw.get("other_errors") or 0) == 0
    )
    if bkp_proc or (b_raw.get("started") and b_rc is None and node_lead["has_tmux"]):
        b_status = "running"
    elif b_rc == 0 or b_attr_only:
        b_status = "done"
    elif b_rc is not None and b_rc != 0:
        b_status = "failed"
    elif b_raw.get("started"):
        b_status = "stopped"
    else:
        b_status = "pending"
    b_done = b_status == "done"

    b_pct = 100.0 if b_done else (float(b_raw["pct"]) if b_raw.get("pct") is not None else 0.0)
    b_stage = (
        "done (chgrp skipped)" if b_attr_only
        else ("done" if b_done else (b_status if b_status in ("failed", "stopped") else (b_raw.get("stage") or "pending")))
    )

    # Overall Phase 4 status & weighted progress (Verify 10%, Eval 70%, Backup 20%)
    p4_started = bool(
        verify_proc or eval_proc_msi or eval_proc_asus or bkp_proc or has_p4_tmux
        or v_log.get("exists") or e_log_msi.get("exists") or e_log_asus.get("exists")
        or v_exit is not None or e_exit_msi is not None or e_exit_asus is not None or b_exit is not None
        or (p3_done and p4_raw.get("shards", 0) > 0)
    )
    p4_active = bool(verify_proc or eval_proc_msi or eval_proc_asus or bkp_proc)
    p4_done = bool(v_done and e_done and b_done)
    p4_failed = bool(v_status == "failed" or e_failed or b_status == "failed")

    v_w = 100.0 if v_done else (50.0 if v_status == "running" else 0.0)
    p4_pct = 100.0 if p4_done else round(v_w * 0.10 + eval_pct * 0.70 + b_pct * 0.20, 1)

    if p4_done:
        overall_stage = "done"
    elif p4_failed:
        overall_stage = "failed"
    elif b_status == "running":
        overall_stage = "backup"
    elif e_status == "running":
        overall_stage = "eval"
    elif v_status == "running":
        overall_stage = "verify"
    elif e_done and b_status == "pending":
        overall_stage = "backup_pending"
    elif v_done and e_status == "pending":
        overall_stage = "eval_pending"
    elif p4_started:
        overall_stage = "verify_pending"
    else:
        overall_stage = "idle"

    # Alerts (deduplicated across both nodes)
    alerts = []
    if v_status == "failed":
        alerts.append({"level": "crit", "msg": f"P4 verify failed (exit {v_rc})"})
    if b_status == "failed":
        alerts.append({"level": "crit", "msg": f"P4 NAS backup failed (exit {b_rc})"})
    if b_status == "stopped":
        alerts.append({"level": "warn", "msg": "P4 backup started but no running rsync process"})
    for n in active_nodes:
        alerts.extend(n["alerts"])

    return {
        "exists": bool(p4_raw.get("exists")),
        "started": p4_started,
        "active": p4_active,
        "done": p4_done,
        "failed": p4_failed,
        "overall_stage": overall_stage,
        "pct": p4_pct,
        "has_tmux": has_p4_tmux,
        "multi_host": multi_host,
        "num_shards": num_shards,
        "shards": int(p4_raw.get("shards") or 0),
        "bytes": int(p4_raw.get("bytes") or 0),
        "manifest": bool(p4_raw.get("manifest_exists")),
        "manifest_exists": bool(p4_raw.get("manifest_exists")),
        "manifest_name": p4_raw.get("manifest_name"),
        "manifest_bytes": int(p4_raw.get("manifest_bytes") or 0),
        "manifest_sha256": p4_raw.get("manifest_sha256"),
        "readme": p4_raw.get("readme") or {},
        "script_exists": bool(p4_raw.get("script_exists")),
        "verify": {
            "status": v_status,
            "done": v_done,
            "exit_code": v_rc,
            "proc": verify_proc,
            "receipt": v_log,
            "trellis": trellis_sorted,
        },
        "eval": {
            "status": e_status,
            "done": e_done,
            "substage": eval_substage,
            "multi_host": multi_host,
            "num_shards": num_shards,
            "exit_code": e_exit_msi if e_exit_msi is not None else e_log_msi.get("eval_rc"),
            "fitq_version": e_log_msi.get("fitq_version") or e_log_asus.get("fitq_version"),
            "host": e_log_msi.get("host"),
            "start_ts": e_log_msi.get("start_eval_ts") or e_log_asus.get("start_eval_ts"),
            "end_ts": e_log_msi.get("end_eval_ts"),
            "elapsed_s": eval_elapsed_s,
            "abort_msg": e_log_msi.get("abort_msg"),
            "passes": e_log_msi.get("passes") or [],
            "ref_cache_events": e_log_msi.get("ref_cache_events") or [],
            "ref_cache": ref_cache,
            "plan_meta": plan_meta,
            "shard_files": list(shard_files.values()),
            "spill_dirs": eval_shards.get("spill_dirs") or [],
            "proc": eval_proc_msi,
            "io": node_lead["io"],
            "spill": {
                "dir": spill.get("dir"),
                "files": spill.get("files") or [],
                "pair_bytes": int(spill.get("pair_bytes") or 0),
                "writing_target": None,
            },
            "layers_total": node_lead["layers_total"],
            "est_layers_done": node_lead["layers_done"],
            "est_layers_frac": node_lead["layers_frac"],
            "pct": eval_pct,
            "eta_s": eval_eta_s,
            "nodes": {
                "lead": node_lead,
                "worker": node_worker,
            },
            "multisuite": ms,
            "log_tail": e_log_msi.get("tail") or [],
            "log_mtime": e_log_msi.get("mtime"),
            "log_size": e_log_msi.get("size") or 0,
        },
        "backup": {
            "status": b_status,
            "done": b_done,
            "stage": b_stage,
            "attr_warning": bool(b_attr_only),
            "attr_only_errors": int(b_raw.get("attr_only_errors") or 0),
            "other_errors": int(b_raw.get("other_errors") or 0),
            "exit_code": b_rc,
            "started": bool(b_raw.get("started")),
            "start_ts": b_raw.get("start_ts"),
            "end_ts": b_raw.get("end_ts"),
            "bytes_done": b_raw.get("bytes_done"),
            "bytes_total": int(p4_raw.get("bytes") or 0) or None,
            "pct": round(b_pct, 1),
            "rate": b_raw.get("rate"),
            "eta": b_raw.get("eta"),
            "xfr": b_raw.get("xfr"),
            "last_line": b_raw.get("last_line"),
            "proc": bkp_proc,
        },
        "eval_reports": eval_reports,
        "host": node_lead["host"],
        "alerts": alerts,
    }


def build_fitq_summary() -> Dict[str, Any]:
    now_f = time.time()
    with STATE_LOCK:
        fw = dict(FITQ_WORK_RAW) if FITQ_WORK_RAW else {}
        procs = {k: dict(v) for k, v in FITQ_PROC_BY_NODE.items()}
        sp1 = dict(LIVE_STATE.get("sp1") or {})
        sp2 = dict(LIVE_STATE.get("sp2") or {})
        last_ts = int(FITQ_LAST_UPDATE_TS)
        hist = list(FITQ_HISTORY)

    p2_raw = fw.get("phase2") or {}
    run_gen = _enrich_fitq_p2_run(
        "general", "sp1", "General (MSI)", "fitq_sens_gen",
        p2_raw.get("general") or {}, procs.get("sp1") or {}, sp1, now_f
    )
    run_pers = _enrich_fitq_p2_run(
        "personal", "sp2", "Personal (Asus)", "fitq_sens_pers",
        p2_raw.get("personal") or {}, procs.get("sp2") or {}, sp2, now_f
    )

    p1 = fw.get("phase1") or {}
    p1_done = bool((p1.get("general") or {}).get("exists") and (p1.get("personal") or {}).get("exists"))
    p2_done = run_gen["status"] == "done" and run_pers["status"] == "done"
    merge = fw.get("merge") or {}
    p3 = fw.get("phase3") or {}
    p3_state = p3.get("state") or {}
    p3_clock = p3.get("clock") or {}
    p3_msi_log = p3.get("msi_log") or {}
    p3_asus_log = p3.get("asus_log") or {}
    p3_assembled = p3.get("layers_assembled") or []
    p3_parts = p3.get("layer_parts") or {}
    p3_workers = p3.get("workers") or []
    p3_cap_dirs = p3.get("capture_dirs") or []
    p3_active = any(
        p.get("module") == "fitq.convert.driver"
        for nid in ("sp1", "sp2")
        for p in ((procs.get(nid) or {}).get("procs") or [])
    )
    p3_started = bool(p3_active or p3_state or p3_msi_log.get("exists") or p3_asus_log.get("exists"))
    p3_phase = str(p3_state.get("phase") or "").lower()
    layers_total = int(p3_clock.get("layers_total") or 40)
    assembled_set = {int(x["layer"]) for x in p3_assembled if isinstance(x, dict) and x.get("layer") is not None}
    for lk, lv in (p3_state.get("layers") or {}).items():
        if str(lv).lower() == "assembled" and str(lk).isdigit():
            assembled_set.add(int(lk))
    layers_done = len(assembled_set)
    p3_msi_exit = p3.get("msi_exit")
    p3_asus_exit = p3.get("asus_exit")
    p3_done = (
        p3_phase == "done"
        or bool(p3_clock.get("complete"))
        or (p3_msi_exit == 0 and p3_asus_exit == 0)
    )
    if p3_done and layers_done < layers_total:
        layers_done = layers_total
    merge_done = bool(merge.get("width_map_exists") and (merge.get("hout_merged_exists") or p3_done))

    # Match claims and cumulative clock phases per host
    msi_claims = []
    asus_claims = []
    for lk, part in sorted(p3_parts.items(), key=lambda kv: int(kv[0]) if str(kv[0]).isdigit() else 999):
        li_num = int(lk) if str(lk).isdigit() else -1
        layer_is_assembled = li_num in assembled_set
        for cl in (part.get("expert_claims") or []):
            rec = {
                "layer": li_num,
                "tag": cl.get("tag"),
                "ts": cl.get("ts"),
                "host": cl.get("host"),
                "pid": cl.get("pid"),
                "done": bool(cl.get("done") or layer_is_assembled),
            }
            if cl.get("host") == FITQ_LEAD_HOST:
                msi_claims.append(rec)
            elif cl.get("host") == FITQ_WORKER_HOST:
                asus_claims.append(rec)

    host_phases_map = p3_clock.get("host_phases") or {}
    host_jobs_map = p3_clock.get("host_jobs") or {}
    asus_hb = next((w for w in p3_workers if w.get("host") == FITQ_WORKER_HOST), None)

    p3_msi_node = _enrich_fitq_p3_node(
        "lead", "sp1", "MSI Spark · Lead", "fitq_conv_msi", FITQ_LEAD_HOST,
        p3_msi_log, p3.get("msi_exit"), procs.get("sp1") or {}, sp1,
        msi_claims, host_phases_map.get(FITQ_LEAD_HOST), None, now_f,
        host_jobs_count=host_jobs_map.get(FITQ_LEAD_HOST, 0),
    )
    p3_asus_node = _enrich_fitq_p3_node(
        "worker", "sp2", "ASUS Spark · Worker", "fitq_conv_asus", FITQ_WORKER_HOST,
        p3_asus_log, p3.get("asus_exit"), procs.get("sp2") or {}, sp2,
        asus_claims, host_phases_map.get(FITQ_WORKER_HOST), asus_hb, now_f,
        host_jobs_count=host_jobs_map.get(FITQ_WORKER_HOST, 0),
    )
    live_pids_by_host = {
        FITQ_LEAD_HOST: p3_msi_node.get("pid"),
        FITQ_WORKER_HOST: p3_asus_node.get("pid"),
    }

    # 40-layer Phase 3 state map: 0=pending, 1=capturing, 2=dense, 3=experts, 4=assembled
    layer_states = [0] * layers_total
    layer_details = []
    cap_layer_nums = set()
    for cd in p3_cap_dirs:
        if len(cd) >= 4 and cd[0] == "L" and cd[1:4].isdigit():
            cap_layer_nums.add(int(cd[1:4]))

    merged_caps = {}
    for src_log in (p3_msi_log, p3_asus_log):
        for lk, cv in (src_log.get("captures") or {}).items():
            ent = merged_caps.setdefault(lk, {"slices": [], "total_slices": cv.get("total_slices") or 2})
            ent["total_slices"] = max(ent["total_slices"], cv.get("total_slices") or 2)
            for sl in (cv.get("slices") or []):
                if not any(x.get("idx") == sl.get("idx") for x in ent["slices"]):
                    ent["slices"].append(sl)

    cap_done_map = {}
    for lk, cv in (p3_msi_log.get("layer_captured") or {}).items():
        cap_done_map[lk] = dict(cv)

    rounded_map = {}
    for src_log in (p3_msi_log, p3_asus_log):
        for lk, rv in (src_log.get("layers_rounded") or {}).items():
            rounded_map[lk] = dict(rv)

    open_max_map = {}
    for src_log in (p3_msi_log, p3_asus_log):
        for lk, n_val in (src_log.get("open_chunks_max") or {}).items():
            if int(n_val) > open_max_map.get(lk, 0):
                open_max_map[lk] = int(n_val)

    dense_last = None
    for src_log in (p3_msi_log, p3_asus_log):
        dl = src_log.get("dense_last")
        if isinstance(dl, dict):
            if dense_last is None or (int(dl.get("layer", -1)), str(dl.get("tag", ""))) > (int(dense_last.get("layer", -1)), str(dense_last.get("tag", ""))):
                dense_last = dl

    asm_by_layer = {int(x["layer"]): x for x in p3_assembled if isinstance(x, dict) and x.get("layer") is not None}
    cov_map = p3_state.get("coverage") or {}
    state_layers = p3_state.get("layers") or {}

    active_layer = None
    active_stage = "idle"
    active_layers = []
    sum_open_frac = 0.0
    for i in range(layers_total):
        sk = str(i)
        pt_raw = p3_parts.get(sk)
        pt = dict(pt_raw) if pt_raw else None
        if pt is not None:
            cl_all = pt.get("expert_claims") or []
            cl_done = 0
            cl_active = 0
            cl_stale = 0
            lead_done = lead_act = work_done = work_act = 0
            for cl in cl_all:
                h = cl.get("host")
                is_done_cl = bool(cl.get("done"))
                is_live_cl = (not is_done_cl) and (live_pids_by_host.get(h) is not None) and (cl.get("pid") == live_pids_by_host.get(h))
                cl["status"] = "done" if is_done_cl else ("active" if is_live_cl else "stale")
                if is_done_cl:
                    cl_done += 1
                    if h == FITQ_LEAD_HOST:
                        lead_done += 1
                    elif h == FITQ_WORKER_HOST:
                        work_done += 1
                elif is_live_cl:
                    cl_active += 1
                    if h == FITQ_LEAD_HOST:
                        lead_act += 1
                    elif h == FITQ_WORKER_HOST:
                        work_act += 1
                else:
                    cl_stale += 1
            pt["claims_done"] = cl_done
            pt["claims_active"] = cl_active
            pt["claims_stale"] = cl_stale
            pt["lead_done"] = lead_done
            pt["lead_active"] = lead_act
            pt["work_done"] = work_done
            pt["work_active"] = work_act
            if sk in rounded_map:
                pt["experts_done_count"] = int(rounded_map[sk].get("experts") or 0)
                pt["experts_round_mode"] = rounded_map[sk].get("mode") or ""
        lv = str(state_layers.get(sk) or "").lower()
        code = 0
        if p3_done or i in assembled_set:
            code = 4
        elif pt and (pt.get("expert_claims") or pt.get("expert_sub_done", 0) > 0 or sk in open_max_map or sk in rounded_map):
            code = 3
        elif pt and (pt.get("dense_total", 0) > 0 or pt.get("dense_done", 0) > 0):
            code = 2
        elif lv == "captured_pending":
            code = 2
        elif i in cap_layer_nums or sk in merged_caps or lv == "loop_partial":
            code = 1
        layer_states[i] = code

        # Accurate per-layer fractional progress (0..1)
        l_frac = 0.0
        if code == 4:
            l_frac = 1.0
        elif code in (1, 2, 3):
            cap_f = 1.0 if (sk in cap_done_map or code >= 2) else (
                len((merged_caps.get(sk) or {}).get("slices") or []) / max(1, (merged_caps.get(sk) or {}).get("total_slices") or 2)
            )
            dense_f = 0.0
            ex_f = 0.0
            if pt:
                if pt.get("dense_total"):
                    dense_f = min(1.0, pt.get("dense_done", 0) / float(pt["dense_total"]))
                ex_tot = open_max_map.get(sk) or 0
                if sk in rounded_map and int(rounded_map[sk].get("experts") or 0) >= 384:
                    ex_f = 1.0
                elif ex_tot > 0 and pt.get("claims_done", 0) > 0:
                    ex_f = min(0.99, pt["claims_done"] / float(ex_tot))
                elif pt.get("expert_sub_done", 0) > 0 and ex_tot > 0:
                    ex_f = min(0.95, pt["expert_sub_done"] / float(max(ex_tot * 2, pt["expert_sub_done"] + 1)))
            l_frac = min(0.99, 0.25 * cap_f + 0.10 * dense_f + 0.65 * ex_f)
            sum_open_frac += l_frac
            if active_layer is None:
                active_layer = i
                active_stage = {1: "capturing", 2: "dense", 3: "experts"}[code]

        det = {
            "layer": i,
            "state": code,
            "pct": round(l_frac * 100.0, 1),
            "is_engram": i in (1, 14),
            "assembled": asm_by_layer.get(i),
            "parts": pt,
            "coverage": cov_map.get(sk),
            "capture": merged_caps.get(sk),
            "captured": cap_done_map.get(sk),
            "rounded": rounded_map.get(sk),
            "expert_chunks_total": open_max_map.get(sk),
        }
        layer_details.append(det)
        if code in (1, 2, 3):
            active_layers.append(det)

    # Per-layer wall time & ETA from actual assembled L###.pt timestamps (restart-safe)
    asm_sorted = sorted(p3_assembled, key=lambda x: x.get("mtime") or 0)
    layer_deltas = []
    for idx in range(1, len(asm_sorted)):
        dt = (asm_sorted[idx].get("mtime") or 0) - (asm_sorted[idx - 1].get("mtime") or 0)
        if 30 <= dt <= 21600:
            layer_deltas.append(dt)

    # Clock active GPU-seconds across both hosts (excludes downtime between crashed/restarted runs)
    clk_ph = p3_clock.get("phases") or {}
    clk_active_s = sum(float(clk_ph.get(k) or 0.0) for k in ("capture", "rounding", "packing", "writing", "other"))
    clk_wall_equiv_s = clk_active_s / 2.0 if clk_active_s > 0 else 0.0

    median_layer_s = None
    p3_eta_s = None
    p3_eta_basis = "estimating after L000 assembles"
    if p3_done:
        p3_eta_s = 0
        p3_eta_basis = "completed"
    elif layer_deltas:
        s_del = sorted(layer_deltas)
        mid = len(s_del) // 2
        median_layer_s = s_del[mid] if len(s_del) % 2 else int((s_del[mid - 1] + s_del[mid]) / 2)
        rem = max(0.0, layers_total - (layers_done + sum_open_frac))
        p3_eta_s = int(rem * median_layer_s)
        p3_eta_basis = f"median {median_layer_s / 60:.1f} min/layer ({len(layer_deltas)} inter-layer sample{'s' if len(layer_deltas) != 1 else ''})"
    elif len(asm_sorted) == 1 and clk_wall_equiv_s > 300:
        median_layer_s = int(clk_wall_equiv_s)
        rem = max(0.0, layers_total - (layers_done + sum_open_frac))
        p3_eta_s = int(rem * median_layer_s)
        p3_eta_basis = f"est. {median_layer_s / 60:.1f} min/layer (active compute ÷ 2)"

    p3_pct = 100.0 if p3_done else round(min(99.9, (layers_done + sum_open_frac) * 100.0 / max(1, layers_total)), 1)

    p3_alerts = []
    if p3_started and not p3_done:
        p3_alerts = p3_msi_node["alerts"] + p3_asus_node["alerts"]

    p4_raw = fw.get("phase4") or {}
    p4 = _enrich_fitq_p4(p4_raw, procs.get("sp1") or {}, procs.get("sp2") or {}, sp1, sp2, layers_total, p3_done, now_f)
    p4_done = p4["done"]

    heal_raw = fw.get("heal") or {}
    heal = _enrich_fitq_heal(heal_raw, procs.get("sp1") or {}, procs.get("sp2") or {}, sp1, sp2, now_f)
    heal_done = heal["done"]

    # Overall active phase
    if heal_done:
        active_phase = "done"
        meta_pill = "Heal Done"
    elif heal["started"]:
        active_phase = "heal"
        hs = heal["stage"]
        if heal["failed"]:
            meta_pill = "Heal · Failed"
        elif heal["stopped"]:
            meta_pill = "Heal · Stopped"
        elif hs == "patching":
            meta_pill = "Heal · Patching"
        elif hs == "training":
            meta_pill = f"Heal · s{heal['training']['step']}/{heal['training']['steps_total']}"
        elif hs == "b0_eval":
            meta_pill = "Heal · B0 Eval"
        elif hs == "teacher_cache":
            tc = heal["teacher_cache"]
            tcp = tc.get("progress") or {}
            if tcp.get("cur") and tcp.get("tot"):
                meta_pill = f"Heal · TC {tcp['cur']}/{tcp['tot']}"
            elif tc.get("est_layers_done"):
                meta_pill = f"Heal · TC ~{tc['est_layers_done']}/{tc.get('total_layers') or 40}"
            else:
                meta_pill = "Heal · TCache"
        elif hs == "connecting":
            meta_pill = "Heal · Connect"
        elif hs == "rollback":
            meta_pill = "Heal · Rollback"
        else:
            meta_pill = "Heal"
    elif p4_done:
        active_phase = "done"
        meta_pill = "Done"
    elif p4["started"]:
        active_phase = "phase4"
        if p4["failed"]:
            meta_pill = "P4 · Failed"
        elif p4["backup"]["status"] == "running":
            bp = p4["backup"]["pct"]
            meta_pill = f"P4 · Backup {bp:.0f}%" if bp > 0 else "P4 · Backup"
        elif p4["eval"]["status"] == "running":
            es = p4["eval"]["substage"]
            if p4["eval"].get("multi_host"):
                nl = p4["eval"]["nodes"]["lead"]
                nw = p4["eval"]["nodes"]["worker"]
                if es == "merging":
                    meta_pill = "P4 · Merging"
                elif es == "waiting_remote":
                    meta_pill = f"P4 · Wait A {nw['layers_done'] or 0}/{nw['layers_total']}" if nw else "P4 · Wait"
                elif (nl.get("layers_done") is not None) or (nw and nw.get("layers_done") is not None):
                    meta_pill = f"P4 · M {nl['layers_done'] or 0} · A {(nw or {}).get('layers_done') or 0}/{nl['layers_total']}"
                else:
                    meta_pill = "P4 · 2-Spark Eval"
            elif es == "layers" and p4["eval"]["est_layers_done"] is not None:
                meta_pill = f"P4 · Eval {p4['eval']['est_layers_done']}/{p4['eval']['layers_total']}"
            elif es == "scoring":
                meta_pill = "P4 · Scoring"
            else:
                meta_pill = "P4 · Eval"
        elif p4["eval"]["done"] and p4["backup"]["status"] == "pending":
            meta_pill = "P4 · Eval Done"
        elif p4["verify"]["done"] and p4["eval"]["status"] == "pending":
            meta_pill = "P4 · Verify ✓"
        else:
            meta_pill = "P4 · Verify"
    elif p3_started:
        active_phase = "phase3"
        meta_pill = f"P3 · {layers_done}/{layers_total}"
    elif merge_done:
        active_phase = "merge_done"
        meta_pill = "P2 Done"
    elif p2_done:
        active_phase = "merge"
        meta_pill = "Merge"
    elif run_gen["status"] in ("running", "failed", "missing") or run_pers["status"] in ("running", "failed", "missing"):
        active_phase = "phase2"
        avg_pct = (run_gen["pct"] + run_pers["pct"]) / 2.0
        meta_pill = f"P2 · {avg_pct:.0f}%"
    elif p1_done:
        active_phase = "phase1_done"
        meta_pill = "P1 Done"
    else:
        active_phase = "idle"
        meta_pill = "Idle"

    all_alerts = (
        heal["alerts"] if heal["started"]
        else (p4["alerts"] if p4["started"] else (p3_alerts if p3_started else (run_gen["alerts"] + run_pers["alerts"])))
    )
    if any(a["level"] == "crit" for a in all_alerts):
        overall_health = "crit"
    elif any(a["level"] == "warn" for a in all_alerts):
        overall_health = "warn"
    elif run_gen["status"] == "running" or run_pers["status"] == "running" or p3_active or p4["active"] or p4_done or heal["active"] or heal_done:
        overall_health = "ok"
    else:
        overall_health = "warn"

    p2_eta_s = None
    if run_gen["eta_s"] is not None or run_pers["eta_s"] is not None:
        etas = [x for x in (run_gen["eta_s"], run_pers["eta_s"]) if x is not None]
        p2_eta_s = max(etas) if etas else None

    return {
        "server_ts": int(now_f),
        "last_poll_ts": last_ts,
        "available": bool(fw),
        "fitq_version": "2.0.3",
        "active_phase": active_phase,
        "overall_health": overall_health,
        "meta_pill": meta_pill,
        "work_dir": fw.get("work_dir") or FITQ_WORK_DIR,
        "out_dir": fw.get("out_dir") or FITQ_OUT_DIR,
        "workspace_disk": fw.get("disk") or {},
        "pipeline": {
            "p1_done": p1_done,
            "p2_done": p2_done,
            "p2_pct": round((run_gen["pct"] + run_pers["pct"]) / 2.0, 1),
            "p2_eta_s": p2_eta_s,
            "merge_done": merge_done,
            "p3_active": p3_active,
            "p3_started": p3_started,
            "p3_done": p3_done,
            "p3_pct": p3_pct,
            "p3_layers_done": layers_done,
            "p3_layers_total": layers_total,
            "p3_eta_s": p3_eta_s,
            "p4_started": p4["started"],
            "p4_active": p4["active"],
            "p4_pct": p4["pct"],
            "p4_verify_done": p4["verify"]["done"],
            "p4_eval_done": p4["eval"]["done"],
            "p4_backup_done": p4["backup"]["done"],
            "p4_done": p4_done,
            "heal_started": heal["started"],
            "heal_active": heal["active"],
            "heal_done": heal_done,
            "heal_pct": heal["pct"],
            "heal_stage": heal["stage"],
        },
        "phase1": p1,
        "phase2": {"general": run_gen, "personal": run_pers},
        "merge": merge,
        "phase3": {
            "active": p3_active,
            "started": p3_started,
            "done": p3_done,
            "state": p3_state or None,
            "clock": p3_clock or None,
            "elastic": p3.get("elastic"),
            "layers_done": layers_done,
            "layers_total": layers_total,
            "active_layer": active_layer,
            "active_stage": active_stage,
            "pct": p3_pct,
            "median_layer_s": median_layer_s,
            "eta_s": p3_eta_s,
            "eta_basis": p3_eta_basis,
            "layer_states": layer_states,
            "layer_details": layer_details,
            "active_layers": active_layers,
            "active_detail": layer_details[active_layer] if (active_layer is not None and active_layer < len(layer_details)) else None,
            "width_map_summary": p3_msi_log.get("width_map_summary") or p3_asus_log.get("width_map_summary"),
            "valid_mask_line": p3_msi_log.get("valid_mask_line") or p3_asus_log.get("valid_mask_line"),
            "long_ctx_line": p3_msi_log.get("long_ctx_line") or p3_asus_log.get("long_ctx_line"),
            "below_3b_line": p3_msi_log.get("below_3b_line") or p3_asus_log.get("below_3b_line"),
            "dense_last": dense_last,
            "mtp_assembled": bool(p3.get("mtp_assembled") or p3_done),
            "head_done": bool(p3.get("head_done") or p3_done),
            "nodes": {
                "lead": p3_msi_node,
                "worker": p3_asus_node,
            },
            "msi_log": p3_msi_log,
            "msi_exit": p3.get("msi_exit"),
            "asus_log": p3_asus_log,
            "asus_exit": p3.get("asus_exit"),
            "msi_procs": [p for p in ((procs.get("sp1") or {}).get("procs") or []) if "convert" in (p.get("module") or "")],
            "asus_procs": [p for p in ((procs.get("sp2") or {}).get("procs") or []) if "convert" in (p.get("module") or "")],
            "alerts": p3_alerts,
        },
        "phase4": p4,
        "heal": heal,
        "alerts": all_alerts,
        "history": hist,
    }


def _record_fitq_history(now_f: float) -> None:
    """Record 1-minute resolution sample in memory (up to 72h)."""
    if not LIVE_STATE:
        return
    sp1 = LIVE_STATE.get("sp1") or {}
    sp2 = LIVE_STATE.get("sp2") or {}
    p1 = FITQ_PROC_BY_NODE.get("sp1") or {}
    p2 = FITQ_PROC_BY_NODE.get("sp2") or {}

    def _pick_proc(proc_map):
        ps = proc_map.get("procs") or []
        return (
            next((p for p in ps if p.get("module") == "fitq heal"), None)
            or next((p for p in ps if p.get("module") == "fitq.convert.driver"), None)
            or next((p for p in ps if p.get("module") == "fitq eval"), None)
            or next((p for p in ps if p.get("module") == "fitq verify"), None)
            or next((p for p in ps if p.get("module") == "fitq.budget.fisher_sens"), None)
            or (ps[0] if ps else None)
        )

    pr1 = _pick_proc(p1)
    pr2 = _pick_proc(p2)
    m1 = sp1.get("memory") or {}
    m2 = sp2.get("memory") or {}
    g1 = sp1.get("gpu") or {}
    g2 = sp2.get("gpu") or {}
    pt = {
        "ts": int(now_f),
        "m1_avail": round(m1["avail_mib"] / 1024.0, 2) if m1.get("avail_mib") is not None else None,
        "m1_swap": round(m1["swap_used_mib"] / 1024.0, 2) if m1.get("swap_used_mib") is not None else None,
        "m1_hwm": round(pr1["vm_hwm_kb"] / (1024.0 * 1024.0), 2) if pr1 and pr1.get("vm_hwm_kb") is not None else None,
        "m1_rss": round(pr1["vm_rss_kb"] / (1024.0 * 1024.0), 2) if pr1 and pr1.get("vm_rss_kb") is not None else None,
        "g1_temp": g1.get("temp"),
        "g1_util": g1.get("util"),
        "m2_avail": round(m2["avail_mib"] / 1024.0, 2) if m2.get("avail_mib") is not None else None,
        "m2_swap": round(m2["swap_used_mib"] / 1024.0, 2) if m2.get("swap_used_mib") is not None else None,
        "m2_hwm": round(pr2["vm_hwm_kb"] / (1024.0 * 1024.0), 2) if pr2 and pr2.get("vm_hwm_kb") is not None else None,
        "m2_rss": round(pr2["vm_rss_kb"] / (1024.0 * 1024.0), 2) if pr2 and pr2.get("vm_rss_kb") is not None else None,
        "g2_temp": g2.get("temp"),
        "g2_util": g2.get("util"),
    }
    cur_bucket = int(now_f) // 60
    if FITQ_HISTORY and (int(FITQ_HISTORY[-1]["ts"]) // 60) == cur_bucket:
        FITQ_HISTORY[-1] = pt
    else:
        FITQ_HISTORY.append(pt)


def run_poll_once() -> List[Dict[str, Any]]:
    global LAST_POLL_TS, LAST_POLL_DURATION_MS, POLL_IN_PROGRESS
    with STATE_LOCK:
        if POLL_IN_PROGRESS:
            return list(LIVE_STATE.values())
        POLL_IN_PROGRESS = True

    t0 = time.time()
    try:
        results: List[Optional[Dict[str, Any]]] = [None] * len(NODES)
        threads = []

        def worker(idx: int, n: Dict[str, Any]) -> None:
            results[idx] = poll_node(n)

        for i, node in enumerate(NODES):
            t = threading.Thread(target=worker, args=(i, node), daemon=True)
            t.start()
            threads.append(t)
        for t in threads:
            t.join(timeout=20)

        valid_results = [r for r in results if r is not None]
        if valid_results:
            persist_poll_results(valid_results)
            with STATE_LOCK:
                global FITQ_LAST_UPDATE_TS
                for r in valid_results:
                    LIVE_STATE[r["id"]] = r
                    if "_fitq_proc" in r:
                        FITQ_PROC_BY_NODE[r["id"]] = r["_fitq_proc"]
                    if "_fitq_work" in r:
                        FITQ_WORK_RAW.clear()
                        FITQ_WORK_RAW.update(r["_fitq_work"])
                        FITQ_LAST_UPDATE_TS = time.time()
                LAST_POLL_TS = time.time()
                LAST_POLL_DURATION_MS = int(round((LAST_POLL_TS - t0) * 1000))
                _record_fitq_history(LAST_POLL_TS)
                FITQ_CACHE["ts"] = 0.0
                rebuild_overview_cache()
                METRICS_CACHE.clear()
        return valid_results
    finally:
        with STATE_LOCK:
            POLL_IN_PROGRESS = False


def poller_loop(stop_event: threading.Event) -> None:
    while not stop_event.is_set():
        try:
            threads = [threading.Thread(target=run_poll_once, daemon=True)]
            if VPS_CFG:
                threads.append(threading.Thread(target=run_vps_poll_once, daemon=True))
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=20)
        except Exception as exc:
            sys.stderr.write(f"[poller] error: {exc}\n")
            sys.stderr.flush()
        stop_event.wait(POLL_INTERVAL)


def downsample_rows(rows: List[Dict[str, Any]], max_points: int = 180) -> List[Dict[str, Any]]:
    if len(rows) <= max_points:
        return rows
    step = len(rows) / float(max_points)
    out = []
    idx = 0.0
    while int(idx) < len(rows):
        out.append(rows[int(idx)])
        idx += step
    if out[-1] != rows[-1]:
        out.append(rows[-1])
    return out


class SparkMonitorHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self) -> None:
        super().setup()
        try:
            self.connection.settimeout(15.0)
        except Exception:
            pass

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _accepts_gzip(self) -> bool:
        ae = self.headers.get("Accept-Encoding", "")
        return "gzip" in ae.lower()

    def _send_bytes(
        self,
        raw: bytes,
        gz: Optional[bytes],
        content_type: str,
        status: int = 200,
        cache_control: str = "no-store",
        etag: str = "",
    ) -> None:
        if etag and self.headers.get("If-None-Match") == etag:
            self.send_response(HTTPStatus.NOT_MODIFIED)
            self.send_header("ETag", etag)
            self.send_header("Cache-Control", cache_control)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        use_gz = gz is not None and self._accepts_gzip() and len(raw) >= 512
        body = gz if use_gz else raw
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            if use_gz:
                self.send_header("Content-Encoding", "gzip")
                self.send_header("Vary", "Accept-Encoding")
            if etag:
                self.send_header("ETag", etag)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", cache_control)
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, OSError):
            return

    def _send_json(self, payload: Any, status: int = 200) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        gz = gzip.compress(raw, compresslevel=5) if len(raw) >= 512 else None
        self._send_bytes(raw, gz, "application/json; charset=utf-8", status=status)

    def _read_json_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0 or length > 1024 * 1024:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def _check_auth(self, mutating: bool = False) -> bool:
        # Allow local loopback /healthz checks without Tailscale user header
        client_ip = (self.client_address[0] if self.client_address else "")
        parsed_path = urllib.parse.urlparse(self.path).path
        xff = (self.headers.get("X-Forwarded-For") or "").strip()
        if not mutating and parsed_path == "/healthz" and not xff and client_ip in ("127.0.0.1", "::1"):
            return True
        allowed = {str(u).strip().lower() for u in CFG.get("allowed_tailscale_users", []) if str(u).strip()}
        if not allowed:
            return True
        ts_user = (self.headers.get("Tailscale-User-Login") or "").strip().lower()
        if not ts_user or ts_user not in allowed:
            self._send_json({"error": "Forbidden: authorized Tailscale user required"}, 403)
            return False
        if mutating:
            allowed_origins = {str(o).strip().lower() for o in CFG.get("allowed_origins", []) if str(o).strip()}
            origin = (self.headers.get("Origin") or "").strip().lower()
            if allowed_origins and origin and origin not in allowed_origins:
                self._send_json({"error": "Forbidden: invalid Origin"}, 403)
                return False
        return True

    def do_GET(self) -> None:
        if not self._check_auth(mutating=False):
            return
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path == "/healthz":
            with STATE_LOCK:
                online_cnt = sum(1 for n in NODES if (LIVE_STATE.get(n["id"]) or {}).get("online"))
                last_p = int(LAST_POLL_TS)
                poll_ms = LAST_POLL_DURATION_MS
                vps_online = bool(VPS_LIVE.get("online"))
                router_online = bool(ROUTER_LIVE.get("online"))
                vps_last_p = int(VPS_LAST_POLL_TS)
            self._send_json(
                {
                    "ok": True,
                    "uptime_s": int(time.time() - SERVER_START_TS),
                    "last_poll_ts": last_p,
                    "poll_ms": poll_ms,
                    "nodes_online": online_cnt,
                    "nodes_total": len(NODES),
                    "vps_online": vps_online,
                    "router_online": router_online,
                    "last_vps_poll_ts": vps_last_p,
                }
            )
            return

        if path == "/" or path == "/index.html":
            index_path = os.path.join(STATIC_DIR, "index.html")
            if not os.path.isfile(index_path):
                self._send_json({"error": "index.html missing"}, 404)
                return
            st = os.stat(index_path)
            sig = (st.st_mtime_ns, st.st_size)
            with STATE_LOCK:
                if STATIC_CACHE["sig"] != sig:
                    with open(index_path, "rb") as f:
                        raw = f.read()
                    STATIC_CACHE["raw"] = raw
                    STATIC_CACHE["gz"] = gzip.compress(raw, compresslevel=6)
                    STATIC_CACHE["etag"] = f'"{hashlib.md5(raw).hexdigest()[:16]}"'
                    STATIC_CACHE["sig"] = sig
                raw = STATIC_CACHE["raw"]
                gz = STATIC_CACHE["gz"]
                etag = STATIC_CACHE["etag"]
            self._send_bytes(raw, gz, "text/html; charset=utf-8", cache_control="no-cache", etag=etag)
            return

        if path == "/api/overview":
            with STATE_LOCK:
                if not OVERVIEW_CACHE["raw"]:
                    rebuild_overview_cache()
                raw = OVERVIEW_CACHE["raw"]
                gz = OVERVIEW_CACHE["gz"]
                etag = OVERVIEW_CACHE["etag"]
            self._send_bytes(raw, gz, "application/json; charset=utf-8", cache_control="no-cache", etag=etag)
            return

        if path == "/api/mode":
            self._send_json(get_cluster_state())
            return

        if path == "/api/abliteration":
            self._send_json(get_abliteration_state())
            return

        if path == "/api/metrics":
            hours = round(max(0.25, min(168.0, float(qs.get("hours", ["6"])[0]))), 2)
            now_f = time.time()
            with STATE_LOCK:
                cached = METRICS_CACHE.get(hours)
                if cached and (now_f - cached["ts"]) < 30.0:
                    raw, gz, etag = cached["raw"], cached["gz"], cached["etag"]
                    self._send_bytes(raw, gz, "application/json; charset=utf-8", cache_control="no-cache", etag=etag)
                    return

            since_ts = int(now_f - hours * 3600)
            conn = get_db()
            out: Dict[str, List[Dict[str, Any]]] = {}
            for n in NODES:
                rows = conn.execute(
                    """
                    SELECT ts, online, gpu_temp, gpu_util, gpu_power, gpu_mem_mib,
                           cpu_temp, cpu_pct, load_1m, mem_total_mib, mem_used_mib,
                           cx7_rx_bps, cx7_tx_bps, cx7_rx_bytes, cx7_tx_bytes,
                           llm_decode_tok_s, llm_prefill_tok_s, llm_ttft_ms, llm_tpot_ms,
                           llm_kv_pct, llm_kv_cached_pct, llm_running
                    FROM samples
                    WHERE node_id = ? AND ts >= ?
                    ORDER BY ts ASC
                    """,
                    (n["id"], since_ts),
                ).fetchall()
                out[n["id"]] = downsample_rows([dict(r) for r in rows], 160)
            conn.close()
            raw = json.dumps({"hours": hours, "series": out}, ensure_ascii=False).encode("utf-8")
            gz = gzip.compress(raw, compresslevel=5)
            etag = f'"{hashlib.md5(raw).hexdigest()[:16]}"'
            with STATE_LOCK:
                METRICS_CACHE[hours] = {"ts": now_f, "raw": raw, "gz": gz, "etag": etag}
            self._send_bytes(raw, gz, "application/json; charset=utf-8", cache_control="no-cache", etag=etag)
            return

        if path == "/api/vps/summary":
            self._send_json(build_vps_summary())
            return

        if path == "/api/fitq/summary":
            self._send_json(build_fitq_summary())
            return

        if path == "/api/vps/metrics":
            try:
                hours = round(max(0.25, min(168.0, float(qs.get("hours", ["6"])[0]))), 2)
            except Exception:
                hours = 6.0
            now_f = time.time()
            with STATE_LOCK:
                cached = VPS_METRICS_CACHE.get(hours)
                if cached and (now_f - cached["ts"]) < 30.0:
                    self._send_bytes(cached["raw"], cached["gz"], "application/json; charset=utf-8",
                                     cache_control="no-cache", etag=cached["etag"])
                    return
            since_ts = int(now_f - hours * 3600)
            conn = get_db()
            rows = conn.execute(
                """
                SELECT ts, online, cpu_pct, load_1m, mem_used_kb, mem_total_kb, disk_used_pct,
                       disk_read_bps, disk_write_bps, net_rx_bps, net_tx_bps, ping4_ms, ping6_ms,
                       health_foreign4_ok, health_foreign4_ms, health_foreign6_ok, health_foreign6_ms,
                       xray_conns, xray_conns_v6, xray_running, router_online,
                       ssh_events_1h, ssh_events_24h, ssh_ips_1h, ssh_ips_24h, ssh_users_24h,
                       f2b_active, f2b_currently_failed, f2b_total_failed,
                       f2b_currently_banned, f2b_total_banned
                FROM vps_samples
                WHERE ts >= ?
                ORDER BY ts ASC
                """,
                (since_ts,),
            ).fetchall()
            conn.close()
            rows_out = downsample_rows([dict(r) for r in rows], 180)
            raw = json.dumps({"hours": hours, "rows": rows_out}, ensure_ascii=False).encode("utf-8")
            gz = gzip.compress(raw, compresslevel=5)
            etag = f'"{hashlib.md5(raw).hexdigest()[:16]}"'
            with STATE_LOCK:
                VPS_METRICS_CACHE[hours] = {"ts": now_f, "raw": raw, "gz": gz, "etag": etag}
            self._send_bytes(raw, gz, "application/json; charset=utf-8", cache_control="no-cache", etag=etag)
            return

        if path == "/api/sessions":
            node = (qs.get("node", [""])[0] or "").strip()
            category = (qs.get("category", [""])[0] or "").strip()
            q = (qs.get("q", [""])[0] or "").strip().lower()
            limit = min(300, max(1, int(qs.get("limit", ["120"])[0])))

            clauses = []
            params: List[Any] = []
            if node:
                clauses.append("node_id = ?")
                params.append(node)
            if category:
                clauses.append("category = ?")
                params.append(category)
            if q:
                clauses.append("(lower(title) LIKE ? OR lower(engine) LIKE ? OR lower(detail) LIKE ? OR lower(notes) LIKE ? OR lower(tags) LIKE ?)")
                like = f"%{q}%"
                params.extend([like, like, like, like, like])

            where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""
            conn = get_db()
            rows = conn.execute(
                f"""
                SELECT * FROM sessions
                {where_sql}
                ORDER BY CASE WHEN status = 'running' THEN 0 ELSE 1 END, started_at DESC
                LIMIT ?
                """,
                params + [limit],
            ).fetchall()
            conn.close()
            self._send_json({"sessions": [dict(r) for r in rows]})
            return

        if path == "/api/schedules":
            conn = get_db()
            rows = conn.execute(
                """
                SELECT * FROM schedules
                ORDER BY
                    CASE status
                        WHEN 'in_progress' THEN 0
                        WHEN 'planned' THEN 1
                        WHEN 'done' THEN 2
                        ELSE 3
                    END,
                    scheduled_start ASC
                """
            ).fetchall()
            conn.close()
            self._send_json({"schedules": [dict(r) for r in rows]})
            return

        self._send_json({"error": "Not found"}, 404)

    def do_POST(self) -> None:
        if not self._check_auth(mutating=True):
            return
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        if path == "/api/poll":
            run_poll_once()
            run_vps_poll_once()
            self._send_json({"ok": True, "ts": int(time.time())})
            return

        if path == "/api/mode/set":
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json({"error": "Invalid JSON"}, 400)
                return
            mode = (body.get("mode") or "").strip()
            if mode not in CLUSTER_MODES:
                self._send_json({"error": f"unknown mode, expected one of {sorted(CLUSTER_MODES)}"}, 400)
                return
            with MODE_LOCK:
                if MODE_SWITCH.get("running") or ABLIT_SWITCH.get("running"):
                    self._send_json(
                        {"error": "another cluster operation is already in progress", "switching": _switch_status()},
                        409,
                    )
                    return
                MODE_SWITCH.update(
                    {
                        "running": True, "done": False, "mode": mode,
                        "started_ts": time.time(), "steps": [],
                        "error": None, "result": None,
                    }
                )
            threading.Thread(target=_mode_switch_worker, args=(mode,), daemon=True).start()
            self._send_json({"ok": True, "switching": _switch_status()})
            return

        if path == "/api/abliteration/set":
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json({"error": "Invalid JSON"}, 400)
                return
            if not isinstance(body.get("enabled"), bool):
                self._send_json({"error": "enabled must be true or false"}, 400)
                return
            enabled = body["enabled"]
            with MODE_LOCK:
                if MODE_SWITCH.get("running") or ABLIT_SWITCH.get("running"):
                    self._send_json(
                        {"error": "another cluster operation is already in progress", "switching": _ablit_status()},
                        409,
                    )
                    return
                ABLIT_SWITCH.update(
                    {
                        "running": True, "done": False, "enabled": enabled,
                        "started_ts": time.time(), "steps": [],
                        "error": None, "result": None,
                    }
                )
            threading.Thread(target=_abliteration_worker, args=(enabled,), daemon=True).start()
            self._send_json({"ok": True, "switching": _ablit_status()})
            return

        if path == "/api/sessions":
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json({"error": "Invalid JSON"}, 400)
                return
            title = (body.get("title") or "").strip()
            if not title:
                self._send_json({"error": "title is required"}, 400)
                return
            node_id = (body.get("node_id") or "sp1").strip()
            category = (body.get("category") or "other").strip()
            engine = (body.get("engine") or "").strip()
            detail = (body.get("detail") or "").strip()
            tags = (body.get("tags") or "").strip()
            notes = (body.get("notes") or "").strip()
            status = (body.get("status") or "completed").strip()
            now_ts = int(time.time())
            started_at = int(body.get("started_at") or now_ts)
            ended_at = body.get("ended_at")
            if status == "completed" and not ended_at:
                ended_at = now_ts

            conn = get_db()
            with conn:
                cur = conn.execute(
                    """
                    INSERT INTO sessions (
                        fingerprint, node_id, category, title, engine, detail,
                        started_at, last_seen_at, ended_at, status,
                        tags, notes, source
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'manual')
                    """,
                    (
                        f"manual:{now_ts}",
                        node_id,
                        category,
                        title,
                        engine,
                        detail,
                        started_at,
                        now_ts,
                        ended_at,
                        status,
                        tags,
                        notes,
                    ),
                )
                row = conn.execute("SELECT * FROM sessions WHERE id = ?", (cur.lastrowid,)).fetchone()
            conn.close()
            self._send_json({"session": dict(row)}, 201)
            return

        if path == "/api/schedules":
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json({"error": "Invalid JSON"}, 400)
                return
            title = (body.get("title") or "").strip()
            scheduled_start = (body.get("scheduled_start") or "").strip()
            if not title or not scheduled_start:
                self._send_json({"error": "title and scheduled_start are required"}, 400)
                return
            node_id = (body.get("node_id") or "any").strip()
            category = (body.get("category") or "llm").strip()
            estimated_hours = float(body.get("estimated_hours") or 2.0)
            est_mem_gb = float(body.get("est_mem_gb") or 0.0)
            status = (body.get("status") or "planned").strip()
            notes = (body.get("notes") or "").strip()
            now_ts = int(time.time())

            conn = get_db()
            with conn:
                cur = conn.execute(
                    """
                    INSERT INTO schedules (
                        title, node_id, category, scheduled_start,
                        estimated_hours, est_mem_gb, status, notes, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (title, node_id, category, scheduled_start, estimated_hours, est_mem_gb, status, notes, now_ts),
                )
                row = conn.execute("SELECT * FROM schedules WHERE id = ?", (cur.lastrowid,)).fetchone()
            conn.close()
            self._send_json({"schedule": dict(row)}, 201)
            return

        self._send_json({"error": "Not found"}, 404)

    def do_PATCH(self) -> None:
        if not self._check_auth(mutating=True):
            return
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        m_sess = re.match(r"^/api/sessions/(\d+)$", path)
        if m_sess:
            sid = int(m_sess.group(1))
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json({"error": "Invalid JSON"}, 400)
                return
            allowed = ("title", "category", "engine", "detail", "tags", "notes", "status")
            sets = []
            params: List[Any] = []
            for k in allowed:
                if k in body:
                    sets.append(f"{k} = ?")
                    params.append(body[k])
            if body.get("status") == "completed":
                sets.append("ended_at = COALESCE(ended_at, ?)")
                params.append(int(time.time()))
            if not sets:
                self._send_json({"error": "No fields to update"}, 400)
                return
            conn = get_db()
            with conn:
                conn.execute(f"UPDATE sessions SET {', '.join(sets)} WHERE id = ?", params + [sid])
                row = conn.execute("SELECT * FROM sessions WHERE id = ?", (sid,)).fetchone()
            conn.close()
            if not row:
                self._send_json({"error": "Not found"}, 404)
                return
            self._send_json({"session": dict(row)})
            return

        m_sched = re.match(r"^/api/schedules/(\d+)$", path)
        if m_sched:
            sid = int(m_sched.group(1))
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json({"error": "Invalid JSON"}, 400)
                return
            allowed = ("title", "node_id", "category", "scheduled_start", "estimated_hours", "est_mem_gb", "status", "notes")
            sets = []
            params = []
            for k in allowed:
                if k in body:
                    sets.append(f"{k} = ?")
                    params.append(body[k])
            if not sets:
                self._send_json({"error": "No fields to update"}, 400)
                return
            conn = get_db()
            with conn:
                conn.execute(f"UPDATE schedules SET {', '.join(sets)} WHERE id = ?", params + [sid])
                row = conn.execute("SELECT * FROM schedules WHERE id = ?", (sid,)).fetchone()
            conn.close()
            if not row:
                self._send_json({"error": "Not found"}, 404)
                return
            self._send_json({"schedule": dict(row)})
            return

        self._send_json({"error": "Not found"}, 404)

    def do_DELETE(self) -> None:
        if not self._check_auth(mutating=True):
            return
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        m_sess = re.match(r"^/api/sessions/(\d+)$", path)
        if m_sess:
            sid = int(m_sess.group(1))
            conn = get_db()
            with conn:
                conn.execute("DELETE FROM sessions WHERE id = ?", (sid,))
            conn.close()
            self._send_json({"ok": True})
            return

        m_sched = re.match(r"^/api/schedules/(\d+)$", path)
        if m_sched:
            sid = int(m_sched.group(1))
            conn = get_db()
            with conn:
                conn.execute("DELETE FROM schedules WHERE id = ?", (sid,))
            conn.close()
            self._send_json({"ok": True})
            return

        self._send_json({"error": "Not found"}, 404)




def _seed_fitq_history_from_db() -> None:
    """Seed in-memory 72h FITQ_HISTORY ring from existing SQLite samples on startup (read-only)."""
    try:
        cutoff = int(time.time()) - 72 * 3600
        conn = get_db()
        try:
            rows = conn.execute(
                "SELECT ts, node_id, mem_avail_mib, swap_used_mib, gpu_temp, gpu_util "
                "FROM samples WHERE ts >= ? AND node_id IN ('sp1', 'sp2') ORDER BY ts ASC",
                (cutoff,),
            ).fetchall()
        finally:
            conn.close()
        buckets: Dict[int, Dict[str, Any]] = {}
        for r in rows:
            b_ts = (int(r["ts"]) // 60) * 60
            pt = buckets.get(b_ts)
            if pt is None:
                pt = {
                    "ts": b_ts,
                    "m1_avail": None, "m1_swap": None, "m1_hwm": None, "m1_rss": None,
                    "g1_temp": None, "g1_util": None,
                    "m2_avail": None, "m2_swap": None, "m2_hwm": None, "m2_rss": None,
                    "g2_temp": None, "g2_util": None,
                }
                buckets[b_ts] = pt
            nid = r["node_id"]
            if nid == "sp1":
                if r["mem_avail_mib"] is not None:
                    pt["m1_avail"] = round(float(r["mem_avail_mib"]) / 1024.0, 2)
                if r["swap_used_mib"] is not None:
                    pt["m1_swap"] = round(float(r["swap_used_mib"]) / 1024.0, 2)
                if r["gpu_temp"] is not None:
                    pt["g1_temp"] = float(r["gpu_temp"])
                if r["gpu_util"] is not None:
                    pt["g1_util"] = float(r["gpu_util"])
            elif nid == "sp2":
                if r["mem_avail_mib"] is not None:
                    pt["m2_avail"] = round(float(r["mem_avail_mib"]) / 1024.0, 2)
                if r["swap_used_mib"] is not None:
                    pt["m2_swap"] = round(float(r["swap_used_mib"]) / 1024.0, 2)
                if r["gpu_temp"] is not None:
                    pt["g2_temp"] = float(r["gpu_temp"])
                if r["gpu_util"] is not None:
                    pt["g2_util"] = float(r["gpu_util"])
        with STATE_LOCK:
            FITQ_HISTORY.clear()
            for b_ts in sorted(buckets):
                FITQ_HISTORY.append(buckets[b_ts])
        sys.stdout.write(f"[spark-monitor] seeded FITQ_HISTORY with {len(buckets)} 1m buckets from monitor.db\n")
        sys.stdout.flush()
    except Exception as exc:
        sys.stderr.write(f"[spark-monitor] FITQ_HISTORY seed skipped: {exc}\n")
        sys.stderr.flush()


def _seed_llm_history_from_db() -> None:
    """Seed in-memory 30m LLM_HISTORY deques from existing SQLite samples on startup."""
    try:
        cutoff = int(time.time()) - 1800
        conn = get_db()
        try:
            rows = conn.execute(
                "SELECT ts, node_id, llm_decode_tok_s, llm_prefill_tok_s, llm_ttft_ms, "
                "llm_tpot_ms, llm_kv_pct, llm_kv_cached_pct, llm_running "
                "FROM samples WHERE ts >= ? AND llm_decode_tok_s IS NOT NULL ORDER BY ts ASC",
                (cutoff,),
            ).fetchall()
        finally:
            conn.close()
        seeded = 0
        with STATE_LOCK:
            for r in rows:
                nid = r["node_id"]
                dq = LLM_HISTORY.get(nid)
                if dq is None:
                    continue
                dq.append(
                    {
                        "ts": int(r["ts"]),
                        "decode_tok_s": float(r["llm_decode_tok_s"] or 0.0),
                        "prefill_tok_s": float(r["llm_prefill_tok_s"] or 0.0),
                        "kv_cache_pct": float(r["llm_kv_pct"] or 0.0),
                        "kv_cached_pct": float(r["llm_kv_cached_pct"] or 0.0),
                        "ttft_ms": float(r["llm_ttft_ms"]) if r["llm_ttft_ms"] is not None else None,
                        "tpot_ms": float(r["llm_tpot_ms"]) if r["llm_tpot_ms"] is not None else None,
                        "running": int(r["llm_running"] or 0),
                    }
                )
                seeded += 1
        if seeded:
            sys.stdout.write(f"[spark-monitor] seeded LLM_HISTORY with {seeded} samples from monitor.db\n")
            sys.stdout.flush()
    except Exception as exc:
        sys.stderr.write(f"[spark-monitor] LLM_HISTORY seed skipped: {exc}\n")
        sys.stderr.flush()


def main() -> None:
    init_db()
    _seed_fitq_history_from_db()
    _seed_llm_history_from_db()
    stop_event = threading.Event()

    poller_thread = threading.Thread(target=poller_loop, args=(stop_event,), daemon=True)
    poller_thread.start()

    server = ThreadingHTTPServer((HOST, PORT), SparkMonitorHandler)
    server.daemon_threads = True

    def handle_sig(signum: int, _frame: Any) -> None:
        stop_event.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    sys.stdout.write(f"[spark-monitor] listening on http://{HOST}:{PORT} (poll={POLL_INTERVAL}s)\n")
    sys.stdout.flush()
    try:
        server.serve_forever()
    finally:
        stop_event.set()
        server.server_close()


if __name__ == "__main__":
    main()
