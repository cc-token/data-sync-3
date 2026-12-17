import requests
import time
import json
import os
import re
import sys
import tempfile
import hashlib

API = "https://api.csqaq.com"
HDR = lambda token: {"ApiToken": token, "User-Agent": "Mozilla/5.0", "Content-Type": "application/json"}

TOKENS = [t.strip() for t in os.environ.get("CSQAQ_TOKENS", "").split(",") if t.strip()]


def _token_fingerprint(token):
    return hashlib.sha256((token or "").encode("utf-8")).hexdigest()[:16]


def _bind_failure(token, response=None, exc=None):
    """绑定失败分类；只有明确 Token 失效才允许后续自动轮换。"""
    response = response if isinstance(response, dict) else {}
    status_code = response.get("http_status")
    api_code = response.get("code")
    raw_msg = response.get("msg") or response.get("message") or ""
    msg = str(raw_msg)[:160]
    if token:
        msg = msg.replace(token, "<redacted>")
    msg = re.sub(r"(?i)(api[_-]?token\s*[:=]\s*)\S+", r"\1<redacted>", msg)
    lowered = msg.lower()
    explicit_bad_token = bool(re.search(
        r"令牌(?:失效|无效|过期|错误)|token\s*(?:is\s*)?(?:invalid|expired|revoked)|invalid\s+token",
        lowered,
    ))
    if response.get("failure_kind") in {"network", "rate_limited", "server_error"}:
        kind = response["failure_kind"]
    elif exc is not None:
        kind = "timeout" if isinstance(exc, requests.exceptions.Timeout) else "network"
    elif api_code == 429 or status_code == 429:
        kind = "rate_limited"
    elif (isinstance(api_code, int) and api_code >= 500) or (status_code and status_code >= 500):
        kind = "server_error"
    elif (api_code in (401, 403) or status_code in (401, 403)) and explicit_bad_token:
        kind = "unauthorized"
    elif api_code in (401, 403) or status_code in (401, 403):
        kind = "auth_rejected"
    elif api_code == -1 or status_code is None:
        kind = "network_or_unknown"
    else:
        kind = "rejected"
    return {
        "failure_kind": kind,
        "api_code": api_code,
        "http_status": status_code,
        "message": msg,
        "exception": type(exc).__name__ if exc is not None else "",
    }


def bind_with_retry(token, max_retries=3):
    """bind_local_ip，429频率限制时等待30s重试"""
    r = {"code": -1, "msg": "unknown"}
    for attempt in range(max_retries + 1):
        try:
            r = requests.post(f"{API}/api/v1/sys/bind_local_ip", headers=HDR(token), timeout=30).json()
            if not isinstance(r, dict):
                return {"code": -1, "msg": f"invalid json: {type(r).__name__}"}
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
            if attempt < max_retries:
                print(f"  bind 网络错误({type(e).__name__}), 10s后重试 ({attempt+1}/{max_retries})...")
                time.sleep(10)
                continue
            print(f"  bind 网络错误({type(e).__name__}), 已达最大重试次数")
            return {"code": -1, "msg": str(e)}
        except Exception as e:
            return {"code": -1, "msg": str(e)}
        code = r.get("code")
        if code == 200:
            return r
        if code == 429:
            if attempt < max_retries:
                print(f"  bind 429频率限制, 30s后重试 ({attempt+1}/{max_retries})...")
                time.sleep(30)
                continue
            print(f"  bind 429频率限制, 已达最大重试次数")
            return r
        return r
    return r


def _safe_post_json(url, token, payload=None, max_retries=2):
    """安全 POST JSON 并处理 429/网络异常退避重试，永远返回 dict。"""
    delays = (10, 20)
    last_err = "unknown"
    for attempt in range(max_retries + 1):
        try:
            resp = requests.post(url, headers=HDR(token), json=payload, timeout=30)
            status = getattr(resp, "status_code", 200)
            if status == 429:
                last_err = "HTTP 429 rate limited"
                if attempt < max_retries:
                    time.sleep(delays[min(attempt, len(delays) - 1)])
                    continue
                return {"code": 429, "msg": last_err}
            if status >= 500:
                last_err = f"HTTP {status}"
                if attempt < max_retries:
                    time.sleep(delays[min(attempt, len(delays) - 1)])
                    continue
                return {"code": -1, "msg": last_err}
            data = resp.json()
            if not isinstance(data, dict):
                return {"code": -1, "msg": f"non-dict response: {type(data).__name__}"}
            if data.get("code") == 429:
                last_err = data.get("msg") or "code 429 rate limited"
                if attempt < max_retries:
                    time.sleep(delays[min(attempt, len(delays) - 1)])
                    continue
                return data
            return data
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
            last_err = f"网络错误: {type(e).__name__}"
            if attempt < max_retries:
                time.sleep(delays[min(attempt, len(delays) - 1)])
                continue
            return {"code": -1, "msg": last_err}
        except requests.exceptions.RequestException as e:
            return {"code": -1, "msg": f"网络错误: {type(e).__name__}"}
        except Exception as e:
            return {"code": -1, "msg": f"{type(e).__name__}: {e}"}
    return {"code": -1, "msg": last_err}


def _parse_trade_epoch(trade: dict):
    """提取交易记录中的时间戳（秒），支持数字与常见日期字符串。"""
    if not isinstance(trade, dict):
        return None
    from datetime import datetime
    for key in ("created_at", "trade_time", "time", "create_time", "timestamp"):
        val = trade.get(key)
        if val is None or val == "":
            continue
        if isinstance(val, (int, float)) and not isinstance(val, bool):
            return float(val) / 1000.0 if val > 1e11 else float(val)
        s = str(val).strip()
        if s.isdigit():
            num = float(s)
            return num / 1000.0 if num > 1e11 else num
        if s.endswith("Z"):
            s = s[:-1]
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"):
            try:
                return datetime.strptime(s[:19] if len(s) > 19 and "T" in s else s, fmt).timestamp()
            except ValueError:
                continue
    return None


def _parse_since_epoch(since_time):
    if since_time is None or since_time == "":
        return None
    return _parse_trade_epoch({"created_at": since_time})


def collect_user_trade(user_id, token, skip_bind=False, deadline=None, since_time=None, checkpoint_cb=None):
    """采集单个用户的交易记录；支持 deadline、增量游标 since_time 与断点回调 checkpoint_cb。"""
    print(f"采集用户交易: user_id={user_id}, token={token[:8]}...")

    # 1. bind（批量模式下可能已绑定，跳过）
    if skip_bind:
        print("[1/3] bind: 已绑定，跳过")
    else:
        print("[1/3] bind...")
        bind_r = bind_with_retry(token)
        print(f"  bind: code={bind_r.get('code')}")
        if bind_r.get("code") != 200:
            return {"user_id": user_id, "error": "bind_failed", "detail": bind_r.get("msg", ""),
                    "bind_error": _bind_failure(token, response=bind_r)}
        time.sleep(5)

    # 2. get_task_info - 获取用户监控任务信息
    print("[2/3] get_task_info...")
    info_r = _safe_post_json(f"{API}/api/v1/task/get_task_info", token, payload={"task_id": str(user_id)})
    if info_r.get("code") != 200:
        return {"user_id": user_id, "error": "get_task_info_failed", "detail": info_r.get("msg", "")}

    raw_data = info_r.get("data")
    task_info = raw_data if isinstance(raw_data, dict) else {}
    if isinstance(task_info, dict) and "info" in task_info:
        info_list = task_info.get("info")
        if isinstance(info_list, list) and info_list and isinstance(info_list[0], dict):
            task_info = info_list[0]
        else:
            task_info = {}
    time.sleep(1.1)

    # 3. get_task_business - 获取交易记录（分页）
    print("[3/3] get_task_business...")
    all_trades = []
    page = 1
    total_pages = 1
    MAX_PAGES = 100  # 安全上限：5000 条；正常情况下由总页数和批次截止时间决定
    since_epoch = _parse_since_epoch(since_time)
    incremental_stopped = False

    while page <= total_pages and page <= MAX_PAGES:
        if deadline is not None and time.monotonic() >= deadline:
            return {
                "user_id": user_id,
                "task_info": task_info,
                "trades": all_trades,
                "trade_count": len(all_trades),
                "error": "batch_deadline_exceeded",
                "detail": f"page {page}/{total_pages} not fetched before batch deadline",
                "incomplete": True,
                "partial_count": len(all_trades),
            }
        trade_r = _safe_post_json(
            f"{API}/api/v1/task/get_task_business",
            token,
            payload={"task_id": str(user_id), "page_index": page, "page_size": 50, "type": "ALL"},
        )
        if trade_r.get("code") != 200:
            err_msg = str(trade_r.get("msg", "") or "")
            if re.search(r"绑定.*IP|IP不符|当前环境IP", err_msg, re.IGNORECASE):
                print(f"  [IP变更] page {page} 检测到 IP 绑定失效，尝试自动重绑...")
                rebind_r = bind_with_retry(token, max_retries=1)
                if rebind_r.get("code") == 200:
                    trade_r = _safe_post_json(
                        f"{API}/api/v1/task/get_task_business",
                        token,
                        payload={"task_id": str(user_id), "page_index": page, "page_size": 50, "type": "ALL"},
                    )
        if trade_r.get("code") != 200:
            if page == 1:
                return {"user_id": user_id, "error": "get_task_business_failed",
                        "detail": trade_r.get("msg", "")}
            return {
                "user_id": user_id,
                "task_info": task_info,
                "trades": all_trades,
                "trade_count": len(all_trades),
                "error": "partial_trade_fetch_failed",
                "detail": f"page {page}/{total_pages} failed: {trade_r.get('msg', '')}",
                "incomplete": True,
                "partial_count": len(all_trades),
            }

        raw_td = trade_r.get("data")
        trade_data = raw_td if isinstance(raw_td, dict) else {}
        raw_items = trade_data.get("trades")
        items = raw_items if isinstance(raw_items, list) else []

        if since_epoch is not None and items:
            fresh_items = []
            for tr in items:
                tr_ep = _parse_trade_epoch(tr)
                if tr_ep is not None and tr_ep <= since_epoch:
                    incremental_stopped = True
                    continue
                fresh_items.append(tr)
            all_trades.extend(fresh_items)
        else:
            all_trades.extend(items)

        raw_total = trade_data.get("total")
        if isinstance(raw_total, (int, float)) and not isinstance(raw_total, bool):
            total_count = max(0, int(raw_total))
        elif isinstance(raw_total, str) and raw_total.strip().isdigit():
            total_count = int(raw_total.strip())
        else:
            total_count = 0
        total_pages = max(1, (total_count + 49) // 50)

        # 软封锁检测：API 返回 total > 0 但 trades 为空
        if total_count > 0 and len(items) == 0 and page == 1:
            print(f"  [软封锁] total={total_count} 但 trades 为空，同一 Token 同 IP 重复采集被限流")
            return {"user_id": user_id, "error": "api_soft_block",
                    "detail": f"total={total_count} but trades empty, possible rate limit for token+IP",
                    "task_info": task_info}

        print(f"  page {page}/{total_pages}, got {len(items)} trades")
        if callable(checkpoint_cb):
            try:
                checkpoint_cb(page, total_pages, list(all_trades))
            except Exception:
                pass
        if incremental_stopped:
            print(f"  [增量游标] 已触及 since_time={since_time}，提前结束翻页")
            break
        page += 1
        if page <= total_pages and page <= MAX_PAGES:
            time.sleep(1.1)
        if page > MAX_PAGES and page <= total_pages:
            print(f"  [max_pages={MAX_PAGES}] 已达上限，仍有 {total_pages - MAX_PAGES} 页未采集")
            return {
                "user_id": user_id,
                "task_info": task_info,
                "trades": all_trades,
                "trade_count": len(all_trades),
                "error": "page_limit_reached",
                "detail": f"fetched {MAX_PAGES}/{total_pages} pages",
                "incomplete": True,
                "partial_count": len(all_trades),
            }

    return {
        "user_id": user_id,
        "task_info": task_info,
        "trades": all_trades,
        "trade_count": len(all_trades),
        "error": None,
        "incomplete": False,
        "incremental_stopped": incremental_stopped,
    }


def collect_user_inventory(user_id, token, skip_bind=False, deadline=None):
    """采集单个用户的库存快照；deadline 为可选的 monotonic 截止时间。"""
    print(f"采集用户库存: user_id={user_id}, token={token[:8]}...")

    # 1. bind（批量模式下可能已绑定，跳过）
    if skip_bind:
        print("[1/2] bind: 已绑定，跳过")
    else:
        print("[1/2] bind...")
        bind_r = bind_with_retry(token)
        print(f"  bind: code={bind_r.get('code')}")
        if bind_r.get("code") != 200:
            return {"user_id": user_id, "error": "bind_failed", "detail": bind_r.get("msg", ""),
                    "bind_error": _bind_failure(token, response=bind_r)}
        time.sleep(5)

    # 2. get_task_info - 包含库存信息
    print("[2/2] get_task_info...")
    if deadline is not None and time.monotonic() >= deadline:
        return {"user_id": user_id, "error": "batch_deadline_exceeded",
                "detail": "deadline reached before inventory request", "incomplete": True}
    info_r = _safe_post_json(f"{API}/api/v1/task/get_task_info", token, payload={"task_id": str(user_id)})
    if info_r.get("code") != 200:
        return {"user_id": user_id, "error": "get_task_info_failed", "detail": info_r.get("msg", "")}

    raw_data = info_r.get("data")
    task_info = raw_data if isinstance(raw_data, dict) else {}
    if isinstance(task_info, dict) and "info" in task_info:
        info_list = task_info.get("info")
        if isinstance(info_list, list) and info_list and isinstance(info_list[0], dict):
            task_info = info_list[0]
        else:
            task_info = {}

    return {
        "user_id": user_id,
        "task_info": task_info,
        "error": None,
        "incomplete": False,
    }


def _write_checkpoint_atomic(path: str, payload: dict):
    """原子写入断点文件，防止中途中断损坏已有 JSON。"""
    if not path:
        return
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".ckpt_", suffix=".tmp", dir=parent or ".")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            fd = None
            json.dump(payload, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, path)
    except Exception:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass


def collect_batch(user_list, action, deadline_seconds=780, checkpoint_file=None):
    """批量采集多个用户，按物理 Token 去重仅 bind 一次。"""
    batch_deadline = time.monotonic() + deadline_seconds if deadline_seconds is not None else None
    if not TOKENS:
        return {str(u.get("user_id", "")): {"user_id": str(u.get("user_id", "")),
                "error": "bind_failed", "detail": "无可用 Token"} for u in user_list}

    def _eff_idx(raw):
        try:
            return int(raw) % len(TOKENS)
        except (TypeError, ValueError):
            return 0

    eff_indices = sorted(set(_eff_idx(u.get("token_index", 0)) for u in user_list))
    bound_by_token = {}  # token_str -> bool
    bound_eff_tokens = {}  # eff_idx -> token_str
    bind_errors = {}  # eff_idx -> structured failure

    print(f"\n=== 批量绑定 {len(eff_indices)} 个 Token 索引 ===")
    for idx in eff_indices:
        if batch_deadline is not None and time.monotonic() >= batch_deadline:
            print("  批次时间预算已耗尽，停止绑定剩余 Token")
            break
        token = TOKENS[idx]
        if token in bound_by_token:
            if bound_by_token[token]:
                bound_eff_tokens[idx] = token
            continue
        print(f"  bind Token[{idx}] ({token[:8]}...)")
        bind_r = bind_with_retry(token)
        ok = bind_r.get("code") == 200
        bound_by_token[token] = ok
        if ok:
            bound_eff_tokens[idx] = token
            print(f"  bind Token[{idx}]: 成功")
            time.sleep(5)
        else:
            bind_errors[idx] = _bind_failure(token, response=bind_r)
            print(f"  bind Token[{idx}]: 失败 code={bind_r.get('code')} kind={bind_errors[idx]['failure_kind']}")

    print(f"\n=== 批量采集 {len(user_list)} 个用户 ({action}) ===")
    results = {}
    for i, user in enumerate(user_list):
        uid = str(user.get("user_id", ""))
        eff_idx = _eff_idx(user.get("token_index", 0))
        token = bound_eff_tokens.get(eff_idx)
        if action == "trade" and batch_deadline is not None and len(user_list) > 1:
            remaining_users = len(user_list) - i
            remaining_seconds = batch_deadline - time.monotonic()
            user_deadline = time.monotonic() + max(30.0, remaining_seconds / remaining_users)
            user_deadline = min(user_deadline, batch_deadline)
        else:
            user_deadline = batch_deadline

        if not token:
            results[uid] = {
                "user_id": uid,
                "error": "bind_failed",
                "token_index": eff_idx,
                "token_fingerprint": _token_fingerprint(TOKENS[eff_idx]),
                "token_prefix": TOKENS[eff_idx][:8],
                "detail": f"Token[{eff_idx}] 绑定失败，跳过采集",
                "bind_error": dict(bind_errors.get(eff_idx) or {
                    "failure_kind": "unknown", "api_code": None,
                    "http_status": None, "message": "", "exception": "",
                }),
            }
            print(f"  [{i+1}/{len(user_list)}] user_id={uid}: Token[{eff_idx}] 未绑定，跳过")
            continue

        print(f"\n  [{i+1}/{len(user_list)}] user_id={uid}, Token[{eff_idx}]")
        if batch_deadline is not None and time.monotonic() >= batch_deadline:
            result = {
                "user_id": uid,
                "error": "batch_deadline_exceeded",
                "detail": "batch time budget exhausted before user",
                "incomplete": True,
            }
            results[uid] = result
            continue
        try:
            if action == "trade":
                def _on_ckpt(page, total_pages, partial_trades, _uid=uid):
                    if checkpoint_file:
                        _write_checkpoint_atomic(
                            checkpoint_file,
                            {
                                "user_id": _uid,
                                "page": page,
                                "total_pages": total_pages,
                                "partial_count": len(partial_trades),
                                "completed_users": dict(results),
                            },
                        )

                result = collect_user_trade(
                    uid,
                    token,
                    skip_bind=True,
                    deadline=user_deadline,
                    since_time=user.get("since_time"),
                    checkpoint_cb=_on_ckpt if checkpoint_file else None,
                )
            elif action == "inventory":
                result = collect_user_inventory(uid, token, skip_bind=True, deadline=batch_deadline)
            else:
                result = {"user_id": uid, "error": f"未知 action: {action}"}
        except Exception as e:
            result = {
                "user_id": uid,
                "error": f"unhandled_{type(e).__name__}",
                "detail": str(e)[:200],
            }

        results[uid] = result

        if i < len(user_list) - 1:
            time.sleep(2)

    return results


def main():
    user_id = ""
    action = "trade"
    token_index = 0
    user_list_json = ""
    since_time = None
    checkpoint_file = None

    for i, arg in enumerate(sys.argv):
        if arg == "--user-id" and i + 1 < len(sys.argv):
            user_id = sys.argv[i + 1]
        if arg == "--action" and i + 1 < len(sys.argv):
            action = sys.argv[i + 1]
        if arg == "--token-index" and i + 1 < len(sys.argv):
            raw_idx = sys.argv[i + 1].strip()
            try:
                token_index = int(raw_idx) if raw_idx else 0
            except ValueError:
                token_index = 0
        if arg == "--user-list" and i + 1 < len(sys.argv):
            user_list_json = sys.argv[i + 1]
        if arg == "--since-time" and i + 1 < len(sys.argv):
            since_time = sys.argv[i + 1]
        if arg == "--checkpoint-file" and i + 1 < len(sys.argv):
            checkpoint_file = sys.argv[i + 1]

    if not TOKENS:
        print("错误: 未设置CSQAQ_TOKENS环境变量")
        sys.exit(1)

    # 批量模式
    if user_list_json:
        try:
            user_list = json.loads(user_list_json)
        except json.JSONDecodeError as e:
            print(f"错误: --user-list JSON 解析失败: {e}")
            sys.exit(1)

        print(f"批量采集: {len(user_list)} 个用户, action={action}")
        results = collect_batch(user_list, action, checkpoint_file=checkpoint_file)

        with open("result.json", "w", encoding="utf-8") as f:
            json.dump(results, f, ensure_ascii=False, indent=2)
        print(f"\n保存: result.json")

        success = sum(1 for r in results.values() if not r.get("error"))
        failed = sum(1 for r in results.values() if r.get("error"))
        print(f"结果: {success} 成功, {failed} 失败")
        if failed:
            sys.exit(1)
        return

    # 单用户模式（向后兼容）
    if not user_id:
        print("错误: 缺少 --user-id 或 --user-list 参数")
        sys.exit(1)

    token = TOKENS[token_index % len(TOKENS)]
    print(f"用户采集: user_id={user_id}, action={action}, token_index={token_index}")

    if action == "trade":
        def _single_ckpt(page, total_pages, partial_trades):
            if checkpoint_file:
                _write_checkpoint_atomic(
                    checkpoint_file,
                    {"user_id": user_id, "page": page, "total_pages": total_pages, "trades": partial_trades},
                )

        result = collect_user_trade(
            user_id,
            token,
            since_time=since_time,
            checkpoint_cb=_single_ckpt if checkpoint_file else None,
        )
    elif action == "inventory":
        result = collect_user_inventory(user_id, token)
    else:
        print(f"错误: 未知 action={action}, 支持 trade/inventory")
        sys.exit(1)

    with open("result.json", "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    print(f"保存: result.json")
    if result.get("error") or result.get("incomplete"):
        sys.exit(1)


if __name__ == "__main__":
    main()
