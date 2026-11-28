#!/usr/bin/env python3
"""
自适应多线程下载器 - 断点续传 + 自适应并发 + 彩色 CLI 分块图
用法: python downloader.py <URL> <输出文件> [初始线程数] [--max-threads N] [--min-threads N]

依赖: pip install requests
"""
import os, sys, json, time, shutil, threading, argparse, subprocess, requests
from pathlib import Path
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed

DEFAULT_THREADS = 128
MIN_CHUNK_SIZE = 32 * 1024 * 1024
MAX_RETRIES = 10
TIMEOUT = 60
USER_AGENT = "python-requests/overture-dl-adaptive"
SHOW_RENDERER = sys.stdout.isatty()

class C:
    RESET = '\033[0m'; BOLD = '\033[1m'; DIM = '\033[2m'
    RED = '\033[31m'; GREEN = '\033[32m'; YELLOW = '\033[33m'
    BLUE = '\033[34m'; MAGENTA = '\033[35m'; CYAN = '\033[36m'; GRAY = '\033[90m'

if not SHOW_RENDERER:
    for a in dir(C):
        if not a.startswith('_') and isinstance(getattr(C, a), str) and getattr(C, a).startswith('\033'):
            setattr(C, a, '')

RENDERER = None
STOP_EVENT = threading.Event()

def log(msg):
    if RENDERER is not None and SHOW_RENDERER:
        RENDERER.set_message(msg)
    else:
        print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)

def get_file_size(url):
    try:
        r = requests.head(url, headers={"User-Agent": USER_AGENT}, timeout=TIMEOUT, allow_redirects=True)
        if r.status_code == 200 and "content-length" in r.headers:
            return int(r.headers["content-length"]), r.headers.get("etag", "")
    except Exception:
        pass
    r = requests.get(url, headers={"User-Agent": USER_AGENT, "Range": "bytes=0-0"}, timeout=TIMEOUT)
    r.raise_for_status()
    cr = r.headers.get("content-range", "")
    if "/" in cr:
        return int(cr.split("/")[-1]), r.headers.get("etag", "")
    raise RuntimeError("无法获取文件大小")

def preallocate_file(path, size):
    """预分配文件大小，Windows 上用 fsutil 避免零填充。只在文件不存在时调用。"""
    if os.name == "nt":
        try:
            if os.path.exists(path):
                os.remove(path)
            result = subprocess.run(
                ["fsutil", "file", "createnew", str(path), str(size)],
                capture_output=True, text=True, timeout=300,
            )
            if result.returncode == 0 and os.path.getsize(path) == size:
                return True
            print(f"fsutil 失败: {result.stderr.strip()}，回退到 truncate")
        except Exception as e:
            print(f"fsutil 异常: {e}，回退到 truncate")
    with open(path, "wb") as f:
        f.truncate(size)
    return True

def fmt_bytes(b):
    for u in ['B','KB','MB','GB','TB']:
        if abs(b) < 1024: return f"{b:.1f} {u}"
        b /= 1024
    return f"{b:.1f} PB"

def fmt_time(s):
    if s < 60: return f"{s:.0f}s"
    if s < 3600: return f"{s/60:.1f}m"
    return f"{s/3600:.2f}h"

class AdaptiveLimiter:
    def __init__(self, initial, min_limit=1, max_limit=256):
        self.min_limit = min_limit; self.max_limit = max_limit; self.limit = initial
        self.active = 0
        self.lock = threading.Lock(); self.cond = threading.Condition(self.lock)
    def acquire(self):
        with self.cond:
            while self.active >= self.limit:
                if STOP_EVENT.is_set():
                    raise RuntimeError("已中断")
                self.cond.wait(timeout=0.5)
            self.active += 1
    def release(self):
        with self.cond:
            self.active -= 1; self.cond.notify()
    def set_limit(self, new):
        with self.cond:
            old = self.limit
            self.limit = max(self.min_limit, min(self.max_limit, new))
            self.cond.notify_all()
            return old

class AdaptiveController(threading.Thread):
    def __init__(self, limiter, user_initial, max_limit):
        super().__init__(daemon=True)
        self.limiter = limiter; self.user_initial = user_initial; self.max_limit = max_limit
        self.fail_times = deque(); self.success_times = deque()
        self.last_decrease = 0
        self.stop_event = threading.Event(); self.lock = threading.Lock()
    def record_failure(self):
        with self.lock: self.fail_times.append(time.time())
    def record_success(self):
        with self.lock: self.success_times.append(time.time())
    def run(self):
        while not self.stop_event.is_set():
            time.sleep(5)
            try: self._adjust()
            except Exception: pass
    def _adjust(self):
        now = time.time()
        with self.lock:
            while self.fail_times and now - self.fail_times[0] > 60: self.fail_times.popleft()
            while self.success_times and now - self.success_times[0] > 60: self.success_times.popleft()
            fails = len(self.fail_times); succ = len(self.success_times); last_dec = self.last_decrease
        cur = self.limiter.limit
        if fails >= 3:
            new_limit = max(self.limiter.min_limit, cur // 2)
            if new_limit < cur:
                self.limiter.set_limit(new_limit)
                with self.lock: self.last_decrease = now
                log(f"{C.RED}⚠ 60s内 {fails} 次失败，并发 {cur}→{new_limit}{C.RESET}")
            return
        if fails == 0 and succ >= 5 and now - last_dec > 60 and cur < self.max_limit:
            step = max(1, cur // 10) if cur < self.user_initial else 1
            new_limit = min(self.max_limit, cur + step)
            if new_limit != cur:
                self.limiter.set_limit(new_limit)
                log(f"{C.GREEN}✓ 稳定，并发 {cur}→{new_limit}{C.RESET}")
    def stop(self): self.stop_event.set()

def download_chunk(url, file_path, start, end, idx, controller, renderer, retries=MAX_RETRIES):
    headers = {"User-Agent": USER_AGENT, "Range": f"bytes={start}-{end}"}
    expected = end - start + 1
    last_err = None
    for attempt in range(retries):
        if STOP_EVENT.is_set():
            raise RuntimeError("已中断")
        try:
            with requests.get(url, headers=headers, stream=True, timeout=TIMEOUT) as r:
                if r.status_code == 200: raise RuntimeError("服务器返回200（不支持Range）")
                if r.status_code != 206: raise RuntimeError(f"HTTP {r.status_code}")
                written = 0
                last_report = 0
                with open(file_path, "r+b") as f:
                    f.seek(start)
                    for data in r.iter_content(chunk_size=1 << 20):
                        if STOP_EVENT.is_set():
                            raise RuntimeError("已中断")
                        if data:
                            f.write(data); written += len(data)
                            if written - last_report >= (1 << 20):
                                renderer.update_active_bytes(idx, written)
                                last_report = written
                    f.flush()
                    os.fsync(f.fileno())
                renderer.update_active_bytes(idx, written)
                if written != expected: raise RuntimeError(f"长度不符 {written}/{expected}")
            controller.record_success(); return
        except Exception as e:
            if STOP_EVENT.is_set():
                raise RuntimeError("已中断")
            last_err = e
            controller.record_failure()
            wait = min(2 ** attempt, 60)
            log(f"{C.YELLOW}[chunk {idx}] 第{attempt+1}次失败: {e}，{wait}s后重试{C.RESET}")
            if STOP_EVENT.wait(wait):
                raise RuntimeError("已中断")
    raise RuntimeError(f"chunk {idx} 重试{retries}次失败: {last_err}")

class ProgressRenderer(threading.Thread):
    def __init__(self, num_chunks, total_size, chunk_size, limiter, start_time):
        super().__init__(daemon=True)
        self.num_chunks = num_chunks; self.total_size = total_size; self.chunk_size = chunk_size
        self.limiter = limiter; self.start_time = start_time
        self.chunk_states = ['pending'] * num_chunks
        self.lock = threading.Lock(); self.completed_bytes = 0; self.failed_set = set()
        self.success_times = deque(); self.message = ""; self.message_time = 0
        self.stop_event = threading.Event(); self.prev_lines = 0
        self.active_bytes = {}
        self.last_cb = 0
        self.last_cb_time = time.time()
        self.inst_speed = 0.0
        self.last_write_time = time.time()
    def update_active_bytes(self, idx, written):
        with self.lock:
            self.active_bytes[idx] = written
            self.last_write_time = time.time()
    def set_chunk_state(self, idx, state):
        with self.lock:
            old = self.chunk_states[idx]
            self.chunk_states[idx] = state
            if state == 'done' and old != 'done':
                csize = min((idx+1)*self.chunk_size, self.total_size) - idx*self.chunk_size
                self.completed_bytes += csize
                self.active_bytes.pop(idx, None)
                self.success_times.append((time.time(), csize))
            elif state == 'failed':
                self.failed_set.add(idx)
                self.active_bytes.pop(idx, None)
    def set_message(self, msg):
        self.message = msg; self.message_time = time.time()
    def render_heatmap(self, states, width):
        n = len(states)
        if n == 0: return ""
        per_cell = max(1, (n + width - 1) // width)
        cells = []
        for i in range(0, n, per_cell):
            g = states[i:i+per_cell]
            if any(s == 'failed' for s in g): cells.append(f"{C.RED}█{C.RESET}")
            elif any(s == 'active' for s in g): cells.append(f"{C.YELLOW}▓{C.RESET}")
            elif all(s == 'done' for s in g): cells.append(f"{C.GREEN}█{C.RESET}")
            elif any(s == 'done' for s in g): cells.append(f"{C.CYAN}▒{C.RESET}")
            else: cells.append(f"{C.GRAY}░{C.RESET}")
        if n <= width and len(cells) > 0:
            mult = width // len(cells)
            if mult > 1: cells = [c*mult for c in cells]
        return ''.join(cells)
    def render(self):
        with self.lock:
            states = self.chunk_states.copy()
            cb = self.completed_bytes + sum(self.active_bytes.values())
            fc = len(self.failed_set)
            now_locked = time.time()
            delta_cb = cb - self.last_cb
            delta_t = now_locked - self.last_cb_time
            if delta_t > 0:
                inst = delta_cb / delta_t
                self.inst_speed = self.inst_speed * 0.7 + inst * 0.3
            self.last_cb = cb
            self.last_cb_time = now_locked
            speed = self.inst_speed
            lwt = self.last_write_time
        dc = sum(1 for s in states if s == 'done'); ac = sum(1 for s in states if s == 'active')
        now = time.time(); elapsed = now - self.start_time
        frac = cb / self.total_size if self.total_size else 0; pct = frac * 100
        try: tw = shutil.get_terminal_size().columns
        except Exception: tw = 100
        lines = []
        bw = min(50, max(20, tw - 30)); filled = int(frac * bw)
        bar = f"{C.GREEN}{'█'*filled}{C.GRAY}{'░'*(bw-filled)}{C.RESET}"
        lines.append(f"{C.BOLD}📦{C.RESET} [{bar}] {C.BOLD}{pct:5.1f}%{C.RESET}  {fmt_bytes(cb)} / {fmt_bytes(self.total_size)}")
        lines.append(f"{C.BOLD}🗂 {C.RESET}{self.render_heatmap(states, max(30, tw-10))}")
        eta = (elapsed / frac - elapsed) if frac > 0.001 else 0
        eta_s = f" | ETA {fmt_time(eta)}" if eta > 0 else ""
        lines.append(
            f"{C.BOLD}⚡{C.RESET} 完成{C.GREEN}{dc}{C.RESET}/{self.num_chunks} | "
            f"活跃{C.YELLOW}{ac}{C.RESET} | 失败{C.RED}{fc}{C.RESET} | "
            f"并发{C.CYAN}{self.limiter.limit}{C.RESET} | "
            f"速度{C.MAGENTA}{fmt_bytes(speed)}/s{C.RESET} | 已用{fmt_time(elapsed)}{eta_s}"
        )
        since_write = now - lwt
        if since_write > 30 and dc < self.num_chunks:
            lines.append(f"{C.RED}⚠ {since_write:.0f}s 无新数据写入，检查磁盘/网络{C.RESET}")
        else:
            lines.append(f"{C.DIM}  {self.message}{C.RESET}" if self.message and now - self.message_time < 10 else "")
        out = []
        if self.prev_lines > 0: out.append(f'\033[{self.prev_lines}A')
        for line in lines: out.append('\033[2K' + line + '\n')
        sys.stdout.write(''.join(out)); sys.stdout.flush()
        self.prev_lines = len(lines)
    def run(self):
        if not SHOW_RENDERER:
            while not self.stop_event.is_set():
                time.sleep(30)
                with self.lock: dc = sum(1 for s in self.chunk_states if s == 'done')
                print(f"[{time.strftime('%H:%M:%S')}] 完成 {dc}/{self.num_chunks}, 并发 {self.limiter.limit}", flush=True)
            return
        sys.stdout.write('\033[?25l'); sys.stdout.flush()
        try:
            while not self.stop_event.is_set():
                try: self.render()
                except Exception: pass
                time.sleep(0.5)
        finally:
            sys.stdout.write('\033[?25h'); sys.stdout.flush()
    def stop(self): self.stop_event.set()

def save_status(path, status):
    tmp = path + ".tmp"
    s = dict(status)
    s["done"] = sorted(s["done"])
    with open(tmp, "w") as f: json.dump(s, f)
    os.replace(tmp, path)

def main():
    global RENDERER
    p = argparse.ArgumentParser()
    p.add_argument("url"); p.add_argument("output")
    p.add_argument("threads", nargs="?", type=int, default=DEFAULT_THREADS)
    p.add_argument("--max-threads", type=int, default=None)
    p.add_argument("--min-threads", type=int, default=1)
    args = p.parse_args()

    out_path = Path(args.output); status_path = str(out_path) + ".status.json"
    initial = args.threads
    max_t = args.max_threads if args.max_threads is not None else initial
    min_t = args.min_threads

    print(f"{C.CYAN}探测文件信息...{C.RESET}")
    total_size, etag = get_file_size(args.url)
    print(f"{C.GREEN}✓{C.RESET} 大小: {total_size:,} bytes ({total_size/1024/1024/1024:.2f} GB)")
    print(f"{C.GREEN}✓{C.RESET} ETag: {etag}")
    print(f"{C.GREEN}✓{C.RESET} 初始并发: {initial}（范围 {min_t}–{max_t}）")

    # 先读状态文件，只比较 URL / 总大小 / ETag
    status = None
    if os.path.exists(status_path):
        try:
            with open(status_path) as f: status = json.load(f)
            if (status.get("url") != args.url
                    or status.get("total_size") != total_size
                    or status.get("etag") != etag):
                print(f"{C.YELLOW}⚠ URL/大小/ETag 不匹配，重新开始{C.RESET}")
                status = None
        except Exception as e:
            print(f"{C.YELLOW}⚠ 状态文件损坏: {e}{C.RESET}")
            status = None

    # 有旧状态且兼容 → 沿用旧分块；否则新分块
    if status is not None and "chunk_size" in status:
        chunk_size = status["chunk_size"]
        num_chunks = (total_size + chunk_size - 1) // chunk_size
        print(f"{C.GREEN}✓{C.RESET} 沿用旧分块: {num_chunks} × {fmt_bytes(chunk_size)}")
        status["done"] = set(status.get("done", []))
        print(f"{C.GREEN}✓{C.RESET} 已恢复: {len(status['done'])}/{num_chunks} 块")
    else:
        chunk_size = max(MIN_CHUNK_SIZE, total_size // max(initial * 16, 1))
        num_chunks = (total_size + chunk_size - 1) // chunk_size
        print(f"{C.GREEN}✓{C.RESET} 新分块: {num_chunks} × {fmt_bytes(chunk_size)}")
        status = {"url": args.url, "total_size": total_size, "chunk_size": chunk_size,
                  "etag": etag, "done": set()}

    # 文件预分配：只在文件不存在时创建；大小不符时报错，不删除
    if not out_path.exists():
        print(f"{C.CYAN}预分配 {total_size:,} bytes...{C.RESET}")
        preallocate_file(str(out_path), total_size)
        status["done"] = set(); save_status(status_path, status)
    elif out_path.stat().st_size != total_size:
        actual = out_path.stat().st_size
        print(f"{C.RED}❌ 文件大小不符，拒绝自动删除重建{C.RESET}")
        print(f"   期望 {total_size:,} bytes，实际 {actual:,} bytes")
        print(f"   如果你用 pmtiles edit 修改过 header，文件大小变化是正常的。")
        print(f"   要重新下载，请手动删除以下文件后重跑：")
        print(f"     {out_path}")
        print(f"     {status_path}")
        sys.exit(3)

    done_set = set(status["done"])
    if len(done_set) > num_chunks:
        print(f"{C.RED}❌ 状态文件不一致：done={len(done_set)}，num_chunks={num_chunks}{C.RESET}")
        print(f"   状态文件可能损坏，请删除 {status_path} 后重跑")
        sys.exit(4)

    todo = [i for i in range(num_chunks) if i not in done_set]
    print(f"{C.CYAN}待下载 {len(todo)} 块{C.RESET}")
    if 0 < len(todo) <= 20:
        print(f"   块索引: {todo}")
    elif len(todo) > 20:
        print(f"   块索引: {todo[:20]} ...")

    if not todo:
        if len(done_set) == num_chunks:
            print(f"{C.GREEN}✓ 已完成{C.RESET}")
            try: os.remove(status_path)
            except Exception: pass
            return
        else:
            print(f"{C.RED}❌ 状态文件不一致：done={len(done_set)}，num_chunks={num_chunks}{C.RESET}")
            print(f"   状态文件损坏，请删除 {status_path} 后重跑")
            sys.exit(4)

    limiter = AdaptiveLimiter(initial, min_limit=min_t, max_limit=max_t)
    controller = AdaptiveController(limiter, user_initial=initial, max_limit=max_t)
    renderer = ProgressRenderer(num_chunks, total_size, chunk_size, limiter, time.time())
    RENDERER = renderer
    for idx in done_set: renderer.set_chunk_state(idx, 'done')
    renderer.start(); controller.start()

    lock = threading.Lock(); failed_chunks = []

    def worker(idx):
        start = idx * chunk_size
        end = min(start + chunk_size - 1, total_size - 1)
        try:
            limiter.acquire()
        except RuntimeError:
            return
        try:
            renderer.set_chunk_state(idx, 'active')
            download_chunk(args.url, str(out_path), start, end, idx, controller, renderer)
            with lock:
                status["done"].add(idx); save_status(status_path, status)
            renderer.set_chunk_state(idx, 'done')
        except Exception as e:
            if STOP_EVENT.is_set():
                renderer.set_chunk_state(idx, 'pending')
                return
            renderer.set_chunk_state(idx, 'failed')
            with lock: failed_chunks.append((idx, str(e)))
        finally:
            limiter.release()

    pool_size = min(len(todo), max(max_t, initial))
    ex = ThreadPoolExecutor(max_workers=pool_size)
    interrupted = False
    try:
        futures = [ex.submit(worker, i) for i in todo]
        for _ in as_completed(futures):
            if STOP_EVENT.is_set():
                break
    except KeyboardInterrupt:
        interrupted = True
        print(f"\n{C.YELLOW}中断，优雅停止中...{C.RESET}"); sys.stdout.flush()
        STOP_EVENT.set()
        ex.shutdown(wait=False, cancel_futures=True)
        controller.stop(); renderer.stop()
        time.sleep(0.8); renderer.render(); print(); sys.stdout.flush()
        deadline = time.time() + 3
        while time.time() < deadline:
            alive = [t for t in threading.enumerate()
                     if t is not threading.main_thread() and not t.daemon and t.is_alive()]
            if not alive:
                break
            time.sleep(0.1)
        sys.stdout.write('\033[?25h'); sys.stdout.flush()
        os._exit(130)
    finally:
        if not interrupted: ex.shutdown(wait=True)

    controller.stop(); renderer.stop()
    time.sleep(0.6); renderer.render(); print()

    if failed_chunks:
        print(f"{C.RED}⚠ {len(failed_chunks)} 块失败，重跑可续传{C.RESET}")
        for idx, err in failed_chunks[:5]: print(f"  chunk {idx}: {err}")
        # 关键修复：失败时明确告诉用户状态文件里记录的是哪些块
        done_now = sorted(status["done"])
        print(f"{C.CYAN}当前状态文件已记录 {len(done_now)}/{num_chunks} 块完成{C.RESET}")
        print(f"{C.CYAN}重跑同一条命令将只重试未完成的 {num_chunks - len(done_now)} 块{C.RESET}")
        sys.exit(2)
    print(f"{C.GREEN}✅ 完成: {out_path}{C.RESET}")
    try: os.remove(status_path)
    except Exception: pass

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print(f"\n{C.YELLOW}已中断{C.RESET}")
        STOP_EVENT.set()
        time.sleep(0.5)
        os._exit(130)
