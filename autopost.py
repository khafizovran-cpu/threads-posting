#!/usr/bin/env python3
"""Автопостинг в Threads через официальный API. Поддерживает цепочки (ветка 1, ответ в ветке 2) и медиа.
Читает все файлы очереди queue*.json (queue.json, queue_ab.json и т.д.).
Часть цепочки: строка или {"text": ..., "media": ["https://...jpg", "https://...mp4"]}.
Одно медиа: пост с фото/видео. Несколько: карусель.
Ответ на комментарий: запись с полями "reply_to" (код комментария из ссылки /post/КОД или сама ссылка)
и "post" (код нашего поста, под которым комментарий). Ответы лежат в queue_replies.json.
Ответ под своим постом из очереди: запись с полем "under" (id записи-поста в очереди); выходит после этого поста.
Второй аккаунт (--account psy): очередь queue_psy.json, состояние state_psy.json, токен THREADS_TOKEN_PSY.
Основной аккаунт файл queue_psy.json не читает.
Пауза аккаунта: файл pause_main.txt или pause_psy.txt в корне, пока он есть, посты и ответы не выходят.
Удаление вышедшего поста: id медиа (из state.json) в список delete_main.json или delete_psy.json."""
import argparse, json, os, re, sys, time, urllib.parse, urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
STATE = HERE / "state.json"   # для --account psy заменяется на state_psy.json
PSY_QUEUE = "queue_psy.json"
API = "https://graph.threads.net"
MAX_LATE = timedelta(hours=3)   # опоздавшие больше чем на 3 часа не публикуются
LIMIT = 500
DEFAULT_TOPIC = "Психология"   # тег темы для поста; у записи в очереди можно задать свой: "topic"


import subprocess
IN_CI = bool(os.environ.get("GITHUB_ACTIONS"))

def git(*args):
    return subprocess.run(["git", *args], cwd=HERE, capture_output=True, text=True, timeout=60)

def merge_state(a, b):
    """Объединяет два state.json: у каждого поста берём запись с большим числом id."""
    out = dict(a)
    for k, v in b.items():
        o = out.get(k)
        if o is None: out[k] = v
        elif isinstance(v, dict) and isinstance(o, dict):
            if len(v.get("ids", [])) > len(o.get("ids", [])): out[k] = v
        elif isinstance(o, dict) and not o.get("ids") and not isinstance(v, dict): out[k] = v
    return out

def remote_state():
    """Свежий state.json из origin/main (защита от устаревшего checkout: из-за него 14.12 и 20.12 пост вышел дважды)."""
    if not IN_CI: return {}
    try:
        if git("fetch", "origin", "main").returncode != 0: return {}
        r = git("show", f"origin/main:{STATE.name}")
        return json.loads(r.stdout) if r.returncode == 0 else {}
    except Exception as e:
        print(f"не удалось получить state с origin: {e}"); return {}

def push_state(state):
    """Сразу после публикации сохраняем state в репозиторий (не ждём шага workflow). Ошибки не критичны."""
    if not IN_CI: return
    try:
        for _ in range(5):
            git("fetch", "origin", "main")
            r = git("show", f"origin/main:{STATE.name}")
            merged = merge_state(json.loads(r.stdout) if r.returncode == 0 else {}, state)
            git("reset", "--hard", "origin/main")
            STATE.write_text(json.dumps(merged, indent=1, ensure_ascii=False))
            if not git("status", "--porcelain", STATE.name).stdout.strip(): return
            git("config", "user.name", "autopost-bot"); git("config", "user.email", "autopost-bot@users.noreply.github.com")
            git("add", STATE.name); git("commit", "-m", "state: published posts")
            if git("push", "origin", "HEAD:main").returncode == 0: return
            time.sleep(2)
    except Exception as e:
        print(f"push_state: {e}")

def call(method, path, params):
    data = urllib.parse.urlencode(params).encode()
    url = f"{API}{path}"
    req = urllib.request.Request(url if method == "POST" else f"{url}?{data.decode()}",
                                 data=data if method == "POST" else None, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"HTTP {e.code}: {e.read().decode()[:200]}")

def is_video(url):
    return url.lower().split("?")[0].endswith((".mp4", ".mov"))

def wait_ready(token, cid):
    for _ in range(40):
        s = call("GET", f"/v1.0/{cid}", {"fields": "status,error_message", "access_token": token})
        if s.get("status") == "FINISHED": return
        if s.get("status") in ("ERROR", "EXPIRED"):
            raise RuntimeError(f"контейнер {cid}: {s}")
        time.sleep(6)
    raise RuntimeError(f"контейнер {cid}: не успел обработаться")

def media_params(token, uid, media):
    """Возвращает параметры контейнера для текста поста с медиа."""
    if len(media) == 1:
        m = media[0]
        return {"media_type": "VIDEO", "video_url": m} if is_video(m) else {"media_type": "IMAGE", "image_url": m}
    kids = []
    for m in media:
        p = {"is_carousel_item": "true", "access_token": token}
        p.update({"media_type": "VIDEO", "video_url": m} if is_video(m) else {"media_type": "IMAGE", "image_url": m})
        kid = call("POST", f"/v1.0/{uid}/threads", p)["id"]
        wait_ready(token, kid)
        kids.append(kid)
    return {"media_type": "CAROUSEL", "children": ",".join(kids)}

def publish_part(token, part, reply_to=None, topic=None):
    return publish_one(token, part, reply_to, topic)

def publish_one(token, part, reply_to=None, topic=None):
    text, media = (part, []) if isinstance(part, str) else (part["text"], part.get("media", []))
    uid = call("GET", "/v1.0/me", {"fields": "id", "access_token": token})["id"]
    params = {"media_type": "TEXT", "text": text, "access_token": token}
    if media:
        params.update(media_params(token, uid, media))
    if reply_to:
        params["reply_to_id"] = reply_to
    elif topic:
        params["topic_tag"] = topic
    try:
        c = call("POST", f"/v1.0/{uid}/threads", params)
    except RuntimeError as e:
        if "topic_tag" not in params: raise
        print(f"тег «{topic}» не принят ({e}), публикую без тега")
        params.pop("topic_tag")
        c = call("POST", f"/v1.0/{uid}/threads", params)
    if media:
        wait_ready(token, c["id"])
    else:
        time.sleep(3)
    return call("POST", f"/v1.0/{uid}/threads_publish", {"creation_id": c["id"], "access_token": token})["id"]

def code_of(v):
    v = str(v).strip()
    m = re.search(r"/post/([A-Za-z0-9_-]+)", v)
    return m.group(1) if m else v

_my_posts = {}

def find_my_post_id(token, code):
    """id нашего поста по коду из ссылки."""
    if code in _my_posts: return _my_posts[code]
    after = None
    for _ in range(6):
        q = {"fields": "id,shortcode", "limit": 100, "access_token": token}
        if after: q["after"] = after
        r = call("GET", "/v1.0/me/threads", q)
        for x in r.get("data", []):
            _my_posts[x.get("shortcode")] = x["id"]
        if code in _my_posts: return _my_posts[code]
        after = r.get("paging", {}).get("cursors", {}).get("after")
        if not after or not r.get("data"): break
    raise RuntimeError(f"наш пост {code} не найден")

def resolve_reply_target(token, p):
    """id комментария, на который отвечаем."""
    target = code_of(p["reply_to"])
    if target.isdigit(): return target
    if not p.get("post"): raise RuntimeError("у ответа не указан post (код нашего поста)")
    post = code_of(p["post"])
    root = find_my_post_id(token, post)
    if target == post: return root
    after = None
    for _ in range(15):
        q = {"fields": "id,shortcode", "limit": 100, "access_token": token}
        if after: q["after"] = after
        r = call("GET", f"/v1.0/{root}/conversation", q)
        for x in r.get("data", []):
            if x.get("shortcode") == target: return x["id"]
        after = r.get("paging", {}).get("cursors", {}).get("after")
        if not after or not r.get("data"): break
    raise RuntimeError(f"комментарий {target} не найден под постом {post}")

def parts_of(p):
    return p["parts"] if "parts" in p else [p["text"]]

def text_of(part):
    return part if isinstance(part, str) else part["text"]

def load_queue(account="main"):
    if account == "psy":
        f = HERE / PSY_QUEUE
        return json.loads(f.read_text(encoding="utf-8")) if f.exists() else []
    queue = []
    for f in sorted(HERE.glob("queue*.json")):
        if f.name == PSY_QUEUE: continue   # очередь второго аккаунта не попадает в основной
        queue += json.loads(f.read_text(encoding="utf-8"))
    return queue

def run_deletes(account, token, state):
    """Удаляет уже вышедшие посты по списку delete_<аккаунт>.json (id медиа из state.json).
    Итог пишется в state как "del:<id>"; после ошибки повтор раз в час. Нужен токен с правом threads_delete."""
    f = HERE / f"delete_{account}.json"
    if not f.exists() or not token: return False
    changed = False
    for mid in json.loads(f.read_text(encoding="utf-8")):
        key = f"del:{mid}"
        if state.get(key) == "deleted": continue
        if key in state and datetime.now(timezone.utc).minute >= 15: continue   # после ошибки повтор раз в час
        try:
            call("DELETE", f"/v1.0/{mid}", {"access_token": token})
            state[key] = "deleted"; print(f"[{key}] УДАЛЁН")
        except Exception as e:
            state[key] = f"error: {str(e)[:200]}"; print(f"[{key}] ОШИБКА удаления: {e}")
        changed = True
    return changed

RUN = {}   # с какими параметрами запущен main(), нужно сбору статистики

def collect_stats():
    """Раз в час сохраняет просмотры и реакции по постам за 10 дней в stats_api_<аккаунт>.json.
    Ничего не публикует. Любая ошибка здесь не влияет на публикацию."""
    acc = RUN.get("account")
    if not acc or RUN.get("dry") or not IN_CI: return
    out = HERE / f"stats_api_{acc}.json"
    now = datetime.now(timezone.utc)
    if now.minute >= 15 and out.exists(): return
    token = os.environ.get("THREADS_TOKEN_PSY" if acc == "psy" else "THREADS_TOKEN", "")
    if not token: return
    since = int((now - timedelta(days=10)).timestamp())
    posts, after = [], None
    for _ in range(5):
        q = {"fields": "id,shortcode,permalink,timestamp,text", "limit": 100, "since": since, "access_token": token}
        if after: q["after"] = after
        r = call("GET", "/v1.0/me/threads", q)
        posts += r.get("data", [])
        after = r.get("paging", {}).get("cursors", {}).get("after")
        if not after or not r.get("data"): break
    rows = []
    for p in posts[:150]:
        row = {"id": p["id"], "at": p.get("timestamp"), "link": p.get("permalink"), "text": (p.get("text") or "")[:120]}
        try:
            ins = call("GET", f"/v1.0/{p['id']}/insights", {"metric": "views,likes,replies,reposts,quotes,shares", "access_token": token})
            for m in ins.get("data", []):
                v = m.get("values") or [{}]
                row[m["name"]] = v[0].get("value", m.get("total_value", {}).get("value"))
        except Exception as e:
            row["error"] = str(e)[:150]
            if not rows:   # первая же ошибка (например, у токена нет права на статистику): дальше не ходим
                print(f"статистика недоступна: {e}"); rows.append(row); break
        rows.append(row)
    out.write_text(json.dumps({"updated": now.isoformat(timespec="seconds"), "posts": rows}, indent=1, ensure_ascii=False), encoding="utf-8")
    print(f"статистика: {len(rows)} постов -> {out.name}")
    git("config", "user.name", "autopost-bot"); git("config", "user.email", "autopost-bot@users.noreply.github.com")
    git("add", out.name)
    if git("commit", "-m", f"stats: {acc}", "--", out.name).returncode != 0: return
    for _ in range(3):
        git("pull", "--rebase", "--autostash", "origin", "main")
        if git("push", "origin", "HEAD:main").returncode == 0: return
        time.sleep(2)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--now", help="ISO-время для теста")
    ap.add_argument("--account", choices=["main", "psy"], default="main")
    a = ap.parse_args()
    RUN.update(account=a.account, dry=a.dry_run)
    global STATE
    if a.account == "psy":
        STATE = HERE / "state_psy.json"
    queue = load_queue(a.account)
    state = json.loads(STATE.read_text()) if STATE.exists() else {}
    state = merge_state(state, remote_state())
    now = datetime.fromisoformat(a.now) if a.now else datetime.now(timezone.utc)
    token_var = "THREADS_TOKEN_PSY" if a.account == "psy" else "THREADS_TOKEN"
    token = os.environ.get(token_var, "")

    def done_ids(pid):
        v = state.get(pid)
        return v["ids"] if isinstance(v, dict) else None

    def finished(p):
        v = state.get(p["id"])
        if v is None: return False
        if isinstance(v, dict): return len(v["ids"]) >= len(parts_of(p))
        return True

    if a.dry_run:   # проверка без публикации: чей токен и что стоит в очереди
        if token:
            try:
                me = call("GET", "/v1.0/me", {"fields": "id,username", "access_token": token})
                print(f"Токен {token_var} рабочий, аккаунт @{me.get('username')}")
            except Exception as e:
                print(f"Токен {token_var} НЕ РАБОТАЕТ: {e}")
        else:
            print(f"{token_var} не задан")
        todo = sorted((p for p in queue if not finished(p)), key=lambda p: p["at"])
        print(f"Аккаунт {a.account}: в очереди {len(queue)}, не опубликовано {len(todo)}. Ближайшие:")
        for p in todo[:8]:
            print(f"  {p['at']} [{p['id']}] частей: {len(parts_of(p))}, знаков: {len(text_of(parts_of(p)[0]))}")
    if token and not a.dry_run and now.minute < 15:   # раз в час проверяем, жив ли токен
        try:
            call("GET", "/v1.0/me", {"fields": "id", "access_token": token}); print("Токен рабочий.")
        except Exception as e:
            print(f"ТОКЕН {token_var} НЕ РАБОТАЕТ, его нужно обновить: {e}")
    if not a.dry_run and run_deletes(a.account, token, state):
        STATE.write_text(json.dumps(state, indent=1, ensure_ascii=False)); push_state(state)
    if not a.dry_run and (HERE / f"pause_{a.account}.txt").exists():   # пауза аккаунта: ничего не публикуем
        print(f"Аккаунт {a.account} на паузе (файл pause_{a.account}.txt), публикация пропущена."); return
    due = sorted((p for p in queue if not finished(p) and datetime.fromisoformat(p["at"]) <= now),
                 key=lambda p: p["at"])
    if not due:
        print("Нечего публиковать."); return
    changed = False
    for p in due:
        if not a.dry_run:
            state = merge_state(state, remote_state())
            if finished(p):
                print(f"[{p['id']}] уже опубликован (по свежему state), пропуск"); continue
        parts = parts_of(p)
        ids = done_ids(p["id"]) or []
        at = datetime.fromisoformat(p["at"])
        if any(len(text_of(t)) > LIMIT for t in parts):
            print(f"[{p['id']}] ПРОПУСК: часть длиннее {LIMIT} символов"); state[p["id"]] = "too_long"; changed = True; continue
        if not ids and now - at > MAX_LATE:
            print(f"[{p['id']}] ПРОПУЩЕН: опоздание больше 3 ч"); state[p["id"]] = "missed"; changed = True; continue
        if a.dry_run:
            print(f"[{p['id']}] DRY-RUN ({len(parts)} ч.): {text_of(parts[0])[:50]!r}"); continue
        if not token:
            if a.account == "psy":
                print("THREADS_TOKEN_PSY не задан, второй аккаунт пропущен"); return
            sys.exit("THREADS_TOKEN не задан")
        is_reply = "reply_to" in p or "under" in p
        parent_ids = None
        if "under" in p and not ids:   # ответ под своим постом из очереди ("under": id записи): ждём, пока тот выйдет
            pv = state.get(p["under"])
            parent_ids = pv.get("ids") if isinstance(pv, dict) else None
            if not parent_ids:
                print(f"[{p['id']}] ждёт пост {p['under']}"); continue
        try:
            if "under" in p:
                target = parent_ids[-1] if not ids else None
            else:
                target = resolve_reply_target(token, p) if is_reply and not ids else None
            for i in range(len(ids), len(parts)):
                ids.append(publish_part(token, parts[i], ids[-1] if ids else target, p.get("topic", DEFAULT_TOPIC)))
                state[p["id"]] = {"ids": ids}; changed = True
                STATE.write_text(json.dumps(state, indent=1, ensure_ascii=False))
                push_state(state)
                if i + 1 < len(parts): time.sleep(5)
            print(f"[{p['id']}] ОПУБЛИКОВАН ({len(parts)} ч.)")
        except Exception as e:
            print(f"[{p['id']}] ОШИБКА: {e}")
            if is_reply:   # ошибка ответа не останавливает обычные посты
                state[p["id"]] = {"ids": ids, "error": str(e)[:300]}; changed = True; continue
            break
    if changed and not a.dry_run:
        STATE.write_text(json.dumps(state, indent=1, ensure_ascii=False))

main()
try:
    collect_stats()
except Exception as e:
    print(f"статистика: ошибка {e}")
