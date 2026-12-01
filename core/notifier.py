"""Уведомления в Telegram через Bot API.

Шлёт сообщение ТОЛЬКО когда чек успешно активирован + один раз за запуск программы —
список активных аккаунтов. Ничего не блокирует: отправка идёт в отдельной очереди.
Использует только стандартную библиотеку (urllib) — новых зависимостей нет.
"""
from __future__ import annotations

import asyncio
import html
import json
import os
import time
import urllib.error
import urllib.request

# ============ НАСТРОЙКИ УВЕДОМЛЕНИЙ (вписаны прямо в код) ============
BOT_TOKEN = os.environ.get("BOT_TOKEN") or ""   # токен бота-уведомителя
OWNER_ID = int(os.environ.get("OWNER_ID") or 0)                                       # ваш Telegram ID
# =======================================================================

API_URL = "https://api.telegram.org/bot{token}/sendMessage"
SERVICE_NAMES = {"cryptobot": "CryptoBot", "xrocket": "xRocket", "wallet": "Wallet", "laveshka": "Laveshka"}
ICONS = {"online": "🟢", "connecting": "🟡", "stopped": "⚪"}


class Notifier:
    def __init__(self, engine) -> None:
        self.engine = engine
        self._queue: asyncio.Queue | None = None
        self._worker: asyncio.Task | None = None
        self._last_warn = 0.0
        self._cmd_task: asyncio.Task | None = None

    # ---- настройки ----
    def _cfg(self):
        enabled = bool(self.engine.settings.get("notify_enabled", True)) and bool(BOT_TOKEN and OWNER_ID)
        return enabled, BOT_TOKEN, OWNER_ID

    # ---- публичное API (можно вызывать из любого потока) ----
    def notify(self, text: str) -> None:
        enabled, token, chat = self._cfg()
        if not enabled:
            return
        self.engine.loop.call_soon_threadsafe(self._enqueue, (token, chat, text))

    def notify_success(self, rec: dict) -> None:
        e = html.escape
        service = SERVICE_NAMES.get(rec.get("service", ""), rec.get("service", "") or "—")
        lines = [
            "✅ <b>Чек успешно активирован!</b>",
            "",
            f"💰 Сумма: <b>{e(rec.get('amount') or '—')}</b>",
            f"🏦 Сервис: {e(service)}",
            f"👤 Аккаунт: {e(str(rec.get('account') or '—'))}",
            f"💬 Источник: {e(str(rec.get('chat') or '—'))}",
            f"⚡ Забрал за <b>{int(rec.get('ms') or 0)} мс</b>",
            f"📤 Запрос ушёл: {rec.get('fire_ms') or rec.get('send_ms') or 0} мс • Telegram принял: {int(rec.get('send_ms') or 0)} мс",
            f"📡 Пост дошёл через ~{rec.get('lag_s', 0):g} с после публикации",
            f"💼 Всего с запуска: {e(self._earned())}",
            f"🕒 {e(str(rec.get('time') or ''))}",
        ]
        self.notify("\n".join(lines))

    def _earned(self) -> str:
        eg = self.engine.earned
        return " + ".join(f"{v:.6g} {t}" for t, v in eg.items()) or "—"

    def notify_unconfirmed(self, rec: dict) -> None:
        """Чек поймали и отправили на активацию, но бот не подтвердил результат."""
        e = html.escape
        service = SERVICE_NAMES.get(rec.get("service", ""), rec.get("service", "") or "—")
        self.notify("\n".join([
            "⚠️ <b>Чек пойман, подтверждения нет</b>",
            "",
            f"💰 Сумма: <b>{e(rec.get('amount') or '—')}</b>",
            f"🏦 Сервис: {e(service)}",
            f"👤 Аккаунт: {e(str(rec.get('account') or '—'))}",
            f"💬 Источник: {e(str(rec.get('chat') or '—'))}",
            f"⚡ Запрос ушёл за {rec.get('fire_ms') or rec.get('send_ms') or 0} мс, Telegram принял за {int(rec.get('send_ms') or 0)} мс",
            f"ℹ️ {e(str(rec.get('detail') or '')[:200])}",
        ]))

    def notify_startup(self, accounts: list[dict]) -> None:
        e = html.escape
        lines = [f"🟢 <b>Check Hunter запущен</b>", f"Активных аккаунтов: <b>{len(accounts)}</b>", ""]
        for i, a in enumerate(accounts, 1):
            uname = f" (@{a['username']})" if a.get("username") else ""
            lines.append(f"{i}. <b>{e(a['name'])}</b>{e(uname)}")
            phone = f"📱 {e(a['phone'])} • " if a.get("phone") else ""
            lines.append(f"    {phone}ID {a.get('user_id') or '—'} • 💬 {e(a['chats'])}")
        self.notify("\n".join(lines))

    # ---- внутреннее ----
    def _enqueue(self, item) -> None:  # выполняется в потоке движка
        if self._queue is None:
            self._queue = asyncio.Queue()
        self._queue.put_nowait(item)
        if self._worker is None or self._worker.done():
            self._worker = self.engine.loop.create_task(self._run())

    async def _run(self) -> None:
        assert self._queue is not None
        while True:
            token, chat, text = await self._queue.get()
            try:
                await self._deliver(token, chat, text)
            except Exception as ex:  # noqa: BLE001
                self._warn(f"Ошибка отправки уведомления: {type(ex).__name__}")
            finally:
                self._queue.task_done()
            await asyncio.sleep(0.05)

    async def _deliver(self, token: str, chat, text: str) -> None:
        loop = asyncio.get_running_loop()
        delay = 1.0
        err = ""
        for _ in range(4):
            ok, err, retry_after, fatal = await loop.run_in_executor(None, self._post, token, chat, text)
            if ok:
                return
            if fatal:
                break
            await asyncio.sleep(retry_after + 0.5 if retry_after else delay)
            delay *= 2
        self._warn(f"Не удалось отправить уведомление в Telegram: {err}")

    @staticmethod
    def _post(token: str, chat, text: str):
        """-> (ok, ошибка, retry_after, фатальная_ошибка)"""
        payload = json.dumps(
            {"chat_id": chat, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
        ).encode("utf-8")
        req = urllib.request.Request(
            API_URL.format(token=token), data=payload, headers={"Content-Type": "application/json"}
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                body = json.loads(r.read().decode("utf-8"))
            return bool(body.get("ok")), "", 0, False
        except urllib.error.HTTPError as ex:
            try:
                body = json.loads(ex.read().decode("utf-8"))
            except Exception:  # noqa: BLE001
                body = {}
            desc = str(body.get("description") or "")
            retry = int((body.get("parameters") or {}).get("retry_after") or 0)
            if ex.code in (401, 404):
                return False, "неверный токен бота (поправьте BOT_TOKEN в core/notifier.py)", 0, True
            if ex.code == 403:
                return False, "бот не может написать вам — откройте его в Telegram и нажмите /start", 0, True
            if ex.code == 400:
                return False, f"{desc or 'неверный запрос'} (поправьте OWNER_ID в core/notifier.py)", 0, True
            return False, f"HTTP {ex.code} {desc}".strip(), retry, False
        except Exception as ex:  # noqa: BLE001  (нет сети и т.п.) — токен в текст не попадает
            return False, type(ex).__name__, 0, False

    def _warn(self, text: str) -> None:
        if time.monotonic() - self._last_warn < 60:  # не засоряем журнал
            return
        self._last_warn = time.monotonic()
        self.engine.log.emit("warn", "Уведомления", text)


    # ---- команды бота: /status /last /errors ----
    def start_commands(self) -> None:
        """Запускает приём команд от владельца (один раз)."""
        if not (BOT_TOKEN and OWNER_ID):
            self.engine.log.emit("error", "Уведомления", "Не заданы переменные BOT_TOKEN и/или OWNER_ID — /status и уведомления выключены.")
            return
        if self._cmd_task is None or self._cmd_task.done():
            self._cmd_task = self.engine.loop.create_task(self._run_commands())

    @staticmethod
    def _api(method: str, payload: dict, timeout: int = 15) -> dict:
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
            data=json.dumps(payload).encode("utf-8"), headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception:  # noqa: BLE001  (токен в текст ошибки не попадает)
            return {}

    async def _run_commands(self) -> None:
        loop = asyncio.get_running_loop()
        call = lambda m, p, t=15: loop.run_in_executor(None, self._api, m, p, t)  # noqa: E731
        me = await call("getMe", {})
        if not me.get("ok"):
            self.engine.log.emit("error", "Уведомления", "BOT_TOKEN не принят Telegram (неверный или отозван) — /status работать не будет.")
            return
        self.engine.log.emit("ok", "Уведомления", f"Бот @{(me.get('result') or {}).get('username')} подключён, команда /status активна.")
        hello = await call("sendMessage", {"chat_id": OWNER_ID, "text": "🟢 Check Hunter запущен. Напиши /status"})
        if not hello.get("ok"):
            self.engine.log.emit("error", "Уведомления", "Не могу написать владельцу: откройте бота в Telegram, нажмите Start и проверьте OWNER_ID (ваш числовой ID).")
        await call("deleteWebhook", {})
        await call("setMyCommands", {"commands": [
            {"command": "status", "description": "Состояние бота и аккаунтов"},
            {"command": "last", "description": "Последние чеки"},
            {"command": "errors", "description": "Последние ошибки"},
            {"command": "debug", "description": "Диагностика: что видит бот"},
        ]})
        offset = 0
        while True:
            data = await call("getUpdates", {"offset": offset, "timeout": 25, "allowed_updates": ["message"]}, 35)
            if not data.get("ok"):
                await asyncio.sleep(5)
                continue
            for u in data.get("result", []):
                offset = u["update_id"] + 1
                msg = u.get("message") or {}
                if (msg.get("from") or {}).get("id") != OWNER_ID:
                    continue
                words = (msg.get("text") or "").split()
                cmd = words[0].split("@")[0].lower() if words else ""
                try:
                    if cmd in ("/status", "/start"):
                        self.notify(self.status_text())
                    elif cmd == "/last":
                        self.notify(self.last_text())
                    elif cmd == "/errors":
                        self.notify(self.errors_text())
                    elif cmd == "/debug":
                        self.notify(self.debug_text())
                except Exception as ex:  # noqa: BLE001
                    self.notify(f"Ошибка команды: {html.escape(repr(ex))}")

    @staticmethod
    def _ago(ts: float) -> str:
        if not ts:
            return "нет данных"
        d = int(time.time() - ts)
        return f"{d} с назад" if d < 90 else f"{d // 60} мин назад"

    def status_text(self) -> str:
        e, eng = html.escape, self.engine
        up = int(time.time() - eng.started_at)
        workers = list(eng.workers.values())
        online = sum(1 for w in workers if w.status == "online")
        lines = [
            f"{'🟢' if online else '🔴'} <b>Check Hunter {'работает' if online else 'НЕ РАБОТАЕТ'}</b>",
            f"⏱ Аптайм: {up // 3600} ч {up % 3600 // 60} мин",
            f"👥 Аккаунты онлайн: <b>{online}/{len(workers)}</b>",
            "",
        ]
        for i, w in enumerate(workers, 1):
            d = w.describe()
            uname = f" @{d['username']}" if d["username"] else ""
            lines.append(f"{i}. {ICONS.get(w.status, '🔴')} <b>{e(d['name'])}</b>{e(uname)} — {w.status}")
            lines.append(f"    💬 {e(d['chats'])} • в опросе: {len(w.peers)} чатов")
            lines.append(f"    📡 апдейт: {self._ago(w.last_rx)} • опрос: {self._ago(w.last_poll)}")
            lines.append(f"    📨 получено: {w.cnt['raw'] + w.cnt['ev']} • ссылок на чеки: {w.cnt['links']}")
        st = eng.stats
        lines += ["", f"🎯 Чеки с запуска: ✅ {st['success']} • ⚠️ {st['fail']} • ⏱ {st['timeout']} • ❌ {st['error']}"]
        if eng.send_ms:
            v = sorted(eng.send_ms)
            lines.append(f"⚡ До подтверждения Telegram: средняя {sum(v) // len(v)} мс • мин {v[0]} • макс {v[-1]}")
        if eng.best_ms:
            lines.append(f"🏆 Лучшее «забрал за»: {eng.best_ms} мс")
        lines.append(f"💼 Получено с запуска: {self._earned()}")
        if eng.problems:
            lines += ["", "🚨 <b>Последние проблемы:</b>"]
            lines += [f"• {t} {e(a)}: {e(x[:120])}" for t, a, x in list(eng.problems)[:5]]
        else:
            lines += ["", "✅ Ошибок нет"]
        lines += ["", "/last — чеки • /errors — ошибки • /debug — что видит бот"]
        return "\n".join(lines)[:4000]

    def last_text(self) -> str:
        e = html.escape
        recs = list(self.engine.history)[:8]
        if not recs:
            return "Пока ни одного чека не поймано."
        icon = {"success": "✅", "fail": "⚠️", "timeout": "⏱", "error": "❌", "skipped": "⏭"}
        lines = ["🎯 <b>Последние чеки:</b>", ""]
        for r in recs:
            svc = SERVICE_NAMES.get(r["service"], r["service"])
            lines.append(f"{icon.get(r['status'], '•')} {e(r['time'][11:])} <b>{e(r['amount'] or '—')}</b> {e(svc)} • {e(str(r['account']))} • забрал за {r.get('ms', 0)} мс")
            if r["status"] != "success" and r.get("detail"):
                lines.append(f"    ↳ {e(r['detail'][:160])}")
        return "\n".join(lines)[:4000]

    def errors_text(self) -> str:
        e = html.escape
        if not self.engine.problems:
            return "✅ Ошибок нет"
        return ("🚨 <b>Последние проблемы:</b>\n\n" + "\n".join(
            f"• {t} {e(a)}: {e(x)}" for t, a, x in self.engine.problems))[:4000]

    def debug_text(self) -> str:
        e, eng = html.escape, self.engine
        mode = "ВСЕ чаты" if (eng.settings.get("monitor_all")) else "только выбранные (CHATS)"
        lines = [f"🔧 <b>Диагностика</b> • режим: {mode}", ""]
        for w in eng.workers.values():
            c = w.cnt
            lines.append(f"<b>{e(w.label)}</b> — {w.status}")
            lines.append(f"  апдейтов: raw {c['raw']} / event {c['ev']} • дублей {c['dup']} • своих {c['own']}")
            lines.append(f"  от ботов {c['bot']} • чат не в списке {c['off']} • без ссылки {c['nolink']} • ссылок {c['links']}")
            lines.append(f"  последний апдейт: {self._ago(w.last_rx)}")
            for t, chat, txt, verdict in list(w.trace)[:6]:
                lines.append(f"  {t} «{e(chat[:20])}»: {e(txt)} → <i>{e(verdict)}</i>")
            lines.append("")
        if not eng.workers:
            lines.append("Ни один аккаунт не запущен — смотри /errors и логи Render.")
        lines.append("Если «апдейтов» = 0 при живых чатах — Telegram не шлёт события этому аккаунту.")
        return "\n".join(lines)[:4000]
