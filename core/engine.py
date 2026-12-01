"""Движок: управляет всеми аккаунтами Telethon в отдельном потоке с asyncio-циклом."""
from __future__ import annotations

import asyncio
import os
import re
import threading
import time
from collections import deque
from datetime import datetime
from urllib.parse import urlparse

try:
    from PyQt6.QtCore import QObject, pyqtSignal
except ImportError:  # запуск без графики (сервер / Render)
    from .qt_shim import QObject, pyqtSignal
from telethon import TelegramClient, errors, events, functions, types, utils
from telethon.sessions import StringSession

from .parser import (
    CHECK_BTN_WORDS,
    CLAIM_BTN_WORDS,
    CheckLink,
    classify,
    extract_links,
    is_confirmed_success,
    parse_amount,
)
from .notifier import Notifier
from .storage import SESSIONS_DIR, Store

try:  # лёгкий транспорт MTProto: меньше служебных байт на каждый пакет
    from telethon.network import ConnectionTcpAbridged as _FAST_CONN
except ImportError:
    _FAST_CONN = None

BOT_USERNAMES = ("send", "CryptoBot", "xrocket", "tonRocketBot", "wallet", "laveshka")


def parse_proxy(value: str):
    value = (value or "").strip()
    if not value:
        return None
    u = urlparse(value if "://" in value else "socks5://" + value)
    scheme = (u.scheme or "socks5").lower()
    ptype = "http" if scheme.startswith("http") else ("socks4" if scheme == "socks4" else "socks5")
    if not u.hostname or not u.port:
        return None
    return {
        "proxy_type": ptype,
        "addr": u.hostname,
        "port": u.port,
        "username": u.username,
        "password": u.password,
        "rdns": True,
    }


NEW_UPDATES = (
    types.UpdateNewMessage, types.UpdateNewChannelMessage,
    types.UpdateEditMessage, types.UpdateEditChannelMessage,
)
BOT_USERNAMES_LOWER = tuple(b.lower() for b in BOT_USERNAMES)
VERDICTS = ("success", "fail", "captcha")


def _describe(m) -> str:
    """Текст сообщения + кнопки (для диагностики в /last)."""
    btns = [f"[{b.text}{'→' + b.url if getattr(b, 'url', None) else ''}]" for b in _buttons(m)]
    return " ".join(((m.message or "") + " " + " ".join(btns)).split())[:300]


def _buttons(m):
    for row in getattr(getattr(m, "reply_markup", None), "rows", None) or ():
        yield from getattr(row, "buttons", None) or ()


class AccountWorker:
    """Один подключённый аккаунт: слушает чаты и мгновенно активирует чеки."""

    def __init__(self, engine: "Engine", acc: dict) -> None:
        self.engine = engine
        self.acc = acc
        self.client: TelegramClient | None = None
        self.status = "stopped"
        self.seen: set[tuple[str, str]] = set()
        self.bots: dict[str, object] = {}      # username -> InputPeerUser
        self.bot_ids: set[int] = set()
        self.titles: dict[int, str] = {}
        self.peers: dict[int, object] = {}     # id чата -> InputPeer (для страховочного опроса)
        self._peers_at = 0.0
        self._nchunks = 1
        self.me = None
        self.inbox: deque = deque(maxlen=300)  # [seq, bot_id, message, owner] — ответы ботов
        self._rx_seq = 0
        self._waiters: list[asyncio.Future] = []
        self.last_rx = 0.0          # когда пришло последнее обновление от Telegram
        self.last_poll = 0.0        # когда последний раз успешно отработал страховочный опрос
        self._unmatched: set[str] = set()
        self._done: set = set()                 # уже обработанные сообщения (защита от дублей push/event/опрос)
        self.cnt = {"raw": 0, "ev": 0, "dup": 0, "own": 0, "bot": 0, "off": 0, "nolink": 0, "links": 0}
        self.trace: deque = deque(maxlen=12)    # последние сообщения и что с ними сделали (для /debug)

    # ---- утилиты ----
    @property
    def label(self) -> str:
        return self.acc.get("title") or self.acc.get("phone") or self.acc["id"][:6]

    def log(self, level: str, text: str) -> None:
        self.engine.log.emit(level, self.label, text)

    def set_status(self, status: str) -> None:
        self.status = status
        self.engine.account_status.emit(self.acc["id"], status)

    # ---- жизненный цикл ----
    async def start(self) -> None:
        self.set_status("connecting")
        try:
            self.client = self.engine.make_client(self.acc)
            await self.client.connect()
            if not await self.client.is_user_authorized():
                self.set_status("unauthorized")
                self.log("error", "Аккаунт не авторизован — удалите и добавьте его заново.")
                await self.client.disconnect()
                return
            self.me = await self.client.get_me()
            # Raw-хендлер: без построения высокоуровневых событий — минимум задержки
            self.client.add_event_handler(self.on_raw, events.Raw(NEW_UPDATES))
            # Второй независимый путь получения сообщений — на случай, если один из них не сработает.
            # Дубли отсекаются в _ingest.
            self.client.add_event_handler(self.on_event, events.NewMessage(incoming=True))
            self.client.add_event_handler(self.on_event, events.MessageEdited(incoming=True))
            for cid, title in (self.acc.get("chats") or {}).items():
                try:
                    self.titles[int(cid)] = title
                except ValueError:
                    pass
            await self._resolve_bots()
            self.set_status("online")
            self.log("ok", "Подключён и слушает чаты.")
            self.engine.spawn(self._warmup())
            self.engine.spawn(self._safety_poll())
        except Exception as e:  # noqa: BLE001
            self.set_status("error")
            self.log("error", f"Ошибка подключения: {e!r}")

    async def stop(self) -> None:
        try:
            if self.client:
                await self.client.disconnect()
        except Exception:  # noqa: BLE001
            pass
        self.client = None
        self.set_status("stopped")

    async def _resolve_bots(self) -> None:
        assert self.client

        async def one(name: str) -> None:
            try:
                ent = await self.client.get_input_entity(name)
                uid = ent.user_id
                self.bots[name.lower()] = ent
                self.bot_ids.add(uid)
            except Exception:  # noqa: BLE001
                pass

        await asyncio.gather(*(one(n) for n in BOT_USERNAMES))

    def describe(self) -> dict:
        me = self.me
        name = " ".join(x for x in (getattr(me, "first_name", ""), getattr(me, "last_name", "")) if x)
        n = len(self.acc.get("chats") or {})
        all_chats = self.engine.settings.get("monitor_all") or self.acc.get("monitor_all")
        return {
            "name": name or self.label,
            "username": getattr(me, "username", "") or "",
            "phone": self.acc.get("phone") or "",
            "user_id": getattr(me, "id", ""),
            "chats": "все чаты" if all_chats else f"{n} выбр.",
        }

    async def _warmup(self) -> None:
        """Подгружаем диалоги: Telegram начинает слать обновления по всем каналам/чатам,
        плюс собираем список чатов для страховочного опроса."""
        try:
            assert self.client
            peers: dict[int, object] = {}
            async for d in self.client.iter_dialogs():
                self.titles[d.id] = d.name or str(d.id)
                if not (d.is_user and getattr(d.entity, "bot", False)):   # каналы, группы и личные чаты
                    peers[d.id] = d.input_entity
            self.peers = peers
            self._peers_at = time.monotonic()
        except Exception as e:  # noqa: BLE001
            self.log("warn", f"Не удалось загрузить список чатов: {e!r}")

    # ---- страховочный опрос ----
    async def _safety_poll(self) -> None:
        """Страховка: GetPeerDialogs пачками по 100 чатов, параллельно. Верхнее сообщение приходит
        прямо в ответе — доп. запрос нужен только при пропуске нескольких постов подряд.
        Если push-обновление задержалось или потерялось, чек всё равно будет пойман. Дубли отсекает seen."""
        last_top: dict[int, int] = {}
        while self.client is not None and self.engine.running:
            base = float(self.engine.settings.get("safety_poll_sec") or 0)
            # при очень многих чатах не частим, чтобы не словить FloodWait
            await asyncio.sleep(max(base, 0.2 * self._nchunks) if base > 0 else 2)
            if base <= 0 or self.status != "online" or not self.client:
                continue
            try:
                if time.monotonic() - self._peers_at > 300:
                    await self._warmup()
                items = [
                    (cid, types.InputDialogPeer(p)) for cid, p in list(self.peers.items())
                    if self.engine.watching(self.acc, cid)
                ]
                chunks = [items[i:i + 100] for i in range(0, len(items), 100)]
                self._nchunks = max(1, len(chunks))
                self.last_poll = time.time()
                results = await asyncio.gather(
                    *(self._poll_chunk(c, last_top) for c in chunks), return_exceptions=True
                )
                for r in results:
                    if isinstance(r, errors.FloodWaitError):
                        await asyncio.sleep(r.seconds + 1)
                        break
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                pass

    async def _poll_chunk(self, chunk: list, last_top: dict[int, int]) -> None:
        assert self.client
        res = await self.client(functions.messages.GetPeerDialogsRequest(peers=[p for _, p in chunk]))
        tops = {
            (utils.get_peer_id(m.peer_id), m.id): m
            for m in res.messages if isinstance(m, types.Message)
        }
        for d in res.dialogs:
            top = getattr(d, "top_message", None)
            if not top:
                continue
            cid = utils.get_peer_id(d.peer)
            prev = last_top.get(cid)
            last_top[cid] = top
            if prev is None or top <= prev:       # первый проход только запоминает состояние
                continue
            m = tops.get((cid, top))
            if top - prev == 1 and m is not None:
                self._ingest(m)
                continue
            peer = self.peers.get(cid)
            if peer is None:
                continue
            for mm in await self.client.get_messages(peer, ids=list(range(max(prev + 1, top - 4), top + 1))):
                if mm:
                    self._ingest(mm)

    # ---- приём сообщений ----
    async def on_raw(self, upd) -> None:
        t0 = time.perf_counter()
        self.last_rx = time.time()
        self.cnt["raw"] += 1
        try:
            self._ingest(upd.message, t0)
        except Exception as e:  # noqa: BLE001
            self.log("error", f"Ошибка обработки сообщения: {e!r}")

    async def on_event(self, event) -> None:
        t0 = time.perf_counter()
        self.last_rx = time.time()
        self.cnt["ev"] += 1
        try:
            self._ingest(event.message, t0)
        except Exception as e:  # noqa: BLE001
            self.log("error", f"Ошибка обработки сообщения: {e!r}")

    def _tr(self, cid: int, m, verdict: str) -> None:
        self.trace.appendleft((time.strftime("%H:%M:%S"), self.titles.get(cid) or str(cid),
                               " ".join((m.message or "").split())[:50], verdict))

    def _push_bot(self, uid: int, m) -> None:
        """Ответ бота: кладём во входящие и мгновенно будим ожидающие активации."""
        self._rx_seq += 1
        self.inbox.append([self._rx_seq, uid, m, None])
        for f in self._waiters:
            if not f.done():
                f.set_result(None)

    async def _wait_reply(self, timeout: float, seq: int) -> None:
        if seq != self._rx_seq:   # пока разбирали сообщения, уже пришло новое — не ждём
            return
        fut = asyncio.get_running_loop().create_future()
        self._waiters.append(fut)
        try:
            await asyncio.wait_for(fut, timeout)
        except asyncio.TimeoutError:
            pass
        finally:
            if fut in self._waiters:
                self._waiters.remove(fut)

    def _ingest(self, m, t0: float | None = None) -> None:
        """Синхронный и быстрый разбор: ответ бота -> inbox, пост с чеком -> мгновенная активация."""
        if not isinstance(m, types.Message):
            return
        cnt = self.cnt
        if m.out:
            cnt["own"] += 1
            return
        pid = m.peer_id
        cid = utils.get_peer_id(pid)
        mk = (cid, m.id, m.edit_date)
        if mk in self._done:
            cnt["dup"] += 1
            return
        if len(self._done) > 20000:
            self._done.clear()
        self._done.add(mk)
        t0 = t0 or time.perf_counter()
        if isinstance(pid, types.PeerUser) and pid.user_id in self.bot_ids:
            cnt["bot"] += 1
            self._push_bot(pid.user_id, m)
            return
        eng = self.engine
        if not eng.running or not eng.watching(self.acc, cid):
            cnt["off"] += 1
            self._tr(cid, m, "чат не отслеживается")
            return
        services = eng.settings.get("services", {})
        links = [l for l in extract_links(m) if services.get(l.service, True)]
        if links:
            st = eng.settings
            seen = self.seen if st.get("claim_all_accounts", True) else eng.global_seen
            lag = self._lag(m)
            for link in links:
                cnt["links"] += 1
                key = (link.service, link.param)
                if key in seen:
                    self._tr(cid, m, f"{link.service}: дубль ссылки")
                    continue
                seen.add(key)
                self._tr(cid, m, f"ЧЕК {link.service} [{link.kind}] → активирую")
                seq0 = self._rx_seq
                pre, fire_ms = self._fire(link, t0)   # запрос уходит прямо сейчас, до создания задачи
                eng.spawn(self.claim(link, cid, t0, key, seen, pre, fire_ms, lag, seq0))
            return
        cnt["nolink"] += 1
        self._tr(cid, m, "нет ссылки на чек")
        self._log_unmatched(m, cid)
        if not m.reply_markup:
            return
        # Запасной вариант: чек в виде callback-кнопки «Получить» от бота
        frm = m.from_id.user_id if isinstance(m.from_id, types.PeerUser) else None
        if m.via_bot_id in self.bot_ids or frm in self.bot_ids:
            key = ("callback", f"{cid}:{m.id}")
            if key not in self.seen:
                self.seen.add(key)
                eng.spawn(self._press_logged(m, cid))

    @staticmethod
    def _lag(m) -> float:
        """Сколько секунд прошло с публикации поста до того, как он до нас дошёл (точность ±1 с)."""
        d = getattr(m, "edit_date", None) or getattr(m, "date", None)
        try:
            return max(0.0, time.time() - d.timestamp()) if d else 0.0
        except Exception:  # noqa: BLE001
            return 0.0

    def _fire(self, link: CheckLink, t0: float):
        """Быстрый путь: /start кладётся в очередь отправки Telethon синхронно, прямо из обработчика
        обновления — без создания задач, resolve и лишних await. -> (future | None, мс до постановки в очередь).
        None — быстрый путь недоступен (задержка/порог суммы/нет бота), тогда сработает обычная отправка."""
        st = self.engine.settings
        try:
            if int(st.get("click_delay_ms") or 0) > 0:
                return None, 0.0
            min_amount = float(st.get("min_amount") or 0)
            if min_amount and link.amount and link.amount[0] < min_amount:
                return None, 0.0
            bot = self.bots.get(link.bot.lower())
            if bot is None or self.client is None:
                return None, 0.0
            req = functions.messages.StartBotRequest(
                bot=utils.get_input_user(bot), peer=bot, start_param=link.param,
                random_id=int.from_bytes(os.urandom(8), "big", signed=True),
            )
            fut = self.client._sender.send(req)
            return fut, round((time.perf_counter() - t0) * 1000, 2)
        except Exception:  # noqa: BLE001
            return None, 0.0

    def _log_unmatched(self, m, cid: int) -> None:
        """Диагностика: ссылка на нашего бота есть, но не распознана как чек — пишем её в журнал."""
        urls = [getattr(b, "url", None) for b in _buttons(m)]
        urls += [getattr(e, "url", None) for e in (m.entities or ())]
        via = m.via_bot_id in self.bot_ids
        for u in urls:
            if not u or u in self._unmatched:
                continue
            low = u.lower()
            if via or any(f"/{b}" in low for b in BOT_USERNAMES_LOWER):
                self._unmatched.add(u)
                if len(self._unmatched) > 500:
                    self._unmatched.clear()
                self.log("warn", f"Ссылка не распознана как чек: {u[:120]}")

    async def _press_logged(self, m, cid: int) -> None:
        if await self._press(m, CLAIM_BTN_WORDS):
            self.log("ok", f"🖱 Нажата кнопка «Получить» в «{self.titles.get(cid, cid)}»")

    # ---- активация ----
    async def claim(self, link: CheckLink, chat_id: int, t0: float | None = None, key=None, seen=None,
                    pre=None, fire_ms: float = 0.0, lag: float = 0.0, seq0: int | None = None) -> None:
        t0 = t0 or time.perf_counter()
        eng = self.engine
        st = eng.settings
        if key is None:
            seen = self.seen if st.get("claim_all_accounts", True) else eng.global_seen
            key = (link.service, link.param)
            if key in seen:
                return
            seen.add(key)
        chat_title = self.titles.get(chat_id) or str(chat_id)

        min_amount = float(st.get("min_amount") or 0)
        if min_amount and link.amount and link.amount[0] < min_amount:
            self.log("warn", f"Пропущен: сумма {link.amount_text} меньше порога {min_amount:g}")
            self._record(link, chat_title, "skipped", "Меньше минимальной суммы", t0, 0, 0.0, lag)
            return

        delay = int(st.get("click_delay_ms") or 0)
        if delay > 0:
            await asyncio.sleep(delay / 1000)

        # 1) /start <param>: первая попытка уже ушла из обработчика (pre); обычная отправка — запасной путь
        seq0 = self._rx_seq if seq0 is None else seq0
        uid, detail = None, ""
        for i in range(max(1, int(st.get("retries", 3)))):
            try:
                if pre is not None and i == 0:
                    await pre
                    uid = self.bots[link.bot.lower()].user_id
                else:
                    uid = await self._send_start(link)
                break
            except errors.FloodWaitError as e:
                detail = f"FloodWait {e.seconds}s"
                if e.seconds > 10:
                    break
                await asyncio.sleep(e.seconds + 0.5)
            except Exception as e:  # noqa: BLE001
                detail = repr(e)
                await asyncio.sleep(0.2 if i else 0)
        send_ms = int((time.perf_counter() - t0) * 1000)

        # 2) Ждём ответ бота только для отчёта — активация уже произошла на сервере
        if uid is None:
            status = "error"
        else:
            self.log("info", f"🎯 {link.service} {link.amount_text} «{chat_title}» [{link.kind}] — "
                             f"запрос ушёл за {fire_ms or send_ms} мс, Telegram принял за {send_ms} мс")
            status, detail = await self._await_result(link, uid, seq0)

        if status not in ("success", "fail"):
            seen.discard(key)  # позволим повторить, если чек встретится снова
        self._record(link, chat_title, status, detail, t0, send_ms, fire_ms, lag)

    async def _send_start(self, link: CheckLink) -> int:
        assert self.client
        bot = self.bots.get(link.bot.lower())
        if bot is None:
            bot = await self.client.get_input_entity(link.bot)
            self.bots[link.bot.lower()] = bot
            self.bot_ids.add(bot.user_id)
        await self.client(functions.messages.StartBotRequest(
            bot=utils.get_input_user(bot),
            peer=bot,
            start_param=link.param,
            random_id=int.from_bytes(os.urandom(8), "big", signed=True),
        ))
        return bot.user_id

    def _record(self, link: CheckLink, chat_title: str, status: str, detail: str, t0: float, send_ms: int,
                fire_ms: float = 0.0, lag: float = 0.0) -> None:
        ms = int((time.perf_counter() - t0) * 1000)
        amount = parse_amount(detail) if status == "success" else None
        amount = amount or link.amount
        rec = {
            "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "account": self.label,
            "chat": chat_title,
            "service": link.service,
            "param": link.param,
            "amount": f"{amount[0]:g} {amount[1]}" if amount else "",
            "value": amount[0] if amount else None,
            "ticker": amount[1] if amount else "",
            "status": status,
            "detail": " ".join((detail or "").split())[:300],
            "ms": ms,
            "send_ms": send_ms,
            "fire_ms": fire_ms,
            "lag_s": round(lag, 1),
        }
        self.engine.record_claim(rec)
        if status == "success":
            if is_confirmed_success(detail):
                self.engine.notifier.notify_success(rec)
            self.log("ok", f"✅ Чек забран за {ms} мс! {rec['amount']} {link.service} • запрос ушёл за {fire_ms or send_ms} мс • "
                         f"Telegram принял за {send_ms} мс • пост дошёл через ~{lag:.0f} с")
        elif status == "fail":
            self.log("warn", f"⚠ Не удалось: {rec['detail'][:140]}")
        elif status == "skipped":
            pass
        else:
            if status == "timeout":
                self.engine.notifier.notify_unconfirmed(rec)
            self.log("error", f"❌ Ошибка/таймаут: {rec['detail'][:140]}")
        self.engine.claim_result.emit(rec)

    async def _await_result(self, link: CheckLink, uid: int, seq0: int) -> tuple[str, str]:
        """Событийное ожидание ответа бота (без get_messages): разбираем inbox по мере прихода."""
        st = self.engine.settings
        me = object()
        deadline = time.monotonic() + float(st.get("reply_timeout", 15))
        cursor, last, subscribed = seq0, "", False
        pressed: set[int] = set()
        while True:
            mark = self._rx_seq
            for e in list(self.inbox):
                seq, u, m, owner = e
                if seq <= cursor or u != uid or owner not in (None, me):
                    continue
                cursor = seq
                text = m.message or ""
                last = _describe(m) or last
                verdict = classify(text)
                if verdict in VERDICTS:
                    e[3] = me   # ответ «занят» этой активацией (при пачке чеков подряд)
                    if verdict == "captcha":
                        return "fail", "Требуется капча: " + text
                    return verdict, text
                if verdict == "subscribe":
                    if st.get("auto_subscribe", True) and not subscribed:
                        subscribed = True
                        e[3] = me
                        await self._subscribe_and_check(m)
                        continue
                    return "fail", "Нужна подписка: " + text
                if any("WebView" in type(b).__name__ or "startapp=" in (getattr(b, "url", "") or "")
                       for b in _buttons(m)):
                    e[3] = me
                    return "fail", "Бот просит открыть mini app (через /start не активируется): " + _describe(m)
                if m.reply_markup and m.id not in pressed:
                    pressed.add(m.id)
                    e[3] = me
                    self.engine.spawn(self._press(m, CLAIM_BTN_WORDS))   # не ждём ответ бота на клик
            left = deadline - time.monotonic()
            if left <= 0:
                return "timeout", last or "бот не ответил"
            await self._wait_reply(left, mark)

    async def _press(self, m, words) -> bool:
        """Нажатие callback-кнопки сырым запросом (работает и для сообщений из апдейтов)."""
        try:
            assert self.client
            for b in _buttons(m):
                data = getattr(b, "data", None)
                if data and any(w in (b.text or "").lower() for w in words):
                    peer = await self.client.get_input_entity(m.peer_id)
                    try:
                        await self.client(functions.messages.GetBotCallbackAnswerRequest(
                            peer=peer, msg_id=m.id, data=data))
                    except Exception:  # noqa: BLE001  (таймаут ответа бота — это нормально)
                        pass
                    return True
        except Exception as e:  # noqa: BLE001
            self.log("warn", f"Не удалось нажать кнопку: {e!r}")
        return False

    async def _subscribe_and_check(self, m) -> None:
        assert self.client
        client = self.client
        joined = 0
        for b in _buttons(m):
            url = getattr(b, "url", None)
            if not url or "start=" in url:
                continue
            try:
                inv = re.search(r"t\.me/(?:\+|joinchat/)([\w-]+)", url)
                if inv:
                    await client(functions.messages.ImportChatInviteRequest(inv.group(1)))
                    joined += 1
                    continue
                pub = re.search(r"t\.me/([A-Za-z0-9_]{4,})/?(?:\d+)?$", url)
                if pub and not pub.group(1).lower().endswith("bot"):
                    ent = await client.get_input_entity(pub.group(1))
                    await client(functions.channels.JoinChannelRequest(ent))
                    joined += 1
            except errors.UserAlreadyParticipantError:
                pass
            except Exception as e:  # noqa: BLE001
                self.log("warn", f"Не удалось подписаться ({url}): {e!r}")
        if joined:
            self.log("info", f"Подписался на {joined} канал(ов), проверяю…")
        await asyncio.sleep(0.3)
        await self._press(m, CHECK_BTN_WORDS)


class Engine(QObject):
    log = pyqtSignal(str, str, str)          # level, account, text
    account_status = pyqtSignal(str, str)    # account id, status
    claim_result = pyqtSignal(dict)
    running_changed = pyqtSignal(bool)
    _call = pyqtSignal(object)

    def __init__(self, store: Store) -> None:
        super().__init__()
        self.store = store
        self.running = False
        self.workers: dict[str, AccountWorker] = {}
        self.logins: dict[str, dict] = {}
        self.global_seen: set[tuple[str, str]] = set()
        self.notifier = Notifier(self)
        self.started_at = time.time()
        self.history: deque = deque(maxlen=30)      # последние результаты активаций
        self.problems: deque = deque(maxlen=20)     # последние предупреждения/ошибки
        self.stats = {"success": 0, "fail": 0, "error": 0, "timeout": 0, "skipped": 0}
        self.send_ms: deque = deque(maxlen=200)
        self.earned: dict[str, float] = {}          # сумма полученного по тикерам с запуска
        self.best_ms: int = 0                       # лучший результат «забрал за»
        self.log.connect(self._on_log)
        self._startup_reported = False
        self._tasks: set[asyncio.Task] = set()
        self._watchdog: asyncio.Task | None = None
        self._call.connect(self._invoke)
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self._run_loop, daemon=True)
        self.thread.start()
        # Команды /status и т.д. работают сразу, даже если аккаунты ещё подключаются или не подключились
        self.loop.call_soon_threadsafe(self.notifier.start_commands)

    def _on_log(self, level: str, acc: str, text: str) -> None:
        if level in ("warn", "error"):
            self.problems.appendleft((time.strftime("%H:%M:%S"), acc, text[:200]))

    def record_claim(self, rec: dict) -> None:
        self.history.appendleft(rec)
        self.stats[rec["status"]] = self.stats.get(rec["status"], 0) + 1
        if rec.get("send_ms"):
            self.send_ms.append(rec["send_ms"])
        if rec["status"] == "success":
            if rec.get("value") and rec.get("ticker"):
                self.earned[rec["ticker"]] = self.earned.get(rec["ticker"], 0.0) + rec["value"]
            if rec.get("ms") and (not self.best_ms or rec["ms"] < self.best_ms):
                self.best_ms = rec["ms"]

    @property
    def settings(self) -> dict:
        return self.store.settings

    # ---- межпоточные вызовы ----
    def _run_loop(self) -> None:
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    def _invoke(self, fn) -> None:
        try:
            fn()
        except Exception as e:  # noqa: BLE001
            print("UI callback error:", e)

    def run(self, coro, ok=None, err=None):
        """Запускает корутину в потоке движка, колбэки выполняются в GUI-потоке."""
        fut = asyncio.run_coroutine_threadsafe(coro, self.loop)

        def done(f):
            try:
                result = f.result()
            except BaseException as e:  # noqa: BLE001
                error = e
                if err:
                    self._call.emit(lambda: err(error))
                return
            if ok:
                self._call.emit(lambda: ok(result))

        fut.add_done_callback(done)
        return fut

    def spawn(self, coro) -> None:
        task = self.loop.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    # ---- клиенты ----
    def make_client(self, acc: dict) -> TelegramClient:
        return TelegramClient(
            StringSession(acc["string_session"]) if acc.get("string_session") else str(SESSIONS_DIR / acc["session"]),
            int(acc["api_id"]),
            acc["api_hash"],
            proxy=parse_proxy(self.settings.get("proxy", "")),
            device_model="Desktop",
            system_version="Windows 10",
            app_version="5.0",
            lang_code="ru",
            system_lang_code="ru-RU",
            **({"connection": _FAST_CONN} if _FAST_CONN else {}),
            connection_retries=-1,
            retry_delay=1,
            auto_reconnect=True,
            request_retries=5,
            flood_sleep_threshold=20,
        )

    def watching(self, acc: dict, chat_id: int) -> bool:
        if self.settings.get("monitor_all") or acc.get("monitor_all"):
            return True
        return str(chat_id) in (acc.get("chats") or {})

    # ---- запуск / остановка ----
    async def start_all(self) -> None:
        self.running = True
        self.global_seen.clear()
        self.running_changed.emit(True)
        await asyncio.gather(
            *(self.start_account(a) for a in self.store.accounts if a.get("enabled", True)),
            return_exceptions=True,
        )
        await self._report_accounts()
        self.notifier.start_commands()
        if not self._watchdog or self._watchdog.done():
            self._watchdog = self.loop.create_task(self._watch())

    async def _report_accounts(self) -> None:
        """Показывает все активные (подключённые) аккаунты; в Telegram — один раз за запуск программы."""
        active = [w for w in self.workers.values() if w.status == "online"]
        if not active:
            return
        infos = [w.describe() for w in active]
        self.log.emit("ok", "Система", f"Активные аккаунты ({len(infos)}):")
        for i, a in enumerate(infos, 1):
            uname = f" @{a['username']}" if a["username"] else ""
            phone = f" • {a['phone']}" if a["phone"] else ""
            self.log.emit("ok", "Система", f"  {i}. {a['name']}{uname}{phone} • ID {a['user_id']} • чаты: {a['chats']}")
        if not self._startup_reported and self.settings.get("notify_startup", True):
            self._startup_reported = True
            self.notifier.notify_startup(infos)

    async def stop_all(self) -> None:
        self.running = False
        if self._watchdog:
            self._watchdog.cancel()
            self._watchdog = None
        await asyncio.gather(*(w.stop() for w in self.workers.values()), return_exceptions=True)
        self.workers.clear()
        self.running_changed.emit(False)
        self.log.emit("info", "Система", "Мониторинг остановлен.")

    async def start_account(self, acc: dict) -> None:
        old = self.workers.get(acc["id"])
        if old:
            await old.stop()
        w = AccountWorker(self, acc)
        self.workers[acc["id"]] = w
        await w.start()

    async def stop_account(self, acc_id: str) -> None:
        w = self.workers.pop(acc_id, None)
        if w:
            await w.stop()

    async def _watch(self) -> None:
        """Следит, чтобы соединения были живы, и «будит» поток обновлений."""
        while True:
            await asyncio.sleep(15)
            for w in list(self.workers.values()):
                if w.status not in ("online", "connecting") or not w.client:
                    continue
                try:
                    if not w.client.is_connected():
                        w.set_status("connecting")
                        await w.client.connect()
                    await w.client(functions.updates.GetStateRequest())
                    if w.status != "online":
                        w.set_status("online")
                        w.log("ok", "Соединение восстановлено.")
                except Exception as e:  # noqa: BLE001
                    w.log("warn", f"Проблема связи, переподключаюсь: {e!r}")

    # ---- вход в аккаунт ----
    async def login_begin(self, acc: dict) -> bool:
        client = self.make_client(acc)
        await client.connect()
        sent = await client.send_code_request(acc["phone"])
        self.logins[acc["id"]] = {"client": client, "acc": acc, "hash": sent.phone_code_hash}
        return True

    async def login_code(self, acc_id: str, code: str):
        d = self.logins[acc_id]
        try:
            await d["client"].sign_in(d["acc"]["phone"], code.strip(), phone_code_hash=d["hash"])
        except errors.SessionPasswordNeededError:
            return "password"
        return await self._login_done(acc_id)

    async def login_password(self, acc_id: str, password: str):
        d = self.logins[acc_id]
        await d["client"].sign_in(password=password)
        return await self._login_done(acc_id)

    async def _login_done(self, acc_id: str) -> dict:
        d = self.logins.pop(acc_id)
        me = await d["client"].get_me()
        await d["client"].disconnect()
        name = " ".join(x for x in (me.first_name, me.last_name) if x) or d["acc"]["phone"]
        return {"name": name, "username": me.username or "", "user_id": me.id}

    async def login_cancel(self, acc_id: str, drop_session: bool = True) -> None:
        d = self.logins.pop(acc_id, None)
        if d:
            try:
                await d["client"].disconnect()
            except Exception:  # noqa: BLE001
                pass
            if drop_session:
                self.delete_session(d["acc"])

    @staticmethod
    def delete_session(acc: dict) -> None:
        for p in SESSIONS_DIR.glob(acc.get("session", "_none_") + ".session*"):
            try:
                p.unlink()
            except OSError:
                pass

    # ---- список чатов ----
    async def fetch_dialogs(self, acc_id: str) -> list[dict]:
        acc = self.store.account(acc_id)
        if not acc:
            raise RuntimeError("Аккаунт не найден")
        w = self.workers.get(acc_id)
        temp = False
        if w and w.client and w.client.is_connected() and w.status == "online":
            client = w.client
        else:
            client = self.make_client(acc)
            await client.connect()
            temp = True
            if not await client.is_user_authorized():
                await client.disconnect()
                raise RuntimeError("Аккаунт не авторизован")
        try:
            out = []
            async for d in client.iter_dialogs():
                ent = d.entity
                if getattr(ent, "bot", False):
                    kind = "bot"
                elif d.is_channel and not d.is_group:
                    kind = "channel"
                elif d.is_group:
                    kind = "group"
                else:
                    kind = "user"
                out.append({"id": d.id, "title": d.name or str(d.id), "kind": kind})
                if w:
                    w.titles[d.id] = d.name or str(d.id)
            return out
        finally:
            if temp:
                await client.disconnect()
