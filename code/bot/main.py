from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

from backend import bot_copilot, crypto, db
from backend.apc import APCShadowRunner, RunnerConfig, storage as apc_storage
from backend.apc import notifier as apc_notifier
from backend.apc import tg_views as apc_tg_views

logger = logging.getLogger(__name__)
_APC_WORKER = None


def _apc_env_enabled() -> bool:
    return str(os.getenv("APC_ENABLED", "")).strip().lower() in ("true", "1", "yes")


def _apc_runtime_status(now_ts: int | None = None) -> dict:
    worker = _APC_WORKER
    if worker is not None:
        try:
            runner = getattr(worker, "runner", None)
            if runner is not None:
                return runner.get_runtime_status(now_ts=now_ts)
        except Exception:
            logger.warning("APC worker runtime status failed")
    runner = APCShadowRunner(config=RunnerConfig.from_env())
    return runner.get_runtime_status(now_ts=now_ts)


def _apc_active_runner_config() -> RunnerConfig | None:
    worker = _APC_WORKER
    if worker is not None:
        runner = getattr(worker, "runner", None)
        cfg = getattr(runner, "config", None)
        if cfg is not None:
            try:
                env_cfg = RunnerConfig.from_env()
                if cfg != env_cfg:
                    return cfg
            except Exception:
                return cfg
    return None


class ChatAction:
    TYPING = "typing"


class TelegramBadRequest(RuntimeError):
    """Raised when Telegram Bot API rejects a request with HTTP 400 / Bad Request."""


_COPILOT_THREAD_POOL = ThreadPoolExecutor(max_workers=8, thread_name_prefix="bot-copilot")
_COPILOT_LOOP_LOCK = threading.Lock()
_COPILOT_LOOP: asyncio.AbstractEventLoop | None = None
_COPILOT_LOOP_THREAD: threading.Thread | None = None
_COPILOT_ACTIVE_TASKS: set[asyncio.Task] = set()


def _ensure_copilot_loop() -> asyncio.AbstractEventLoop:
    """Start (once) a background asyncio loop for non-blocking `asyncio.create_task` copilot handling."""
    global _COPILOT_LOOP, _COPILOT_LOOP_THREAD
    with _COPILOT_LOOP_LOCK:
        if _COPILOT_LOOP is not None and _COPILOT_LOOP.is_running():
            return _COPILOT_LOOP
        loop = asyncio.new_event_loop()
        ready = threading.Event()

        def _runner() -> None:
            asyncio.set_event_loop(loop)
            ready.set()
            loop.run_forever()

        t = threading.Thread(target=_runner, name="hudozhnik-copilot-loop", daemon=True)
        t.start()
        ready.wait(timeout=2.0)
        _COPILOT_LOOP = loop
        _COPILOT_LOOP_THREAD = t
        return loop


def load_env() -> None:
    path = Path(__file__).resolve().parents[1] / ".env"
    if not path.exists():
        if os.getenv("TELEGRAM_BOT_TOKEN"):
            return
        raise RuntimeError("Missing local .env; copy .env.example and configure it.")
    try:
        raw_env = path.read_text(encoding="utf-8-sig")
    except OSError as exc:
        # Under systemd, EnvironmentFile is read by PID 1 before privileges are dropped.
        # The runtime user may therefore be unable to read a root-owned 0600 .env.
        if os.getenv("TELEGRAM_BOT_TOKEN"):
            return
        raise RuntimeError("Cannot read local .env and required environment is not loaded.") from exc
    for line in raw_env.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


class Telegram:
    def __init__(self, token: str):
        self.base = f"https://api.telegram.org/bot{token}/"
        self._username: str | None = None
        self._client_lock = threading.Lock()
        self._client = (
            httpx.Client(
                timeout=httpx.Timeout(connect=10.0, read=40.0, write=10.0, pool=10.0),
                limits=httpx.Limits(max_keepalive_connections=8, max_connections=16, keepalive_expiry=20.0),
                follow_redirects=True,
            )
            if httpx is not None
            else None
        )

    def _reset_client(self) -> None:
        if httpx is None:
            return
        with self._client_lock:
            old = self._client
            self._client = httpx.Client(
                timeout=httpx.Timeout(connect=10.0, read=40.0, write=10.0, pool=10.0),
                limits=httpx.Limits(max_keepalive_connections=8, max_connections=16, keepalive_expiry=20.0),
                follow_redirects=True,
            )
        if old is not None:
            try:
                old.close()
            except Exception:
                pass

    def close(self) -> None:
        with self._client_lock:
            old = self._client
            self._client = None
        if old is not None:
            try:
                old.close()
            except Exception:
                pass

    def call(self, method: str, payload: dict):
        if self._client is not None:
            url = self.base + method
            max_attempts = 3
            for attempt in range(max_attempts):
                try:
                    with self._client_lock:
                        client = self._client
                    if client is None:
                        break
                    resp = client.post(url, json=payload)
                    try:
                        result = resp.json()
                    except Exception:
                        if getattr(resp, "status_code", None) != 429:
                            raise
                        result = {
                            "ok": False,
                            "error_code": 429,
                            "description": "Too Many Requests",
                            "parameters": {"retry_after": 1},
                        }
                    if not result.get("ok"):
                        desc = str(result.get("description") or "Telegram API returned an error")
                        code = int(result.get("error_code") or resp.status_code or 0)
                        if code == 429 and attempt < max_attempts - 1:
                            retry_after = (result.get("parameters") or {}).get("retry_after", 1)
                            try:
                                delay = float(retry_after)
                            except (TypeError, ValueError):
                                delay = 1.0
                            time.sleep(min(max(delay, 0.1), 10.0))
                            continue
                        if code == 400 or "bad request" in desc.lower():
                            raise TelegramBadRequest(desc)
                        raise RuntimeError(desc)
                    return result["result"]
                except TelegramBadRequest:
                    raise
                except Exception as exc:
                    is_transport = httpx is not None and isinstance(exc, httpx.TransportError)
                    if is_transport and attempt < max_attempts - 1:
                        self._reset_client()
                        continue
                    raise
        data = json.dumps(payload).encode()
        req = urllib.request.Request(
            self.base + method,
            data=data,
            headers={"Content-Type": "application/json"},
        )
        max_attempts = 3
        for attempt in range(max_attempts):
            try:
                with urllib.request.urlopen(req, timeout=40) as response:
                    result = json.load(response)
            except urllib.error.HTTPError as exc:
                if exc.code == 400:
                    raise TelegramBadRequest(f"Telegram API 400 Bad Request ({method})") from exc
                if exc.code == 429 and attempt < max_attempts - 1:
                    retry_after = 1
                    try:
                        body = json.loads(exc.read().decode("utf-8", "replace"))
                        retry_after = (body.get("parameters") or {}).get("retry_after", 1)
                    except Exception:
                        pass
                    try:
                        delay = float(retry_after)
                    except (TypeError, ValueError):
                        delay = 1.0
                    time.sleep(min(max(delay, 0.1), 10.0))
                    continue
                raise
            if not result.get("ok"):
                desc = str(result.get("description") or "Telegram API returned an error")
                code = int(result.get("error_code") or 0)
                if code == 429 and attempt < max_attempts - 1:
                    retry_after = (result.get("parameters") or {}).get("retry_after", 1)
                    try:
                        delay = float(retry_after)
                    except (TypeError, ValueError):
                        delay = 1.0
                    time.sleep(min(max(delay, 0.1), 10.0))
                    continue
                if code == 400 or "bad request" in desc.lower():
                    raise TelegramBadRequest(desc)
                raise RuntimeError(desc)
            return result["result"]
        raise RuntimeError("Telegram API недоступен после нескольких попыток.")

    def send(
        self,
        chat_id: int,
        text: str,
        keyboard: dict | None = None,
        parse_mode: str | None = None,
    ):
        body: dict = {"chat_id": chat_id, "text": str(text)[:4096]}
        if keyboard:
            body["reply_markup"] = keyboard
        if parse_mode:
            body["parse_mode"] = parse_mode
        return self.call("sendMessage", body)

    def get_username(self) -> str:
        if self._username:
            return self._username
        env_name = os.getenv("TELEGRAM_BOT_USERNAME", "").strip().lstrip("@")
        try:
            me = self.call("getMe", {})
            uname = str((me or {}).get("username") or "").strip().lstrip("@")
            if uname:
                self._username = uname
                return uname
        except Exception:
            pass
        if env_name:
            self._username = env_name
            return env_name
        return ""

    def send_action(self, chat_id: int, action: str = "typing"):
        try:
            self.call("sendChatAction", {"chat_id": chat_id, "action": action})
        except Exception:
            pass

    def answer_callback(self, callback_query_id: str, text: str = "", show_alert: bool = False):
        try:
            self.call(
                "answerCallbackQuery",
                {
                    "callback_query_id": callback_query_id,
                    "text": str(text)[:190],
                    "show_alert": bool(show_alert),
                },
            )
        except Exception:
            pass

    def edit_message(self, chat_id: int, message_id: int, text: str, reply_markup: dict | None = None):
        body: dict = {
            "chat_id": chat_id,
            "message_id": int(message_id),
            "text": str(text)[:4096],
        }
        if reply_markup is not None:
            body["reply_markup"] = reply_markup
        try:
            return self.call("editMessageText", body)
        except Exception as exc:
            if "message is not modified" in str(exc).lower():
                return None
            logger.warning("Telegram editMessageText failed: %s", exc)
            return None

    def set_my_commands(self, commands: list[dict[str, str]]):
        try:
            return self.call("setMyCommands", {"commands": commands})
        except Exception:
            return None


BOT_PUBLIC_COMMANDS = [
    {"command": "start", "description": "Открыть «Художник»"},
]

CAPABILITIES_BUTTON_TEXT = "Что ты можешь?"

MAIN_REPLY_KEYBOARD = {
    "keyboard": [[{"text": CAPABILITIES_BUTTON_TEXT}]],
    "resize_keyboard": True,
    "is_persistent": True,
}


def build_capabilities_text() -> str:
    return (
        "🎨 Что умеет «Художник» («Рынок Нарисован»)\n\n"
        "В этом чате (ИИ-копилот):\n"
        "• Свободное общение и живой поиск актуальной информации в интернете;\n"
        "• Живые котировки, изменение за 24ч, рыночные импульсы и объёмы;\n"
        "• Проверка баланса, открытых позиций и быстрое открытие/закрытие сделок на активной бирже с подтверждением кнопкой и учётом твоего риска.\n\n"
        "В Mini App «Художник» (по кнопке ниже):\n"
        "• Подключение API-ключей биржи и управление торговлей;\n"
        "• Дневник сделок: история позиций, итоговый PnL, комиссии и винрейт;\n"
        "• Радар: поиск аномалий объёма, памп-движений и потенциальных сигналов;\n"
        "• ИИ-Ассистент: разбор скриншотов графиков с карандашной разметкой уровней и зон, свежие крипто-новости и обучение трейдингу."
    )


def _is_capabilities_trigger(text: str) -> bool:
    norm = " ".join(str(text or "").strip().lower().split())
    return norm in ("что ты можешь?", "что ты можешь", "что умеешь?", "что умеешь")


def _parse_target_telegram_id(parts: list[str]) -> int | None:
    if len(parts) < 2:
        return None
    raw = parts[1].strip()
    if not raw.isdigit():
        return None
    uid = int(raw)
    return uid if uid > 0 else None


def _notify_access_granted(bot, target_id: int) -> None:
    try:
        bot.send(
            int(target_id),
            f"✅ Доступ к «Художнику» открыт (ID {int(target_id)}). "
            "Откройте Mini App или нажмите «Проверить доступ».",
        )
    except Exception as exc:
        logger.warning("Access grant notification failed for %s: %s", target_id, exc)


def _handle_access_callback(bot, cb_id: str, admin_uid: int, data: str, chat_id, message_id) -> None:
    if int(admin_uid) not in db.get_env_admin_ids():
        if cb_id:
            bot.answer_callback(cb_id, "Команда доступна только администратору.", show_alert=True)
        return
    action, _, raw_target = data.partition(":")
    try:
        target_id = int(raw_target)
    except (TypeError, ValueError):
        target_id = 0
    if target_id <= 0:
        if cb_id:
            bot.answer_callback(cb_id, "Некорректный Telegram ID.")
        return
    if action == "access_approve":
        db.allow_user(target_id, added_by=int(admin_uid))
        if chat_id and message_id:
            bot.edit_message(
                chat_id,
                message_id,
                f"✅ Доступ выдан ({target_id})",
                reply_markup={"inline_keyboard": []},
            )
        _notify_access_granted(bot, target_id)
        if cb_id:
            bot.answer_callback(cb_id, "Доступ выдан")
        return
    if action == "access_reject":
        if chat_id and message_id:
            bot.edit_message(
                chat_id,
                message_id,
                f"❌ Запрос отклонён ({target_id})",
                reply_markup={"inline_keyboard": []},
            )
        if cb_id:
            bot.answer_callback(cb_id, "Запрос отклонён")


def handle_callback_query(bot, callback_query: dict) -> None:
    cb_id = str(callback_query.get("id") or "")
    user = callback_query.get("from") or {}
    user_id = user.get("id")
    data = str(callback_query.get("data") or "")
    msg = callback_query.get("message") or {}
    chat = msg.get("chat") or {}
    chat_id = chat.get("id")
    message_id = msg.get("message_id")

    if chat.get("type") != "private":
        if cb_id:
            bot.answer_callback(cb_id, "Доступно только в личном чате.")
        return

    if not user_id:
        if cb_id:
            bot.answer_callback(cb_id, "Пользователь не определён.")
        return

    uid = int(user_id)
    if data.startswith("access_approve:") or data.startswith("access_reject:"):
        _handle_access_callback(bot, cb_id, uid, data, chat_id, message_id)
        return
    if not db.is_user_allowed(uid):
        if cb_id:
            bot.answer_callback(cb_id, "Доступ закрыт.", show_alert=True)
        return

    result = bot_copilot.execute_order_callback(uid, data)
    if cb_id:
        bot.answer_callback(cb_id, result.get("toast") or "", show_alert=not result.get("ok"))
    if result.get("edit_text") and chat_id and message_id:
        bot.edit_message(chat_id, message_id, result["edit_text"], reply_markup={"inline_keyboard": []})


def _bot_send(
    bot,
    chat_id: int,
    text: str,
    keyboard: dict | None = None,
    parse_mode: str | None = None,
    plain_fallback_text: str | None = None,
):
    fallback = plain_fallback_text
    if fallback is None:
        fallback = bot_copilot.strip_markdown_plain(re.sub(r"<[^>]+>", "", str(text or "")))
    if parse_mode:
        try:
            return bot.send(chat_id, text, keyboard, parse_mode=parse_mode)
        except TelegramBadRequest:
            pass
        except TypeError:
            pass
    if keyboard is not None:
        return bot.send(chat_id, fallback if parse_mode else text, keyboard)
    return bot.send(chat_id, fallback if parse_mode else text)


async def _typing_loop(bot, chat_id: int, interval: float = 4.0, first_sent: asyncio.Event | None = None) -> None:
    """Background coroutine sending ChatAction.TYPING every `interval` seconds until cancelled."""
    if not hasattr(bot, "send_action"):
        if first_sent is not None:
            first_sent.set()
        return
    loop = asyncio.get_running_loop()
    try:
        while True:
            try:
                await loop.run_in_executor(_COPILOT_THREAD_POOL, bot.send_action, chat_id, ChatAction.TYPING)
            except Exception:
                if first_sent is not None:
                    first_sent.set()
                return
            if first_sent is not None:
                first_sent.set()
                first_sent = None
            await asyncio.sleep(interval)
    except asyncio.CancelledError:
        return


async def _handle_copilot_message_async(bot, uid: int, chat_id: int, text: str) -> None:
    """Run AI copilot with background ChatAction.TYPING, HTML formatting + plain fallback, and error guard."""
    loop = asyncio.get_running_loop()
    typing_ready = asyncio.Event()
    typing_task = asyncio.create_task(_typing_loop(bot, chat_id, interval=4.0, first_sent=typing_ready))
    try:
        # Give the typing indicator a chance to fire, but do not block the shared loop.
        try:
            await asyncio.wait_for(typing_ready.wait(), timeout=0.5)
        except asyncio.TimeoutError:
            pass
        res = await loop.run_in_executor(_COPILOT_THREAD_POOL, bot_copilot.handle_bot_message, uid, text)
        raw_plain = str((res or {}).get("text") or "").strip()
        if not raw_plain:
            raw_plain = "⚠️ Не удалось сформировать ответ. Попробуй повторить запрос."
        plain_text = bot_copilot.strip_markdown_plain(raw_plain)
        html_text = str((res or {}).get("html_text") or "").strip() or bot_copilot.markdown_to_telegram_html(raw_plain)
        keyboard = (res or {}).get("reply_markup")
        await loop.run_in_executor(
            _COPILOT_THREAD_POOL,
            lambda: _bot_send(
                bot,
                chat_id,
                html_text,
                keyboard,
                parse_mode="HTML",
                plain_fallback_text=plain_text,
            ),
        )
    except Exception as exc:
        print(f"[bot_copilot] Error for user {uid}: {exc}", file=sys.stderr, flush=True)
        try:
            await loop.run_in_executor(
                _COPILOT_THREAD_POOL,
                lambda: _bot_send(bot, chat_id, f"⚠️ Не удалось обработать запрос: {str(exc)[:240]}"),
            )
        except Exception:
            pass
    finally:
        typing_task.cancel()
        try:
            await typing_task
        except asyncio.CancelledError:
            pass


def _dispatch_copilot_async(bot, uid: int, chat_id: int, text: str) -> None:
    """Schedule copilot processing via `asyncio.create_task` without blocking other commands."""
    loop = _ensure_copilot_loop()

    def _spawn() -> None:
        task = asyncio.create_task(_handle_copilot_message_async(bot, uid, chat_id, text))
        _COPILOT_ACTIVE_TASKS.add(task)
        task.add_done_callback(_COPILOT_ACTIVE_TASKS.discard)

    loop.call_soon_threadsafe(_spawn)


def _resolve_bot_username(bot) -> str:
    if hasattr(bot, "get_username") and callable(bot.get_username):
        uname = str(bot.get_username() or "").strip().lstrip("@")
        if uname:
            return uname
    attr = str(getattr(bot, "username", "") or "").strip().lstrip("@")
    if attr:
        return attr
    return os.getenv("TELEGRAM_BOT_USERNAME", "").strip().lstrip("@")


def _is_valid_webapp_url(app_url: str) -> bool:
    url = str(app_url or "").strip()
    if not url or any(char.isspace() for char in url):
        return False
    try:
        parsed = urllib.parse.urlsplit(url)
        # Accessing .port also validates malformed port values.
        _ = parsed.port
    except ValueError:
        return False
    return (
        parsed.scheme.lower() == "https"
        and bool(parsed.hostname)
        and parsed.username is None
        and parsed.password is None
    )


def _open_app_keyboard(app_url: str, button_text: str = "Открыть Художник") -> dict | None:
    if _is_valid_webapp_url(app_url):
        return {"inline_keyboard": [[{"text": button_text, "web_app": {"url": app_url.strip()}}]]}
    return None


def _schedule_chat_menu_button(bot, app_url: str) -> None:
    """Configure Telegram's Mini App menu button once without delaying polling startup."""
    url = str(app_url or "").strip()
    if not _is_valid_webapp_url(url):
        return

    def _configure() -> None:
        try:
            bot.call(
                "setChatMenuButton",
                {
                    "menu_button": {
                        "type": "web_app",
                        "text": "Открыть Mini App",
                        "web_app": {"url": url},
                    }
                },
            )
        except Exception as exc:
            # Do not include exception text: a transport error can contain the bot API URL/token.
            logger.warning("Telegram setChatMenuButton failed (%s)", type(exc).__name__)

    try:
        threading.Thread(target=_configure, name="telegram-menu-button", daemon=True).start()
    except Exception as exc:
        logger.warning("Could not schedule Telegram menu button setup (%s)", type(exc).__name__)


def _format_user_date(created_at: str | None) -> str:
    raw = str(created_at or "").strip()
    if len(raw) >= 10:
        return raw[:10]
    return "—"


def handle_message(bot, message: dict, app_url: str, *, async_copilot: bool = False) -> None:
    user = message.get("from", {})
    user_id = user.get("id")
    chat = message.get("chat") or {}
    chat_id = chat.get("id")
    if not user_id or not chat_id:
        return
    if chat.get("type") != "private":
        return
    uid = int(user_id)
    text = str(message.get("text", "") or "").strip()
    parts = text.split()
    cmd = parts[0].split("@", 1)[0].lower() if parts else ""

    if cmd == "/start" and len(parts) >= 2 and parts[1].startswith("inv_"):
        token = parts[1][4:].strip()
        start_app_keyboard = _open_app_keyboard(app_url, "🔑 Войти в Mini App")
        if db.is_user_allowed(uid):
            db.sync_user_username(uid, user.get("username"))
            _bot_send(
                bot,
                chat_id,
                "🎨 У вас уже есть доступ к «Художнику» («Рынок Нарисован»).\n"
                + ("Нажмите кнопку ниже, чтобы открыть Mini App." if start_app_keyboard else "Откройте Mini App, чтобы продолжить."),
                start_app_keyboard or MAIN_REPLY_KEYBOARD,
            )
            return
        res = db.redeem_invite_link(token, uid, user.get("username"))
        if res.get("ok"):
            _bot_send(
                bot,
                chat_id,
                "🎨 Добро пожаловать в закрытый тест «Художник» («Рынок Нарисован»)!\n\n"
                "Доступ активирован. Нажмите кнопку ниже, чтобы открыть Mini App, "
                "или задайте любой вопрос прямо в этот чат.",
                start_app_keyboard or MAIN_REPLY_KEYBOARD,
            )
            return
        reason = res.get("reason")
        if reason == "expired":
            _bot_send(
                bot,
                chat_id,
                "⚠️ Срок действия инвайт-ссылки истёк.\n\n"
                "Идёт закрытый тест «Художник». Попросите новую ссылку или отправьте свой Telegram ID администратору "
                "(нажмите, чтобы скопировать):\n"
                f"<code>{uid}</code>",
                start_app_keyboard,
                parse_mode="HTML",
            )
        elif reason == "exhausted":
            _bot_send(
                bot,
                chat_id,
                "⚠️ Эта инвайт-ссылка уже использована или исчерпана.\n\n"
                "Идёт закрытый тест «Художник». Отправьте свой Telegram ID администратору "
                "(нажмите, чтобы скопировать):\n"
                f"<code>{uid}</code>",
                start_app_keyboard,
                parse_mode="HTML",
            )
        else:
            _bot_send(
                bot,
                chat_id,
                "⚠️ Инвайт-ссылка недействительна.\n\n"
                "Идёт закрытый тест «Художник». Отправьте свой Telegram ID администратору "
                "(нажмите, чтобы скопировать):\n"
                f"<code>{uid}</code>",
                start_app_keyboard,
                parse_mode="HTML",
            )
        return

    admin_commands = ("/allow", "/add", "/revoke", "/deny", "/del", "/users", "/invite", "/model")
    if cmd in admin_commands:
        admins = db.get_env_admin_ids()
        if uid not in admins:
            bot.send(chat_id, "Команда доступна только администратору.")
            return
        if cmd == "/invite":
            max_uses = 1
            ttl_hours = None
            if len(parts) >= 2:
                try:
                    max_uses = int(parts[1])
                except ValueError:
                    bot.send(chat_id, "Использование: /invite [max_uses] [ttl_hours]")
                    return
            if len(parts) >= 3:
                try:
                    ttl_hours = int(parts[2])
                except ValueError:
                    bot.send(chat_id, "Использование: /invite [max_uses] [ttl_hours]")
                    return
            try:
                inv = db.create_invite_link(created_by=uid, max_uses=max_uses, ttl_hours=ttl_hours)
            except ValueError as exc:
                bot.send(chat_id, f"⚠️ {exc}")
                return
            bot_username = _resolve_bot_username(bot)
            link = (
                f"https://t.me/{bot_username}?start=inv_{inv['token']}"
                if bot_username
                else f"https://t.me/<bot_username>?start=inv_{inv['token']}"
            )
            uses_label = "одноразовая (1 активация)" if max_uses == 1 else f"на {max_uses} активаций"
            ttl_label = f", срок действия {ttl_hours} ч" if ttl_hours is not None else ""
            bot.send(
                chat_id,
                f"🎟 Инвайт-ссылка создана ({uses_label}{ttl_label}):\n{link}",
            )
            return
        if cmd == "/model":
            if len(parts) < 2:
                current = db.get_active_image_model()
                bot.send(
                    chat_id,
                    f"🎨 Активная модель перерисовки графиков: {current}\n"
                    f"Чтобы переключить: /model <имя_модели>",
                )
                return
            new_model = parts[1].strip()
            try:
                saved = db.set_active_image_model(new_model)
                bot.send(chat_id, f"✅ Модель перерисовки графиков переключена на: {saved['value']}")
            except ValueError as exc:
                bot.send(chat_id, f"⚠️ {exc}")
            return
        if cmd in ("/allow", "/add"):
            target_id = _parse_target_telegram_id(parts)
            if target_id is None:
                bot.send(chat_id, f"Использование: {cmd} <telegram_id>")
                return
            result = db.allow_user(target_id, added_by=uid)
            status_text = "добавлен в Whitelist" if result.get("created") else "активирован в Whitelist"
            bot.send(chat_id, f"Пользователь {target_id} {status_text}.")
            _notify_access_granted(bot, target_id)
            return
        if cmd in ("/revoke", "/deny", "/del"):
            target_id = _parse_target_telegram_id(parts)
            if target_id is None:
                bot.send(chat_id, f"Использование: {cmd} <telegram_id>")
                return
            if target_id == uid:
                bot.send(chat_id, "Нельзя отключить собственный аккаунт администратора.")
                return
            if target_id in admins:
                bot.send(chat_id, "Нельзя отключить администратора из ADMIN_TELEGRAM_IDS.")
                return
            changed = db.deny_user(target_id)
            if changed:
                bot.send(chat_id, f"Доступ пользователя {target_id} отключён.")
            else:
                bot.send(chat_id, f"Пользователь {target_id} не найден в Whitelist.")
            return
        if cmd == "/users":
            users = db.list_active_users()
            mode_line = "Режим доступа: закрытый тест (только whitelist и инвайты)."
            if not users:
                bot.send(chat_id, mode_line + "\nАктивных пользователей в Whitelist нет.")
                return
            lines = [f"Активные пользователи Whitelist ({len(users)}):", mode_line]
            for row in users:
                tag = " [admin]" if row["telegram_id"] in admins else ""
                uname = f"@{row['username']}" if row.get("username") else "без username"
                date_str = _format_user_date(row.get("created_at"))
                lines.append(f"• {uname} · {row['telegram_id']} · {date_str}{tag}")
            bot.send(chat_id, "\n".join(lines))
            return

    apc_commands = (
        "/apc",
        "/apc_status",
        "/apc_stats",
        "/apc_last",
        "/apc_diag",
        "/apc_pause",
        "/apc_resume",
        *apc_tg_views.APC_OBSERVABILITY_COMMANDS,
    )
    if cmd in apc_commands:
        if not apc_notifier.is_apc_admin(uid):
            _bot_send(
                bot,
                chat_id,
                "Команда доступна только администратору.",
                parse_mode=None,
            )
            return
        if cmd in apc_tg_views.APC_OBSERVABILITY_COMMANDS:
            text = apc_tg_views.handle_apc_observability_command(
                cmd,
                parts[1:],
                now_ts=int(time.time()),
                runtime_status_fn=lambda ts: _apc_runtime_status(ts),
                worker_enabled=_apc_env_enabled(),
                runner_config=_apc_active_runner_config(),
            )
            _bot_send(bot, chat_id, text, parse_mode=None)
            return
        if cmd in ("/apc", "/apc_status"):
            status = _apc_runtime_status(int(time.time()))
            text = apc_notifier.format_status_message(
                status,
                _apc_env_enabled(),
                apc_notifier.get_apc_poll_interval_sec(),
            )
        elif cmd == "/apc_stats":
            now_ts = int(time.time())
            arg = parts[1].strip() if len(parts) >= 2 and parts[1].strip() else ""
            if arg:
                arg_lower = arg.lower()
                if arg_lower == "all":
                    text = apc_notifier.format_stats_message(
                        apc_storage.get_apc_summary(now_ts - 86400),
                        apc_storage.get_apc_summary(None),
                        strategy_version="все версии",
                    )
                else:
                    version = arg
                    text = apc_notifier.format_stats_message(
                        apc_storage.get_apc_summary(
                            now_ts - 86400, strategy_version=version
                        ),
                        apc_storage.get_apc_summary(
                            None, strategy_version=version
                        ),
                        strategy_version=f"v{version}",
                    )
            else:
                version = apc_storage.APC_STRATEGY_VERSION
                text = apc_notifier.format_stats_message(
                    apc_storage.get_apc_summary(now_ts - 86400),
                    apc_storage.get_apc_summary(None),
                    version_summary_24h=apc_storage.get_apc_summary(
                        now_ts - 86400, strategy_version=version
                    ),
                    version_summary_all=apc_storage.get_apc_summary(
                        None, strategy_version=version
                    ),
                )
        elif cmd == "/apc_diag":
            arg = parts[1].strip() if len(parts) >= 2 and parts[1].strip() else ""
            if not arg:
                version = apc_storage.APC_STRATEGY_VERSION
            elif arg.lower() == "all":
                version = None
            else:
                version = arg
            text = apc_notifier.format_diagnostics_message(
                apc_storage.get_apc_diagnostics(strategy_version=version)
            )
        elif cmd == "/apc_last":
            text = apc_notifier.format_last_evaluations(
                apc_storage.get_recent_evaluations(7),
                apc_storage.get_recent_closed_trades(3),
            )
        elif cmd == "/apc_pause":
            apc_storage.set_apc_paused(True)
            text = "⏸ APC Shadow: новые сигналы не принимаются (ПАУЗА)."
        else:
            apc_storage.set_apc_paused(False)
            text = "▶️ APC Shadow: приём новых сигналов возобновлён (АКТИВЕН)."
        _bot_send(bot, chat_id, text, parse_mode=None)
        return

    if cmd == "/start":
        app_keyboard = _open_app_keyboard(app_url, "🔑 Войти в Mini App")
        if db.is_user_allowed(uid):
            db.sync_user_username(uid, user.get("username"))
            _bot_send(
                bot,
                chat_id,
                "🎨 Привет! Я «Художник».\n"
                "Пиши сюда вопросы или нажми кнопку ниже, чтобы сразу открыть Mini App.",
                app_keyboard or MAIN_REPLY_KEYBOARD,
            )
        else:
            _bot_send(
                bot,
                chat_id,
                "🎨 Привет! Я «Художник». Перейди в Mini App для авторизации: "
                "там проверяется доступ и привязывается аккаунт.\n\n"
                "Если доступ закрыт, в Mini App появятся твой Telegram ID и подсказка, "
                "как запросить доступ:\n"
                f"<code>{uid}</code>",
                app_keyboard or MAIN_REPLY_KEYBOARD,
                parse_mode="HTML",
            )
        return

    if not db.is_user_allowed(uid):
        _bot_send(
            bot,
            chat_id,
            "🔒 Доступ пока закрыт — идёт закрытый тест «Художник».\n\n"
            "Чтобы получить доступ, перейдите по инвайт-ссылке или отправьте свой Telegram ID администратору "
            "(нажмите, чтобы скопировать):\n"
            f"<code>{uid}</code>",
            parse_mode="HTML",
        )
        return

    db.sync_user_username(uid, user.get("username"))
    if not text:
        return

    if cmd == "/limit":
        usage = db.get_user_ai_usage(uid)
        exchange_st = bot_copilot.get_user_active_exchange_status(uid)
        tz_off = db.get_bot_timezone_offset()
        tz_sign = "+" if tz_off >= 0 else ""
        if usage["is_admin"]:
            quota_line = f"• Лимит ИИ на сегодня: Безлимит (админ) · использовано {usage['used']}"
        else:
            quota_line = (
                f"• Остаток ИИ на сегодня: {usage['remaining']} из {usage['limit']} "
                f"(сброс в 00:00 UTC{tz_sign}{tz_off})"
            )
        if exchange_st["connected"]:
            ex_name = bot_copilot.get_exchange_display_name(exchange_st.get("exchange"))
            exchange_line = f"• Биржа {ex_name}: подключена ({exchange_st['key_mask']})"
        else:
            exchange_line = "• Биржа: не подключена (добавьте ключи биржи в Настройках Mini App)"
        bot.send(chat_id, f"📊 Статус копилота «Художник»\n{quota_line}\n{exchange_line}")
        return

    if cmd == "/clear":
        removed = db.clear_bot_chat_history(uid)
        bot.send(chat_id, f"🧹 История диалога очищена ({removed} сообщений).")
        return

    if cmd in ("/start", "/menu"):
        bot.send(
            chat_id,
            "Привет! Это «Художник» («Рынок Нарисован»).\n"
            "Пиши сюда любой вопрос — по рынку, интернету, котировкам или сделкам на активной бирже.\n"
            "Нажми «Что ты можешь?», чтобы посмотреть все возможности и открыть Mini App.",
            MAIN_REPLY_KEYBOARD,
        )
        return

    if _is_capabilities_trigger(text):
        inline_kb = _open_app_keyboard(app_url)
        bot.send(chat_id, build_capabilities_text(), inline_kb)
        return

    # Regular message -> AI Copilot in private Telegram chat
    quota = db.check_and_consume_bot_quota(uid)
    if not quota["allowed"]:
        if quota["reason"] == "cooldown":
            bot.send(chat_id, f"⏳ Подождите {quota['wait_seconds']} сек. перед следующим запросом.")
        else:
            tz_off = db.get_bot_timezone_offset()
            tz_sign = "+" if tz_off >= 0 else ""
            bot.send(
                chat_id,
                f"🚫 Достигнут суточный лимит ({quota['limit']} запросов). "
                f"Сброс произойдёт в 00:00 (UTC{tz_sign}{tz_off}).",
            )
        return

    if async_copilot:
        _dispatch_copilot_async(bot, uid, chat_id, text)
        return

    asyncio.run(_handle_copilot_message_async(bot, uid, chat_id, text))


def main() -> None:
    global _APC_WORKER
    load_env()
    crypto.validate_encryption_key()
    db_path = db.init_db()

    from backend import radar as radar_mod
    from backend.exchanges import weex as weex_mod

    try:
        weex_mod.ensure_core_coin_icons()
    except Exception:
        pass
    radar_mod.start_background_worker()

    from backend import server as srv_mod
    from backend.server import Handler
    from http.server import ThreadingHTTPServer

    host = os.getenv("APP_HOST", "127.0.0.1")
    port = int(os.getenv("APP_PORT", "8080"))
    web_server = ThreadingHTTPServer((host, port), Handler)
    web_thread = threading.Thread(target=web_server.serve_forever, name="hudozhnik-web", daemon=True)
    web_thread.start()
    # Warm quotes cache in background only in the real running server (never at module import).
    try:
        srv_mod.start_market_warmer()
    except Exception:
        pass
    token = os.environ["TELEGRAM_BOT_TOKEN"]
    app_url = os.getenv("MINI_APP_URL", "").strip()
    bot = Telegram(token)
    bot.set_my_commands(BOT_PUBLIC_COMMANDS)
    _schedule_chat_menu_button(bot, app_url)
    offset = 0
    print(f"SQLite database ready: {db_path}", flush=True)
    print(f"Художник backend: http://{host}:{port} (LOCAL_DEV_AUTH={os.getenv('LOCAL_DEV_AUTH', 'false')})", flush=True)
    print("Художник bot polling started", flush=True)

    def _run_callback(cb: dict) -> None:
        try:
            handle_callback_query(bot, cb)
        except Exception:
            print("[bot] Unhandled error in handle_callback_query:", file=sys.stderr, flush=True)
            traceback.print_exc()

    def _run_message(msg: dict) -> None:
        try:
            handle_message(bot, msg, app_url, async_copilot=True)
        except Exception:
            print("[bot] Unhandled error in handle_message:", file=sys.stderr, flush=True)
            traceback.print_exc()

    worker_pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="bot-worker")
    apc_worker = None
    if _apc_env_enabled():
        try:
            apc_worker = apc_notifier.APCBackgroundWorker(
                config=RunnerConfig.from_env(),
                send_message=lambda chat_id, text: _bot_send(
                    bot, chat_id, text, parse_mode=None
                ),
            )
            apc_worker.start()
            _APC_WORKER = apc_worker
            print("APC shadow worker started", flush=True)
        except Exception as exc:
            logger.warning("Failed to start APC worker: %s", type(exc).__name__)
            apc_worker = None
            _APC_WORKER = None
    try:  # noqa: SIM105 - normal process lifecycle
        while True:
            try:
                updates = bot.call(
                    "getUpdates",
                    {"offset": offset, "timeout": 30, "allowed_updates": ["message", "callback_query"]},
                )
                for update in updates:
                    offset = update["update_id"] + 1
                    callback_query = update.get("callback_query")
                    if callback_query:
                        worker_pool.submit(_run_callback, callback_query)
                        continue
                    message = update.get("message")
                    if not message:
                        continue
                    worker_pool.submit(_run_message, message)
            except KeyboardInterrupt:
                raise
            except Exception as exc:
                print(f"[bot] Polling/API issue ({type(exc).__name__}): {exc}; retrying in 3s", file=sys.stderr, flush=True)
                time.sleep(3)
    finally:
        if apc_worker is not None:
            try:
                apc_worker.stop()
            except Exception:
                logger.warning("APC worker stop failed")
        _APC_WORKER = None
        worker_pool.shutdown(wait=False)
        bot.close()
        web_server.shutdown()
        web_server.server_close()


if __name__ == "__main__":
    main()
