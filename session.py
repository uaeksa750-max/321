"""
Session — one of these is created per website visitor.

This replaces engine.py's global CLIENT / ASYNC_LOOP / CANDLES pattern.
Everything that used to be a module-level global in engine.py becomes an
attribute on this class instead, so two different visitors never share
state or accidentally touch each other's broker connection.
"""
import asyncio
import threading
import traceback
import time
import uuid

from pyquotex.stable_api import Quotex


class Session:
    def __init__(self, session_id: str):
        self.session_id = session_id
        self.client: Quotex | None = None
        self.ws = None  # the FastAPI WebSocket for pushing messages to this browser tab

        # Per-session candle/engine state (mirrors engine.py globals, now scoped per-user)
        self.current_asset = None
        self.candles = {}
        self.current_candle = None
        self.current_timeframe = 60

        # Each session gets its OWN asyncio event loop running in a background
        # thread, exactly like engine.py's single global ASYNC_LOOP — just one
        # per visitor instead of one for the whole process.
        self.loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(target=self._run_loop, daemon=True)
        self._loop_thread.start()

        self.last_seen = time.time()

    def _run_loop(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    def shutdown(self):
        """Called when a visitor disconnects / session expires."""
        try:
            if self.client:
                # best-effort close of the broker connection
                asyncio.run_coroutine_threadsafe(self._close_client(), self.loop)
        except Exception:
            pass
        self.loop.call_soon_threadsafe(self.loop.stop)

    async def _close_client(self):
        try:
            self.client.close()
        except Exception:
            pass

    # ── bridge back to this visitor's browser tab ──────────────────────────
    async def call_js(self, fn_name: str, *args):
        """
        Equivalent of engine.py's `eel.onLoginSuccess()()` pattern —
        pushes a message telling THIS visitor's browser to run a JS
        function it registered with eel.expose(...).
        """
        if self.ws is not None:
            try:
                await self.ws.send_json({"type": "expose_call", "name": fn_name, "args": args})
            except Exception:
                traceback.print_exc()

    # ── ported eel.expose functions live below, one per method ─────────────
    # This is where each of engine.py's ~20+ @eel.expose functions gets
    # ported over time. `login` is done as the working example.

    async def connect_to_quotex(self, email, password):
        try:
            self.client = Quotex(email=email, password=password, lang="en")
            success, reason = await self.client.connect()
            if not success:
                return False, reason
            await self.client.change_account("PRACTICE")
            # TODO: port realtime_heartbeat()/market_activity_ping()/process_message()
            # from engine.py the same way — as methods on this Session, scheduled
            # on self.loop instead of the old global ASYNC_LOOP.
            return True, ""
        except Exception as e:
            return False, str(e)

    def login(self, email, password):
        """Direct port of engine.py's @eel.expose def login(email, password)."""
        def run():
            try:
                future = asyncio.run_coroutine_threadsafe(
                    self.connect_to_quotex(email, password), self.loop
                )
                success, reason = future.result()
                if success:
                    asyncio.run_coroutine_threadsafe(self.call_js("onLoginSuccess"), self.loop)
                else:
                    asyncio.run_coroutine_threadsafe(self.call_js("onLoginError", reason), self.loop)
            except Exception as e:
                asyncio.run_coroutine_threadsafe(self.call_js("onLoginError", str(e)), self.loop)
        threading.Thread(target=run, daemon=True).start()


# ── global session registry ────────────────────────────────────────────────
SESSIONS: dict[str, Session] = {}
SESSIONS_LOCK = threading.Lock()


def get_or_create_session(session_id: str) -> Session:
    with SESSIONS_LOCK:
        s = SESSIONS.get(session_id)
        if s is None:
            s = Session(session_id)
            SESSIONS[session_id] = s
        s.last_seen = time.time()
        return s


def new_session_id() -> str:
    return uuid.uuid4().hex
