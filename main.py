"""
RisKy-X Premium — multi-user web backend.

Replaces eel entirely. Serves your existing chart.html / login.html files
completely unchanged — they still call `eel.login(...)()` and
`eel.expose(onLoginSuccess)` exactly as before. The only new piece is
`/eel.js`, which speaks that same calling convention but over a real
WebSocket instead of eel's local desktop bridge.

Each browser tab = its own session = its own Session object (session.py)
= its own Quotex client. Nobody shares state with anybody else.
"""
import os
import uuid

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request
from fastapi.responses import FileResponse, HTMLResponse
from starlette.staticfiles import StaticFiles

from session import get_or_create_session, new_session_id, SESSIONS

app = FastAPI()

WEB_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "web")
os.makedirs(WEB_DIR, exist_ok=True)
os.makedirs(os.path.join(WEB_DIR, "wallpaper"), exist_ok=True)

SESSION_COOKIE = "riskyx_session"


@app.get("/")
async def index(request: Request):
    sid = request.cookies.get(SESSION_COOKIE)
    resp = FileResponse(os.path.join(WEB_DIR, "login.html"))
    if not sid:
        resp.set_cookie(SESSION_COOKIE, new_session_id(), httponly=True, samesite="lax")
    return resp


@app.get("/chart.html")
async def chart(request: Request):
    return FileResponse(os.path.join(WEB_DIR, "chart.html"))


@app.get("/eel.js")
async def eel_shim():
    """Drop-in replacement for eel's own eel.js, backed by our WebSocket."""
    return HTMLResponse(content=EEL_SHIM_JS, media_type="application/javascript")


# Serve wallpaper/static assets exactly like eel.init('web') did
app.mount("/web", StaticFiles(directory=WEB_DIR), name="web")


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()

    sid = websocket.cookies.get(SESSION_COOKIE)
    if not sid:
        sid = new_session_id()

    session = get_or_create_session(sid)
    session.ws = websocket

    try:
        while True:
            msg = await websocket.receive_json()
            if msg.get("type") == "call":
                await dispatch_call(session, msg)
    except WebSocketDisconnect:
        session.ws = None
        # NOTE: we don't tear the session down immediately on disconnect —
        # a page refresh also disconnects the socket. A background reaper
        # (TODO) should expire sessions that have been ws-less for N minutes.


async def dispatch_call(session, msg):
    """
    Routes a `{"type": "call", "name": "...", "args": [...]}` message from
    the browser to the matching method on the Session object — this is
    where each newly-ported @eel.expose function from engine.py gets wired
    up. Add one `elif` per function as you port it.
    """
    name = msg.get("name")
    args = msg.get("args", [])

    if name == "login":
        session.login(*args)
    else:
        print(f"[dispatch_call] no handler ported yet for: {name}")
        # TODO: as you port each of engine.py's remaining @eel.expose
        # functions into session.py, add a matching elif here.


EEL_SHIM_JS = """
(function () {
  const pending = {};
  const exposed = {};
  let ws;
  let wsReady = false;
  const queue = [];

  function connect() {
    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    ws = new WebSocket(proto + '//' + location.host + '/ws');
    ws.onopen = () => {
      wsReady = true;
      while (queue.length) ws.send(queue.shift());
    };
    ws.onclose = () => { wsReady = false; setTimeout(connect, 1500); };
    ws.onmessage = (evt) => {
      const msg = JSON.parse(evt.data);
      if (msg.type === 'expose_call') {
        const fn = exposed[msg.name];
        if (fn) fn.apply(null, msg.args || []);
        else console.warn('eel-shim: no exposed JS function named', msg.name);
      }
    };
  }
  connect();

  function send(obj) {
    const payload = JSON.stringify(obj);
    if (wsReady) ws.send(payload); else queue.push(payload);
  }

  // window.eel.someFunction(args)()  ->  sends a call, matching eel's own
  // slightly odd double-call convention so existing frontend code needs
  // NO changes.
  window.eel = new Proxy({}, {
    get(_, name) {
      if (name === 'expose') {
        return function (fn, exposedName) {
          exposed[exposedName || fn.name] = fn;
        };
      }
      return function (...args) {
        return function () {
          send({ type: 'call', name, args });
          return Promise.resolve();
        };
      };
    }
  });
})();
"""
