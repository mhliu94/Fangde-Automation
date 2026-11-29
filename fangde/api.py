"""Signed Fangde API with account-bound, optional password session renewal."""
from __future__ import annotations
from fangde import latency
from contextlib import contextmanager, nullcontext
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from decimal import Decimal
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import threading
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request
from . import legacy_holdings as fd
from .lock import EmulatorLock, fair_thread_lock
from .diagnostics import workflow_step
HOST = "https://apitrade.techfx88.com"
READ_PATHS = {
    "orders": ("GET", "/trade/index/todayOrder"),
    "order_detail": ("GET", "/trade/index/orderDetail"),
    "order_history": ("GET", "/trade/index/historyOrder"),
    "positions": ("POST", "/trade/index/portfolio"),
    "summary": ("POST", "/trade/asset/summary2"),
    "accounts": ("POST", "/user/index/account_list"),
    "user_info": ("POST", "/user/index/info"),
    "settings": ("GET", "/app/setting/global"),
    "security": ("GET", "/quotes/stock/detail"),
}
class SessionError(RuntimeError):
    """A session must be renewed or bootstrapped again; messages contain no secrets."""


class AuthenticationRequired(SessionError):
    """Human verification or replacement account credentials are required."""

    def __init__(self, message, *, scope="unknown", api_code=None, http_status=None, endpoint=None):
        super().__init__(message)
        self.scope = scope
        self.api_code = api_code
        self.http_status = http_status
        self.endpoint = endpoint

    def diagnostics(self):
        """Only protocol metadata, never response bodies or credentials."""
        return {"scope": self.scope, "api_code": self.api_code,
                "http_status": self.http_status, "endpoint": self.endpoint}


class TransportError(SessionError):
    """A read can be retried; a mutation must first be reconciled."""


class AcceptedWithoutOrderNumber(TransportError):
    """The submit returned application-level success without a broker ticket."""


@dataclass(frozen=True)
class ApiResult:
    path: str
    http_status: int
    api_code: int | None
    elapsed_ms: float
    request_id: str
    payload: dict[str, Any] = field(repr=False)

    @property
    def ok(self) -> bool:
        return self.http_status == 200 and self.api_code == 0

    def summary(self) -> dict[str, Any]:
        return {"ok": self.ok, "path": self.path, "http_status": self.http_status,
                "api_code": self.api_code, "elapsed_ms": self.elapsed_ms,
                "request_id": self.request_id, "uses_captured_signature": False}


class ApiError(RuntimeError):
    def __init__(self, result: ApiResult):
        self.result = result
        super().__init__(f"API request failed: HTTP {result.http_status}, code {result.api_code}.")



def save_session(path, state):
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd.private_write(path, json.dumps(state, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
    if os.name == "posix":
        descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try: os.fsync(descriptor)
        finally: os.close(descriptor)

def load_session(path):
    try: state = fd.load_config(path)
    except fd.FangdeError as error: raise AuthenticationRequired(str(error)) from None
    identity = state.get("identity", {})
    if state.get("version") not in (2,3) or not isinstance(identity, dict):
        raise AuthenticationRequired("Export a version-2 or version-3 Fangde session with an account label.")
    if state.get('version')==3 and not isinstance(state.get('authentication'),dict):
        raise AuthenticationRequired('Version-3 sessions require a bound password profile.')
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", str(identity.get("account_id", ""))):
        raise SessionError("Export has no valid logical account ID.")
    if not re.fullmatch(r"[0-9a-f]{64}", str(identity.get("subject_sha256", ""))):
        raise SessionError("Export has no broker identity binding.")
    return state

def exact_positive(value, name):
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise ValueError(f"{name} must be an exact decimal string.")
    text = str(value)
    if not re.fullmatch(r"\d{1,16}(?:\.\d{1,8})?", text) or Decimal(text) <= 0:
        raise ValueError(f"{name} must be a positive plain decimal.")
    return text

class ApiClient:
    def __init__(self, settings, *, opener=None):
        self.settings, self.opener = settings, opener
    @classmethod
    def from_settings(cls, settings): return cls(settings)
    def _bound_state(self):
        # save_session publishes one complete private file by atomic rename.
        # A read can validate its own immutable account-bound token snapshot
        # without waiting behind another request's trading-token renewal.
        state = load_session(self.settings.session_path)
        identity = state["identity"]
        if (identity["account_id"] != str(self.settings.require("fangde.accountId")) or
                identity["subject_sha256"] != self.settings.require("api.subjectSha256")):
            raise AuthenticationRequired("Session belongs to a different account. Import the matching export.")
        if 'authentication' in state:
            from .authentication import validate_profile
            validate_profile(state)
        return state

    @contextmanager
    def _session(self):
        with fair_thread_lock(str(self.settings.session_path)), \
                EmulatorLock(Path(str(self.settings.session_path)+'.lock'),300):
            yield self._bound_state()

    def account_context(self):
        return dict(self._bound_state()["identity"])
    @latency.timed("broker_request", "_send", arg=3)
    def _send(self, state, method, path, fields):
        if set(fields) & {"token", "tradeToken", "_t", "_sign"}:
            raise ValueError("Request cannot override authentication fields.")
        token, trade = state["session"]["token"], state["session"].get("trade_token", "")
        stamp = str(int(time.time()))
        signed = {**fields, "token": token, "_t": stamp,
                  "_sign": hashlib.md5((token + stamp + fd.SIGNING_SUFFIX).encode()).hexdigest()}
        if trade and path not in ("/trade/index/todayOrder", "/user/index/account_list", "/app/setting/global", "/quotes/stock/detail"):
            signed["tradeToken"] = trade
        encoded = urlencode(signed).encode("ascii")
        url, body = HOST + path, None
        headers = {"Accept":"application/json", "User-Agent":"okhttp/4.12.0", **state.get("headers",{})}
        if method=="GET": url += "?" + encoded.decode()
        else:
            body=encoded
            headers["Content-Type"]="application/x-www-form-urlencoded"
        if (method, path) in READ_PATHS.values():
            prepared = getattr(self, "_read_opener", None)
        else:
            prepared = getattr(self, "_financial_opener", None)
        opener = self.opener or prepared or fd.Client(state).opener
        start=time.monotonic()
        try:
            with opener.open(Request(url,data=body,headers=headers,method=method),
                             timeout=float(self.settings.get("api.requestTimeoutSeconds",15))) as response:
                maximum=int(self.settings.get("api.maxResponseBytes",4194304))
                raw=response.read(maximum+1)
        except HTTPError as error:
            status=error.code
            error.close()
            if status in (401,403):
                raise AuthenticationRequired(
                    f"Fangde authentication failed (HTTP {status}, endpoint {path}).",
                    http_status=status, endpoint=path) from None
            raise TransportError(f"Fangde HTTP {status}; no automatic write retry.") from None
        except (URLError,TimeoutError,OSError,http.client.HTTPException):
            raise TransportError("Fangde network failure; reconcile submitted requests before retrying.") from None
        if len(raw)>maximum: raise TransportError("Fangde response exceeded the size limit.")
        try: result=json.loads(raw)
        except (ValueError,UnicodeError): raise TransportError("Fangde returned invalid JSON.") from None
        if not isinstance(result,dict) or type(result.get("status")) not in (str,int) or not re.fullmatch(r"-?\d+",str(result["status"])):
            raise TransportError("Fangde returned an unrecognized status.")
        code=int(result["status"])
        if code in (1001,1101,1102,1107,1401,401,403) or (code and re.search(r"登录|登錄|交易密码|交易密碼|验证码|驗證碼|token|session|authentication",
            str(result.get("info") or result.get("message") or ""),re.I)):
            scope = "login" if code == 1001 else "trade" if code in (1101,1102) else "unknown"
            raise AuthenticationRequired(
                f"Fangde authentication failed (code {code}, scope {scope}, endpoint {path}).",
                scope=scope, api_code=code, http_status=200, endpoint=path)
        value=ApiResult(path,200,code,(time.monotonic()-start)*1000,stamp,fd.redact(result,(token,trade)))
        if not value.ok: raise ApiError(value)
        if "data" not in value.payload:
            if path == "/trade/index/orderActionAdd":
                raise AcceptedWithoutOrderNumber("Successful Fangde submission omitted data.")
            raise TransportError("Fangde success response is missing data.")
        return value
    def read(self, endpoint, params=None):
        if endpoint not in READ_PATHS: raise ValueError("Unsupported Fangde read operation.")
        fields=dict(params or {})
        if endpoint=="orders":
            if fields: raise ValueError("Today's endpoint returns the complete list without client page parameters.")
            fields={"force":"1","category":"0","bs_flag":"B,S"}
        elif endpoint in ("positions","summary"): fields.setdefault("force","1")
        needs_trade = endpoint in ('positions','summary','order_history','order_detail')
        state = self._bound_state()
        if ('authentication' in state and (not state['session'].get('token')
                or (needs_trade and not state['session'].get('trade_token')))):
            with self._session() as latest:
                return self._read_authenticated(latest,*READ_PATHS[endpoint],fields,needs_trade=needs_trade)
        # Normal reads use an account-validated, private snapshot of the tokens.
        # Holding the renewal/write lock across network I/O would make a slow
        # portfolio request block the independent half-second order poller.
        try:
            return self._send(state,*READ_PATHS[endpoint],fields)
        except AuthenticationRequired as error:
            if 'authentication' not in state or error.scope not in ('login','trade'):
                raise
            with self._session() as latest:
                # Another reader or write may already have renewed this session.
                # Reuse it; only renew ourselves if the rejected tokens persist.
                return self._read_authenticated(latest,*READ_PATHS[endpoint],fields,needs_trade=needs_trade,
                    initial_error=error if latest['session'] == state['session'] else None)

    def _read_authenticated(self,state,method,path,fields,*,needs_trade,initial_error=None):
        from .authentication import PasswordAuthentication
        auth=PasswordAuthentication(self.settings,self.opener)
        renewed=set()
        for attempt in range(3):
            if 'authentication' in state:
                if not state['session'].get('token') and 'login' not in renewed:
                    auth.renew(state,'login');renewed.add('login')
                if needs_trade and not state['session'].get('trade_token') and 'trade' not in renewed:
                    if 'login' not in renewed:
                        try:self._send(state,*READ_PATHS['accounts'],{})
                        except AuthenticationRequired as error:
                            if error.scope!='login':raise
                            auth.renew(state,'login');renewed.add('login')
                    auth.renew(state,'trade');renewed.add('trade')
            try:
                if initial_error is not None:
                    error, initial_error = initial_error, None
                    raise error
                return self._send(state,method,path,fields)
            except AuthenticationRequired as error:
                if ('authentication' not in state or error.scope not in ('login','trade')
                        or error.scope in renewed or attempt==2):raise
                auth.renew(state,error.scope)
                renewed.add(error.scope)
        raise AuthenticationRequired('Session could not be restored.')

    def authenticate(self,*,retry=False):
        from .authentication import PasswordAuthentication
        with self._session() as state:
            auth=PasswordAuthentication(self.settings,self.opener)
            auth.renew(state,'login',retry=retry)
            auth.renew(state,'trade',retry=retry)
            self._send(state,*READ_PATHS['positions'],{'force':'1'})
            return {'ok':True,'account_id':state['identity']['account_id'],
                    'login_restored':True,'trading_unlocked':True,'holdings_verified':True}

@dataclass(frozen=True, repr=False)
class _WriteLoginCheck:
    client: object
    token_digest: bytes
    checked_at: float
    error: AuthenticationRequired | None = None


@dataclass(repr=False)
class _CancelCheck:
    client: object
    order_id: str
    credentials: tuple
    checked_at: float
    used: bool = False


class TradingApiClient(ApiClient):
    def start_preconnect(self):
        self._cancel_turn = threading.Condition()
        self._priority_tickets = set()
        self._ioc_reads = ThreadPoolExecutor(max_workers=2, thread_name_prefix="fangde-ioc-login-read")
        self._ticket_checks = {}
        if self.opener is None:
            from .prepared_https import PreparedHTTPS, ReadOnlyHTTPS, prepared_opener
            self._prepared_https = PreparedHTTPS(float(self.settings.get("api.requestTimeoutSeconds", 15)))
            self._financial_opener = prepared_opener(self._prepared_https)
            self._read_opener = ReadOnlyHTTPS(HOST.removeprefix("https://"), READ_PATHS.values(),
                                              self._prepared_https.context, int(self.settings.get("api.maxResponseBytes", 4194304)))

    def close_preconnect(self):
        self._ioc_reads.shutdown(wait=True, cancel_futures=True)
        self._ticket_checks.clear()
        prepared = getattr(self, "_prepared_https", None)
        if prepared is not None:
            self._read_opener.close()
            prepared.close()
            self._financial_opener = self._prepared_https = self._read_opener = None

    @contextmanager
    def prioritize_cancel(self, identifier):
        with self._cancel_turn:
            self._priority_tickets.add(identifier)
        try:
            yield
        finally:
            self._release_cancel(identifier)

    def _release_cancel(self, identifier):
        turn = getattr(self, "_cancel_turn", None)
        if turn is not None:
            with turn:
                self._priority_tickets.discard(identifier)
                turn.notify_all()

    def _await_financial_turn(self):
        turn = getattr(self, "_cancel_turn", None)
        if turn is not None:
            with turn:
                turn.wait_for(lambda: not self._priority_tickets)

    def prepare_login_check(self):
        """Check the current login during this order's other independent reads."""
        state = self._bound_state()
        prepared = getattr(self, "_prepared_https", None)
        if prepared is not None:
            prepared.prime(HOST.removeprefix("https://"), 2)
        token = state["session"].get("token")
        if "authentication" not in state or not token:
            return None
        try:
            self._send(state, *READ_PATHS["accounts"], {})
        except AuthenticationRequired as exc:
            return _WriteLoginCheck(self, hashlib.sha256(token.encode()).digest(), time.monotonic(),exc)
        return _WriteLoginCheck(self, hashlib.sha256(token.encode()).digest(), time.monotonic())

    @staticmethod
    def _credentials(state):
        session = state["session"]
        return (state["identity"]["account_id"], state["identity"]["subject_sha256"],
                hashlib.sha256(session["token"].encode()).digest(),
                hashlib.sha256(session["trade_token"].encode()).digest())

    def _authorize_write(self, state, login_check):
        from .authentication import PasswordAuthentication
        workflow_step("validate_login")
        token = state["session"].get("token")
        current = (isinstance(login_check, _WriteLoginCheck) and login_check.client is self and token
                   and login_check.token_digest == hashlib.sha256(token.encode()).digest()
                   and 0 <= time.monotonic() - login_check.checked_at <= 2)
        if not current or login_check.error:
            self._read_authenticated(state, *READ_PATHS["accounts"], {}, needs_trade=False,
                                     initial_error=login_check.error if current else None)
        workflow_step("unlock_trading")
        opener = self.opener or getattr(self, "_financial_opener", None)
        PasswordAuthentication(self.settings, opener).renew(state, "trade")

    def prepare_cancel(self, identifier):
        turn = getattr(self, "_cancel_turn", None)
        with turn if turn is not None else nullcontext():
            pending = getattr(self, "_ticket_checks", {}).pop(identifier, None)
        try:
            login = pending.result() if pending is not None else self.prepare_login_check()
        except TransportError:
            if pending is None:
                raise
            login = self.prepare_login_check()
        with self._session() as state:
            if "authentication" in state:
                self._authorize_write(state, login)
                return _CancelCheck(self, identifier, self._credentials(state), time.monotonic())
        return None

    def submit_ioc(self, body, *, before_send, login_check=None):
        return self.write("submit", body, before_send=before_send, login_check=login_check, prepare_ioc=True)

    def write(self, operation, body, *, before_send, login_check=None, cancel_check=None, prepare_ioc=False):
        if operation=="withdraw":
            number=body.get("order_id")
            if not isinstance(number,str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,100}",number):
                raise ValueError("Invalid exact Fangde order number.")
            path,fields="/trade/index/orderActionCancel",{"order_no":number}
        elif operation=="submit":
            counter=body.get("counter_id","").split("/")
            if len(counter)!=3 or counter[:2]!=["ST","US"] or not re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,23}",counter[2]):
                raise ValueError("Only US stock tickets are supported.")
            if body.get("action") not in ("1","2") or body.get("order_type") not in ("LO","MO"):
                raise ValueError("Only buy/sell market and limit orders are supported.")
            qty=exact_positive(body.get("quantity"),"quantity")
            if Decimal(qty)!=Decimal(qty).to_integral_value(): raise ValueError("Whole-share quantities are required.")
            reference=exact_positive(body.get("_reference_price"),"reference price")
            price=exact_positive(body.get("price"),"limit price") if body["order_type"]=="LO" else reference
            extended=str(body.get("force_only_rth","1"))=="2"
            if body["order_type"]=="MO" and extended: raise ValueError("Market orders are regular-session only.")
            path="/trade/index/orderActionAdd"
            fields={"symbol":counter[2],"exchange":"US","bs_flag":"B" if body["action"]=="1" else "S",
                "order_type":"PL" if body["order_type"]=="LO" else "M","qty":qty,"price":price,
                "market_price":reference,"duration_type":"DayOrder","valid_end_date":"",
                "extended_trading":"1" if extended else "0","coupon_id":"","need_transfer":""}
        else: raise ValueError("Unsupported Fangde write operation.")
        if operation == "submit":
            self._await_financial_turn()
        with self._session() as state:
            if 'authentication' in state:
                # The cancel's own fresh password unlock may finish alongside
                # the order-detail lookup. Only this exact write can consume it.
                authorized = (operation == "withdraw" and isinstance(cancel_check, _CancelCheck)
                              and not cancel_check.used and cancel_check.client is self
                              and cancel_check.order_id == body["order_id"] and state["session"].get("trade_token")
                              and not any(state["authentication"].get("blocked", {}).values())
                              and self._credentials(state) == cancel_check.credentials
                              and 0 <= time.monotonic() - cancel_check.checked_at <= 2)
                if authorized:
                    cancel_check.used = True
                else:
                    self._authorize_write(state, login_check)
            if not state["session"].get("trade_token"):
                raise AuthenticationRequired("Unlock trading in Fangde and export the trading token first.")
            workflow_step("submit" if operation=="submit" else "cancel")
            before_send()
            pending = None
            if prepare_ioc and operation == "submit" and getattr(self, "_ioc_reads", None) is not None:
                # This is only an account-list read. The cancel gets its own
                # password unlock after a verified original order number exists.
                from .diagnostics import read_context
                pending = self._ioc_reads.submit(read_context().run, self.prepare_login_check)
            try:
                data = self._send(state, "POST", path, fields).payload["data"]
            finally:
                if operation == "withdraw":
                    self._release_cancel(body["order_id"])
            if operation=="submit":
                if isinstance(data, str) and re.fullmatch(r"[0-9]{8}US[0-9]+", data):
                    identifier = data
                elif not isinstance(data,dict) or data.get("order_no") in (None, ""):
                    raise AcceptedWithoutOrderNumber("Successful Fangde submission omitted order_no.")
                elif not isinstance(data["order_no"], str):
                    raise TransportError("No exact order number returned. Do not resubmit; reconcile manually.")
                else:
                    identifier = data["order_no"]
                if pending is not None:
                    with self._cancel_turn:
                        self._ticket_checks[identifier] = pending
                        if len(self._ticket_checks) > 8:
                            self._ticket_checks.pop(next(iter(self._ticket_checks)))
                return {"order_id_str": identifier}
            return data
