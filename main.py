import time
import uuid
from collections import defaultdict, deque
from threading import Lock

from fastapi import FastAPI, Request, Header, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

TOTAL_ORDERS = 54
RATE_LIMIT = 15
WINDOW_SECONDS = 10

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
    expose_headers=["Retry-After"],
)

# ---------- Fixed order catalog (IDs 1..T) ----------
CATALOG = [
    {"id": i, "item": f"item-{i}", "price": round(10 + i * 1.5, 2)}
    for i in range(1, TOTAL_ORDERS + 1)
]

# ---------- Idempotency store ----------
_idem_lock = Lock()
IDEMPOTENCY_STORE = {}  # key -> created order dict

_created_orders_lock = Lock()
CREATED_ORDERS = {}  # order_id -> order dict
_next_order_id = 1000  # separate namespace from catalog IDs to avoid confusion


def _make_order():
    global _next_order_id
    with _created_orders_lock:
        oid = str(_next_order_id)
        _next_order_id += 1
    order = {"id": oid, "status": "created", "created_at": time.time()}
    CREATED_ORDERS[oid] = order
    return order


# ---------- Rate limiter (fixed window per client) ----------
_rate_lock = Lock()
CLIENT_BUCKETS = defaultdict(deque)  # client_id -> deque of request timestamps


def check_rate_limit(client_id: str):
    now = time.time()
    with _rate_lock:
        bucket = CLIENT_BUCKETS[client_id]
        # drop timestamps outside the window
        while bucket and now - bucket[0] > WINDOW_SECONDS:
            bucket.popleft()

        if len(bucket) >= RATE_LIMIT:
            oldest = bucket[0]
            retry_after = max(1, int(WINDOW_SECONDS - (now - oldest)) + 1)
            return False, retry_after

        bucket.append(now)
        return True, 0


@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    if request.method == "OPTIONS":
        return await call_next(request)

    client_id = request.headers.get("X-Client-Id", "anonymous")
    allowed, retry_after = check_rate_limit(client_id)
    if not allowed:
        return JSONResponse(
            status_code=429,
            content={"error": "rate limit exceeded"},
            headers={
                "Retry-After": str(retry_after),
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Expose-Headers": "Retry-After",
            },
        )
    return await call_next(request)


# ---------- Endpoints ----------

@app.post("/orders", status_code=201)
async def create_order(request: Request, idempotency_key: str = Header(None, alias="Idempotency-Key")):
    if not idempotency_key:
        raise HTTPException(status_code=400, detail="Idempotency-Key header required")

    with _idem_lock:
        if idempotency_key in IDEMPOTENCY_STORE:
            existing = IDEMPOTENCY_STORE[idempotency_key]
            return JSONResponse(status_code=201, content=existing)

        order = _make_order()
        IDEMPOTENCY_STORE[idempotency_key] = order

    return order


@app.get("/orders")
async def list_orders(limit: int = Query(10, ge=1, le=TOTAL_ORDERS), cursor: str = Query(None)):
    # cursor encodes the next starting index (0-based) into CATALOG
    if cursor is None or cursor == "":
        start = 0
    else:
        try:
            start = int(cursor)
        except ValueError:
            raise HTTPException(status_code=400, detail="invalid cursor")

    if start < 0 or start > TOTAL_ORDERS:
        raise HTTPException(status_code=400, detail="invalid cursor")

    end = min(start + limit, TOTAL_ORDERS)
    items = CATALOG[start:end]

    next_cursor = str(end) if end < TOTAL_ORDERS else None

    return {
        "items": items,
        "orders": items,       # alias
        "next_cursor": next_cursor,
        "next": next_cursor,   # alias
    }
