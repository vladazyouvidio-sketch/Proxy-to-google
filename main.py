import asyncio
import traceback
import httpx
import websockets
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import StreamingResponse

app = FastAPI()

# Google AI API (Gemini) — REST
TARGET_HTTP = "https://generativelanguage.googleapis.com"

# Google AI API Live/WebSocket endpoint
TARGET_WS = "wss://generativelanguage.googleapis.com"


@app.get("/")
async def health():
    return {"status": "ok"}


@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"])
async def proxy_http(request: Request, path: str):
    url = f"{TARGET_HTTP}/{path}"

    headers = {
        k: v
        for k, v in request.headers.items()
        if k.lower() not in ("host", "content-length")
    }
    body = await request.body()

    client = httpx.AsyncClient(timeout=55.0)
    req = client.build_request(
        method=request.method,
        url=url,
        headers=headers,
        params=request.query_params,
        content=body,
    )
    resp = await client.send(req, stream=True)

    excluded = {
        "content-encoding",
        "content-length",
        "transfer-encoding",
        "connection",
    }
    resp_headers = {
        k: v for k, v in resp.headers.items() if k.lower() not in excluded
    }

    async def stream_body():
        try:
            # aiter_bytes() распаковывает gzip/deflate — критично для SSE-потока
            async for chunk in resp.aiter_bytes():
                yield chunk
        finally:
            await resp.aclose()
            await client.aclose()

    return StreamingResponse(
        stream_body(),
        status_code=resp.status_code,
        headers=resp_headers,
    )


@app.websocket("/{path:path}")
async def proxy_ws(client_ws: WebSocket, path: str):
    query = client_ws.url.query
    target_url = f"{TARGET_WS}/{path}" + (f"?{query}" if query else "")

    # Пробрасываем только нужные для аутентификации заголовки
    extra_headers = {}
    for k, v in client_ws.headers.items():
        if k.lower() in ("x-goog-api-key", "authorization"):
            extra_headers[k] = v

    # Подпротоколы (например, для Gemini Live) — если клиент их запросил
    subprotocols = client_ws.scope.get("subprotocols") or None

    try:
        target_ws = await websockets.connect(
            target_url,
            additional_headers=extra_headers,
            subprotocols=subprotocols,
            open_timeout=15,
            max_size=None,
        )
    except Exception as e:
        print(f"Failed to connect to Google WS ({target_url}): {e}")
        traceback.print_exc()
        await client_ws.close(code=1011)
        return

    # Подтверждаем соединение клиенту, сохраняя выбранный подпротокол
    await client_ws.accept(subprotocol=target_ws.subprotocol)

    async def client_to_target():
        try:
            while True:
                msg = await client_ws.receive()
                if msg.get("text") is not None:
                    await target_ws.send(msg["text"])
                elif msg.get("bytes") is not None:
                    await target_ws.send(msg["bytes"])
                elif msg.get("type") == "websocket.disconnect":
                    break
        except WebSocketDisconnect:
            pass
        except Exception as e:
            print("client_to_target error:", e)

    async def target_to_client():
        try:
            async for msg in target_ws:
                if isinstance(msg, str):
                    await client_ws.send_text(msg)
                else:
                    await client_ws.send_bytes(msg)
        except Exception as e:
            print("target_to_client error:", e)

    try:
        done, pending = await asyncio.wait(
            [
                asyncio.create_task(client_to_target()),
                asyncio.create_task(target_to_client()),
            ],
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
    finally:
        await target_ws.close()
        try:
            await client_ws.close()
        except Exception:
            pass
