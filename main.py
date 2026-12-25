import httpx
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse

app = FastAPI()

# Целевой адрес Google AI API
TARGET_URL = "https://generativelanguage.googleapis.com"


@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"])
async def proxy(request: Request, path: str):
    url = f"{TARGET_URL}/{path}"

    # Пробрасываем заголовки, исключая hop-by-hop заголовки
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

    # Исключаем заголовки, которые может обработать httpx или которые не следует пробрасывать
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
            # Используем aiter_bytes() для автоматической распаковки gzip/deflate и т.д.
            # aiter_raw() вернёт сжатые байты, что приведёт к поломке SSE-потока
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
