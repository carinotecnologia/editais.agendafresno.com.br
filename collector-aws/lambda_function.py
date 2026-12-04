import json
import os
import ssl
import urllib.error
import urllib.request

DEFAULT_TARGET_URL = (
    "https://5rm.eb.mil.br/index.php/processos-seletivos/"
    "processos-seletivos-para-ott-e-stt/processos-seletivos-para-ott-2024/"
    "selecao-de-oficiais-tecnicos-temporarios-de-diversas-areas-2026?layout=edit"
)
DEFAULT_SYNC_URL = "https://editais.agendafresno.com.br/api/v1/sync"


def _unverified_ssl_ctx() -> ssl.SSLContext:
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


def fetch_portal_html(target_url: str) -> bytes:
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/130.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
        "Cache-Control": "no-cache",
    }
    req = urllib.request.Request(target_url, headers=headers, method="GET")
    with urllib.request.urlopen(req, timeout=25, context=_unverified_ssl_ctx()) as resp:
        return resp.read()


def post_sync(sync_url: str, sync_token: str, html_bytes: bytes, source: str) -> dict:
    headers = {
        "Content-Type": "text/html; charset=utf-8",
        "X-Sync-Token": sync_token,
        "X-Sync-Source": source,
    }
    req = urllib.request.Request(sync_url, data=html_bytes, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=25) as resp:
        body = resp.read().decode("utf-8", errors="replace")
        return {"http_status": resp.status, "body": json.loads(body)}


def lambda_handler(event, context):
    target_url = os.environ.get("TARGET_URL", DEFAULT_TARGET_URL)
    sync_url = os.environ.get("SYNC_URL", DEFAULT_SYNC_URL)
    sync_token = os.environ.get("SYNC_TOKEN", "")
    source = os.environ.get("SYNC_SOURCE", "AWS Lambda sa-east-1 (Sao Paulo)")

    if not sync_token:
        raise RuntimeError("SYNC_TOKEN não configurado nas variáveis de ambiente da Lambda")

    try:
        html_bytes = fetch_portal_html(target_url)
    except Exception as exc:
        return {
            "statusCode": 502,
            "ok": False,
            "stage": "fetch_portal",
            "error": f"{type(exc).__name__}: {exc}",
        }

    html_text = html_bytes.decode("utf-8", errors="replace")
    if "Requisição Rejeitada" in html_text:
        return {
            "statusCode": 403,
            "ok": False,
            "stage": "waf_blocked",
            "html_size": len(html_bytes),
            "error": "Requisição rejeitada pelo WAF do portal 5rm.eb.mil.br",
        }

    if "ACOMPANHAMENTO DO PROCESSO SELETIVO" not in html_text:
        return {
            "statusCode": 422,
            "ok": False,
            "stage": "unexpected_html",
            "html_size": len(html_bytes),
            "preview": html_text[:300],
        }

    try:
        sync_resp = post_sync(sync_url, sync_token, html_bytes, source)
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")
        return {
            "statusCode": exc.code,
            "ok": False,
            "stage": "post_sync",
            "error": err_body,
        }

    return {
        "statusCode": 200,
        "ok": True,
        "html_size": len(html_bytes),
        "sync": sync_resp,
    }
