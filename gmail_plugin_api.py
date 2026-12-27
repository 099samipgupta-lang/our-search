import base64
import hashlib
from html.parser import HTMLParser
import json
import os
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

from cryptography.hazmat.primitives.ciphers.aead import AESGCM


AAD = b"our-search-plugin-gmail-v1"

GOOGLE_AUTHORIZE_URL = "https://accounts.google.com/o/oauth2/v2/auth"
GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"
GOOGLE_USERINFO_URL = "https://openidconnect.googleapis.com/v1/userinfo"

GMAIL_API_BASE = "https://gmail.googleapis.com/gmail/v1"

DEFAULT_REDIRECT_URI = (
    "https://my-platform-20.onrender.com/api/plugins/gmail/callback"
)

GMAIL_SCOPES = (
    "openid email profile "
    "https://www.googleapis.com/auth/gmail.readonly"
)


def _authenticate(handler):
    from creator_ai_api import _authenticate as authenticate
    return authenticate(handler.headers.get("Authorization", ""))


def _encryption_key():
    value = os.environ.get(
        "OUR_SEARCH_CREDENTIAL_ENCRYPTION_KEY", ""
    )
    try:
        key = bytes.fromhex(value)
    except ValueError:
        raise RuntimeError("encryption_not_configured")

    if len(key) != 32:
        raise RuntimeError("encryption_not_configured")

    return key


def _encrypt_token_bundle(token_bundle):
    nonce = secrets.token_bytes(12)
    plaintext = json.dumps(
        token_bundle, separators=(",", ":")
    ).encode("utf-8")

    encrypted = AESGCM(_encryption_key()).encrypt(
        nonce, plaintext, AAD
    )

    return base64.urlsafe_b64encode(
        nonce + encrypted
    ).decode("ascii")


def _decrypt_token_bundle(encrypted_value):
    raw = base64.urlsafe_b64decode(encrypted_value)

    if len(raw) < 29:
        raise ValueError("invalid_encrypted_token")

    nonce = raw[:12]
    ciphertext = raw[12:]

    plaintext = AESGCM(_encryption_key()).decrypt(
        nonce, ciphertext, AAD
    )

    bundle = json.loads(plaintext.decode("utf-8"))

    if not isinstance(bundle, dict):
        raise ValueError("invalid_token_bundle")

    return bundle


def _database_request(method, table, params=None, payload=None,
                      prefer=None):
    base = os.environ.get("SUPABASE_URL", "").rstrip("/")
    secret = os.environ.get("SUPABASE_SECRET_KEY", "")

    if not base or not secret:
        raise RuntimeError("database_not_configured")

    parsed = urlsplit(base)

    if parsed.scheme != "https" or not parsed.hostname:
        raise RuntimeError("database_not_configured")

    url = base + "/rest/v1/" + table

    if params:
        url += "?" + urlencode(params)

    headers = {
        "apikey": secret,
        "Authorization": "Bearer " + secret,
        "Accept": "application/json",
    }

    data = None

    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    if prefer:
        headers["Prefer"] = prefer

    request = Request(
        url, data=data, headers=headers, method=method
    )

    try:
        with urlopen(request, timeout=20) as response:
            raw = response.read(200000)

            if not raw:
                return None

            return json.loads(raw.decode("utf-8"))

    except HTTPError:
        raise RuntimeError("database_operation_failed")
    except (URLError, ValueError):
        raise RuntimeError("database_unavailable")


def _redirect(handler, destination):
    handler.send_response(302)
    handler.send_header("Location", destination)
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("Content-Length", "0")
    handler.end_headers()


def handle_connect(handler):
    try:
        user_id = _authenticate(handler)

        client_id = os.environ.get("GOOGLE_CLIENT_ID", "")
        redirect_uri = os.environ.get(
            "GOOGLE_REDIRECT_URI", DEFAULT_REDIRECT_URI
        )

        if not client_id:
            raise RuntimeError("google_not_configured")

        parsed = urlsplit(redirect_uri)

        if (
            parsed.scheme != "https"
            or parsed.hostname != "my-platform-20.onrender.com"
        ):
            raise RuntimeError("invalid_redirect_configuration")

        state = secrets.token_urlsafe(32)
        state_hash = hashlib.sha256(
            state.encode("utf-8")
        ).hexdigest()

        expires_at = (
            datetime.now(timezone.utc) + timedelta(minutes=10)
        ).isoformat()

        _database_request(
            "POST",
            "plugin_oauth_states",
            payload={
                "user_id": user_id,
                "provider": "gmail",
                "state_hash": state_hash,
                "expires_at": expires_at,
            },
            prefer="return=minimal",
        )

        authorization_url = GOOGLE_AUTHORIZE_URL + "?" + urlencode({
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "scope": GMAIL_SCOPES,
            "access_type": "offline",
            "prompt": "consent",
            "state": state,
        })

        handler.send_json(200, {
            "authorization_url": authorization_url
        })

    except PermissionError:
        handler.send_json(401, {"error": "sign_in_required"})
    except Exception:
        handler.send_json(500, {
            "error": "gmail_connection_start_failed"
        })


def handle_callback(handler, parsed):
    destination = "/plugins.html"

    try:
        from urllib.parse import parse_qs

        query = parse_qs(parsed.query)
        code = query.get("code", [""])[0]
        state = query.get("state", [""])[0]

        if (
            query.get("error")
            or not code
            or not state
            or len(state) > 200
        ):
            raise ValueError("authorization_failed")

        state_hash = hashlib.sha256(
            state.encode("utf-8")
        ).hexdigest()

        now = datetime.now(timezone.utc).isoformat()

        states = _database_request(
            "DELETE",
            "plugin_oauth_states",
            params={
                "provider": "eq.gmail",
                "state_hash": "eq." + state_hash,
                "expires_at": "gt." + now,
                "select": "user_id",
            },
            prefer="return=representation",
        )

        if not isinstance(states, list) or len(states) != 1:
            raise ValueError("invalid_or_expired_state")

        user_id = str(states[0].get("user_id", ""))

        if not user_id:
            raise ValueError("invalid_state_owner")

        client_id = os.environ.get("GOOGLE_CLIENT_ID", "")
        client_secret = os.environ.get("GOOGLE_CLIENT_SECRET", "")
        redirect_uri = os.environ.get(
            "GOOGLE_REDIRECT_URI", DEFAULT_REDIRECT_URI
        )

        if not client_id or not client_secret:
            raise RuntimeError("google_not_configured")

        token_request = Request(
            GOOGLE_TOKEN_URL,
            data=urlencode({
                "client_id": client_id,
                "client_secret": client_secret,
                "code": code,
                "grant_type": "authorization_code",
                "redirect_uri": redirect_uri,
            }).encode("utf-8"),
            headers={
                "Accept": "application/json",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            method="POST",
        )

        with urlopen(token_request, timeout=20) as response:
            token_data = json.loads(
                response.read(50000).decode("utf-8")
            )

        access_token = token_data.get("access_token")
        if not access_token:
            raise ValueError("google_token_exchange_failed")

        profile_request = Request(
            GOOGLE_USERINFO_URL,
            headers={
                "Authorization": "Bearer " + access_token,
                "Accept": "application/json",
            },
        )

        with urlopen(profile_request, timeout=20) as response:
            profile = json.loads(
                response.read(50000).decode("utf-8")
            )

        provider_id = str(profile.get("sub", ""))
        email = str(profile.get("email", "")).strip().lower()

        if (
            not provider_id
            or not email
            or profile.get("email_verified") is not True
        ):
            raise ValueError("google_profile_invalid")

        existing_rows = _database_request(
            "GET",
            "plugin_connections",
            params={
                "user_id": "eq." + user_id,
                "provider": "eq.gmail",
                "select": "encrypted_access_token",
                "limit": "1",
            },
        )

        existing_refresh_token = None

        if existing_rows:
            existing_encrypted = existing_rows[0].get(
                "encrypted_access_token"
            )
            if existing_encrypted:
                existing_bundle = _decrypt_token_bundle(
                    existing_encrypted
                )
                existing_refresh_token = existing_bundle.get(
                    "refresh_token"
                )

        refresh_token = (
            token_data.get("refresh_token")
            or existing_refresh_token
        )

        if not refresh_token:
            raise ValueError("google_refresh_token_missing")

        token_bundle = {
            "access_token": access_token,
            "refresh_token": refresh_token,
            "expires_at": (
                datetime.now(timezone.utc).timestamp()
                + int(token_data.get("expires_in", 3600))
            ),
        }

        encrypted_token = _encrypt_token_bundle(token_bundle)

        _database_request(
            "POST",
            "plugin_connections",
            params={"on_conflict": "user_id,provider"},
            payload={
                "user_id": user_id,
                "provider": "gmail",
                "provider_user_id": provider_id,
                "provider_username": email,
                "encrypted_access_token": encrypted_token,
                "scopes": token_data.get("scope", GMAIL_SCOPES),
                "updated_at": datetime.now(timezone.utc).isoformat(),
            },
            prefer="resolution=merge-duplicates,return=minimal",
        )

        destination += "?gmail=connected"

    except Exception:
        destination += "?gmail=error"

    _redirect(handler, destination)


def handle_status(handler):
    try:
        user_id = _authenticate(handler)

        rows = _database_request(
            "GET",
            "plugin_connections",
            params={
                "user_id": "eq." + user_id,
                "provider": "eq.gmail",
                "select": "provider,provider_username,connected_at,scopes",
                "limit": "1",
            },
        )

        connection = rows[0] if rows else None

        handler.send_json(200, {
            "connected": bool(connection),
            "connection": connection,
        })

    except PermissionError:
        handler.send_json(401, {"error": "sign_in_required"})
    except Exception:
        handler.send_json(500, {
            "error": "gmail_status_unavailable"
        })


def handle_disconnect(handler):
    try:
        user_id = _authenticate(handler)

        _database_request(
            "DELETE",
            "plugin_connections",
            params={
                "user_id": "eq." + user_id,
                "provider": "eq.gmail",
            },
            prefer="return=minimal",
        )

        handler.send_json(200, {"disconnected": True})

    except PermissionError:
        handler.send_json(401, {"error": "sign_in_required"})
    except Exception:
        handler.send_json(500, {
            "error": "gmail_disconnect_failed"
        })


def _refresh_access_token(user_id, connection, token_bundle):
    refresh_token = token_bundle.get("refresh_token")

    if not refresh_token:
        raise RuntimeError("gmail_reconnection_required")

    client_id = os.environ.get("GOOGLE_CLIENT_ID", "")
    client_secret = os.environ.get("GOOGLE_CLIENT_SECRET", "")

    if not client_id or not client_secret:
        raise RuntimeError("google_not_configured")

    request = Request(
        GOOGLE_TOKEN_URL,
        data=urlencode({
            "client_id": client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token,
            "grant_type": "refresh_token",
        }).encode("utf-8"),
        headers={
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        method="POST",
    )

    try:
        with urlopen(request, timeout=20) as response:
            refreshed = json.loads(
                response.read(50000).decode("utf-8")
            )
    except HTTPError as error:
        error.read(1024)
        if error.code in (400, 401):
            raise RuntimeError("gmail_reconnection_required")
        raise RuntimeError("google_token_refresh_failed")
    except (URLError, ValueError):
        raise RuntimeError("google_token_refresh_unavailable")

    access_token = refreshed.get("access_token")

    if not access_token:
        raise RuntimeError("google_token_refresh_failed")

    updated_bundle = {
        "access_token": access_token,
        "refresh_token": (
            refreshed.get("refresh_token") or refresh_token
        ),
        "expires_at": (
            datetime.now(timezone.utc).timestamp()
            + int(refreshed.get("expires_in", 3600))
        ),
    }

    encrypted_token = _encrypt_token_bundle(updated_bundle)

    _database_request(
        "PATCH",
        "plugin_connections",
        params={
            "user_id": "eq." + user_id,
            "provider": "eq.gmail",
        },
        payload={
            "encrypted_access_token": encrypted_token,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        },
        prefer="return=minimal",
    )

    return access_token


def _get_valid_access_token(user_id):
    connections = _database_request(
        "GET",
        "plugin_connections",
        params={
            "user_id": "eq." + user_id,
            "provider": "eq.gmail",
            "select": "encrypted_access_token",
            "limit": "1",
        },
    )

    if not connections:
        raise RuntimeError("gmail_not_connected")

    encrypted_token = connections[0].get(
        "encrypted_access_token", ""
    )

    if not encrypted_token:
        raise RuntimeError("gmail_connection_invalid")

    token_bundle = _decrypt_token_bundle(encrypted_token)

    access_token = token_bundle.get("access_token")
    expires_at = float(token_bundle.get("expires_at", 0))

    if not access_token:
        raise RuntimeError("gmail_connection_invalid")

    if expires_at <= datetime.now(timezone.utc).timestamp() + 60:
        return _refresh_access_token(
            user_id, connections[0], token_bundle
        )

    return access_token


def _gmail_api_request(url, access_token):
    request = Request(
        url,
        headers={
            "Authorization": "Bearer " + access_token,
            "Accept": "application/json",
        },
    )

    try:
        with urlopen(request, timeout=20) as response:
            raw = response.read(500000)
            return json.loads(raw.decode("utf-8"))

    except HTTPError as error:
        error.read(1024)

        if error.code == 401:
            raise RuntimeError("gmail_authorization_expired")

        if error.code == 403:
            raise RuntimeError("gmail_permission_or_quota_error")

        if error.code == 404:
            raise RuntimeError("gmail_message_not_found")

        raise RuntimeError("gmail_api_request_failed")

    except (URLError, ValueError):
        raise RuntimeError("gmail_api_unavailable")


def _gmail_api_url(path, params=None):
    from urllib.parse import quote

    url = GMAIL_API_BASE + path

    if params:
        url += "?" + urlencode(params)

    return url


def _gmail_connection_error(handler, error_code):
    if error_code == "gmail_not_connected":
        handler.send_json(404, {"error": error_code})
    elif error_code == "gmail_reconnection_required":
        handler.send_json(401, {"error": error_code})
    elif error_code == "gmail_authorization_expired":
        handler.send_json(401, {"error": error_code})
    else:
        handler.send_json(500, {"error": "gmail_request_failed"})


def handle_list_messages(handler):
    try:
        from urllib.parse import parse_qs, quote

        user_id = _authenticate(handler)
        query_params = parse_qs(urlsplit(handler.path).query)

        search_query = query_params.get("q", [""])[0].strip()
        page_token = query_params.get("pageToken", [""])[0].strip()

        if len(search_query) > 500 or len(page_token) > 2000:
            handler.send_json(400, {"error": "invalid_search_parameters"})
            return

        try:
            max_results = int(query_params.get("maxResults", ["25"])[0])
        except ValueError:
            max_results = 25

        max_results = max(1, min(max_results, 25))

        if not search_query:
            search_query = "in:inbox"

        access_token = _get_valid_access_token(user_id)

        messages_url = _gmail_api_url(
            "/users/me/messages",
            {
                "q": search_query,
                "maxResults": max_results,
                **({"pageToken": page_token} if page_token else {}),
            },
        )

        result = _gmail_api_request(messages_url, access_token)

        message_refs = result.get("messages", [])
        safe_messages = []

        for message in message_refs[:25]:
            message_id = message.get("id")

            if not message_id:
                continue

            metadata_url = _gmail_api_url(
                "/users/me/messages/" + quote(message_id, safe=""),
                {
                    "format": "metadata",
                    "metadataHeaders": ["Subject", "From", "To", "Date"],
                },
            )

            details = _gmail_api_request(
                metadata_url, access_token
            )

            headers = {
                item.get("name", "").lower(): item.get("value", "")
                for item in details.get("payload", {}).get("headers", [])
                if isinstance(item, dict)
            }

            safe_messages.append({
                "id": message_id,
                "thread_id": details.get("threadId"),
                "subject": headers.get("subject", "(No subject)"),
                "from": headers.get("from", ""),
                "to": headers.get("to", ""),
                "date": headers.get("date", ""),
                "snippet": details.get("snippet", ""),
                "unread": "UNREAD" in details.get("labelIds", []),
                "labels": details.get("labelIds", []),
            })

        handler.send_json(200, {
            "provider": "gmail",
            "query": search_query,
            "count": len(safe_messages),
            "messages": safe_messages,
            "nextPageToken": result.get("nextPageToken"),
            "resultSizeEstimate": result.get("resultSizeEstimate", 0),
        })

    except PermissionError:
        handler.send_json(401, {"error": "sign_in_required"})
    except Exception as error:
        _gmail_connection_error(handler, str(error))




def _decode_gmail_body(encoded):
    if not encoded:
        return ""

    try:
        raw = base64.urlsafe_b64decode(
            encoded + "=" * (-len(encoded) % 4)
        )
        return raw.decode("utf-8", errors="replace")
    except Exception:
        return ""


class _GmailHTMLTextParser(HTMLParser):
    BLOCK_TAGS = {
        "address", "article", "blockquote", "div", "footer",
        "h1", "h2", "h3", "h4", "h5", "h6", "header",
        "li", "ol", "p", "section", "table", "tr", "ul"
    }

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.text_parts = []
        self.skip_depth = 0

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style"):
            self.skip_depth += 1
        elif not self.skip_depth and (
            tag == "br" or tag in self.BLOCK_TAGS
        ):
            self.text_parts.append("\n")

    def handle_endtag(self, tag):
        if tag in ("script", "style") and self.skip_depth:
            self.skip_depth -= 1
        elif not self.skip_depth and tag in self.BLOCK_TAGS:
            self.text_parts.append("\n")

    def handle_data(self, data):
        if not self.skip_depth:
            self.text_parts.append(data)

    def get_text(self):
        import re

        text = "".join(self.text_parts)
        lines = [line.strip() for line in text.splitlines()]
        return re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip()


def _gmail_html_to_text(html):
    parser = _GmailHTMLTextParser()
    parser.feed(html)
    parser.close()
    return parser.get_text()


def _extract_gmail_content(payload):
    plain_parts = []
    html_parts = []
    attachments = []

    def walk(part):
        if not isinstance(part, dict):
            return

        mime_type = part.get("mimeType", "")
        body = part.get("body", {})
        if not isinstance(body, dict):
            body = {}

        filename = part.get("filename", "")

        if filename:
            attachments.append({
                "filename": filename[:255],
                "mime_type": mime_type[:150],
                "size": body.get("size", 0),
                "attachment_id": body.get("attachmentId"),
            })

        encoded = body.get("data", "")

        if encoded and mime_type == "text/plain":
            plain_parts.append(_decode_gmail_body(encoded))
        elif encoded and mime_type == "text/html":
            html_parts.append(_decode_gmail_body(encoded))

        children = part.get("parts", [])
        if isinstance(children, list):
            for child in children:
                walk(child)

    walk(payload)

    if plain_parts:
        body_text = "\\n\\n".join(plain_parts)
    elif html_parts:
        body_text = "\\n\\n".join(
            _gmail_html_to_text(part) for part in html_parts
        )
    else:
        body_text = ""

    return body_text, attachments


def handle_read_message(handler):
    try:
        from urllib.parse import parse_qs, quote

        user_id = _authenticate(handler)
        query = parse_qs(urlsplit(handler.path).query)

        message_id = query.get("id", [""])[0].strip()

        if (
            not message_id
            or len(message_id) > 200
            or not all(
                char.isalnum() or char in "-_" 
                for char in message_id
            )
        ):
            handler.send_json(400, {"error": "invalid_message_id"})
            return

        access_token = _get_valid_access_token(user_id)

        message_url = _gmail_api_url(
            "/users/me/messages/" + quote(message_id, safe=""),
            {"format": "full"},
        )

        message = _gmail_api_request(
            message_url, access_token
        )

        payload = message.get("payload", {})

        headers = {
            item.get("name", "").lower(): item.get("value", "")
            for item in payload.get("headers", [])
            if isinstance(item, dict)
        }

        body, attachments = _extract_gmail_content(payload)

        handler.send_json(200, {
            "provider": "gmail",
            "id": message.get("id"),
            "thread_id": message.get("threadId"),
            "subject": headers.get("subject", "(No subject)"),
            "from": headers.get("from", ""),
            "to": headers.get("to", ""),
            "cc": headers.get("cc", ""),
            "date": headers.get("date", ""),
            "snippet": message.get("snippet", ""),
            "body_text": body[:500000],
            "attachments": attachments[:50],
            "labels": message.get("labelIds", []),
            "unread": "UNREAD" in message.get("labelIds", []),
        })

    except PermissionError:
        handler.send_json(401, {"error": "sign_in_required"})
    except Exception as error:
        _gmail_connection_error(handler, str(error))
