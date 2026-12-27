import base64
import hashlib
import json
import os
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

from cryptography.hazmat.primitives.ciphers.aead import AESGCM


AAD = b"our-search-plugin-github-v1"

GITHUB_AUTHORIZE_URL = "https://github.com/login/oauth/authorize"
GITHUB_TOKEN_URL = "https://github.com/login/oauth/access_token"
GITHUB_USER_URL = "https://api.github.com/user"

DEFAULT_REDIRECT_URI = (
    "https://my-platform-20.onrender.com/api/plugins/github/callback"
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


def _encrypt_token(token):
    nonce = secrets.token_bytes(12)
    encrypted = AESGCM(_encryption_key()).encrypt(
        nonce, token.encode("utf-8"), AAD
    )
    return base64.urlsafe_b64encode(
        nonce + encrypted
    ).decode("ascii")


def _database_request(method, table, params=None, payload=None,
                      prefer=None):
    from urllib.parse import urlencode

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
    except HTTPError as error:
        error.read(1024)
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

        client_id = os.environ.get("GITHUB_CLIENT_ID", "")
        redirect_uri = os.environ.get(
            "GITHUB_REDIRECT_URI", DEFAULT_REDIRECT_URI
        )

        if not client_id:
            raise RuntimeError("github_not_configured")

        parsed = urlsplit(redirect_uri)
        if parsed.scheme != "https" or parsed.hostname != "my-platform-20.onrender.com":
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
                "provider": "github",
                "state_hash": state_hash,
                "expires_at": expires_at,
            },
            prefer="return=minimal",
        )

        authorization_url = GITHUB_AUTHORIZE_URL + "?" + urlencode({
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "scope": "read:user user:email",
            "state": state,
        })

        handler.send_json(200, {
            "authorization_url": authorization_url
        })

    except PermissionError:
        handler.send_json(401, {"error": "sign_in_required"})
    except Exception:
        handler.send_json(500, {"error": "github_connection_start_failed"})


def handle_callback(handler, parsed):
    destination = "/plugins.html"

    try:
        from urllib.parse import parse_qs

        query = parse_qs(parsed.query)
        code = query.get("code", [""])[0]
        state = query.get("state", [""])[0]

        if query.get("error") or not code or not state or len(state) > 200:
            raise ValueError("authorization_failed")

        state_hash = hashlib.sha256(
            state.encode("utf-8")
        ).hexdigest()

        now = datetime.now(timezone.utc).isoformat()

        # Atomic one-time consumption: only one callback can claim it.
        states = _database_request(
            "DELETE",
            "plugin_oauth_states",
            params={
                "provider": "eq.github",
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

        client_id = os.environ.get("GITHUB_CLIENT_ID", "")
        client_secret = os.environ.get("GITHUB_CLIENT_SECRET", "")
        redirect_uri = os.environ.get(
            "GITHUB_REDIRECT_URI", DEFAULT_REDIRECT_URI
        )

        if not client_id or not client_secret:
            raise RuntimeError("github_not_configured")

        token_request = Request(
            GITHUB_TOKEN_URL,
            data=urlencode({
                "client_id": client_id,
                "client_secret": client_secret,
                "code": code,
                "redirect_uri": redirect_uri,
            }).encode("utf-8"),
            headers={
                "Accept": "application/json",
                "Content-Type": "application/x-www-form-urlencoded",
                "User-Agent": "OUR-SEARCH",
            },
            method="POST",
        )

        with urlopen(token_request, timeout=20) as response:
            token_data = json.loads(
                response.read(50000).decode("utf-8")
            )

        access_token = token_data.get("access_token")
        if not access_token:
            raise ValueError("github_token_exchange_failed")

        profile_request = Request(
            GITHUB_USER_URL,
            headers={
                "Authorization": "Bearer " + access_token,
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": "OUR-SEARCH",
            },
        )

        with urlopen(profile_request, timeout=20) as response:
            profile = json.loads(
                response.read(50000).decode("utf-8")
            )

        provider_id = str(profile.get("id", ""))
        username = str(profile.get("login", ""))

        if not provider_id or not username:
            raise ValueError("github_profile_invalid")

        encrypted_token = _encrypt_token(access_token)

        _database_request(
            "POST",
            "plugin_connections",
            params={"on_conflict": "user_id,provider"},
            payload={
                "user_id": user_id,
                "provider": "github",
                "provider_user_id": provider_id,
                "provider_username": username,
                "encrypted_access_token": encrypted_token,
                "scopes": token_data.get("scope", ""),
                "updated_at": datetime.now(timezone.utc).isoformat(),
            },
            prefer="resolution=merge-duplicates,return=minimal",
        )

        destination += "?github=connected"

    except Exception:
        destination += "?github=error"

    _redirect(handler, destination)


def handle_status(handler):
    try:
        user_id = _authenticate(handler)

        rows = _database_request(
            "GET",
            "plugin_connections",
            params={
                "user_id": "eq." + user_id,
                "provider": "eq.github",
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
        handler.send_json(500, {"error": "plugin_status_unavailable"})


def handle_disconnect(handler):
    try:
        user_id = _authenticate(handler)

        _database_request(
            "DELETE",
            "plugin_connections",
            params={
                "user_id": "eq." + user_id,
                "provider": "eq.github",
            },
            prefer="return=minimal",
        )

        handler.send_json(200, {"disconnected": True})

    except PermissionError:
        handler.send_json(401, {"error": "sign_in_required"})
    except Exception:
        handler.send_json(500, {"error": "plugin_disconnect_failed"})


def _decrypt_token(encrypted_value):
    raw = base64.urlsafe_b64decode(encrypted_value)
    if len(raw) < 29:
        raise ValueError("invalid_encrypted_token")

    nonce = raw[:12]
    ciphertext = raw[12:]

    return AESGCM(_encryption_key()).decrypt(
        nonce, ciphertext, AAD
    ).decode("utf-8")


def _github_api_get(url, access_token):
    request = Request(
        url,
        headers={
            "Authorization": "Bearer " + access_token,
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "OUR-SEARCH",
        },
    )

    try:
        with urlopen(request, timeout=20) as response:
            return json.loads(
                response.read(500000).decode("utf-8")
            )
    except HTTPError as error:
        if error.code == 401:
            raise RuntimeError("github_authorization_expired")
        if error.code == 403:
            raise RuntimeError("github_rate_limit_or_permission_error")
        raise RuntimeError("github_api_request_failed")
    except (URLError, ValueError):
        raise RuntimeError("github_api_unavailable")


def handle_list_repositories(handler):
    try:
        user_id = _authenticate(handler)

        connections = _database_request(
            "GET",
            "plugin_connections",
            params={
                "user_id": "eq." + user_id,
                "provider": "eq.github",
                "select": "provider_username,encrypted_access_token",
                "limit": "1",
            },
        )

        if not connections:
            handler.send_json(404, {
                "error": "github_not_connected"
            })
            return

        connection = connections[0]
        username = connection.get("provider_username", "")
        encrypted_token = connection.get("encrypted_access_token", "")

        if not username or not encrypted_token:
            raise RuntimeError("github_connection_invalid")

        access_token = _decrypt_token(encrypted_token)

        # Public repositories owned by this GitHub account only.
        from urllib.parse import quote

        url = (
            "https://api.github.com/users/"
            + quote(username, safe="")
            + "/repos?type=owner&sort=updated&per_page=50"
        )

        repositories = _github_api_get(url, access_token)

        if not isinstance(repositories, list):
            raise RuntimeError("github_invalid_repository_response")

        safe_repositories = []

        for repo in repositories[:50]:
            safe_repositories.append({
                "id": repo.get("id"),
                "name": repo.get("name"),
                "full_name": repo.get("full_name"),
                "description": repo.get("description"),
                "html_url": repo.get("html_url"),
                "language": repo.get("language"),
                "default_branch": repo.get("default_branch"),
                "updated_at": repo.get("updated_at"),
                "stargazers_count": repo.get("stargazers_count"),
                "forks_count": repo.get("forks_count"),
                "visibility": "public",
            })

        handler.send_json(200, {
            "provider": "github",
            "username": username,
            "visibility": "public",
            "count": len(safe_repositories),
            "repositories": safe_repositories,
        })

    except PermissionError:
        handler.send_json(401, {"error": "sign_in_required"})
    except Exception:
        handler.send_json(500, {
            "error": "github_repository_discovery_failed"
        })


def handle_repository_details(handler):
    try:
        from urllib.parse import parse_qs, quote
        import re

        user_id = _authenticate(handler)

        query = parse_qs(urlsplit(handler.path).query)
        repo_name = query.get("name", [""])[0].strip()

        if not repo_name or len(repo_name) > 100:
            handler.send_json(400, {"error": "invalid_repository_name"})
            return

        if not re.fullmatch(r"[A-Za-z0-9._-]+", repo_name):
            handler.send_json(400, {"error": "invalid_repository_name"})
            return

        connections = _database_request(
            "GET",
            "plugin_connections",
            params={
                "user_id": "eq." + user_id,
                "provider": "eq.github",
                "select": "provider_username,encrypted_access_token",
                "limit": "1",
            },
        )

        if not connections:
            handler.send_json(404, {"error": "github_not_connected"})
            return

        connection = connections[0]
        username = connection.get("provider_username", "")
        encrypted_token = connection.get("encrypted_access_token", "")

        if not username or not encrypted_token:
            raise RuntimeError("github_connection_invalid")

        access_token = _decrypt_token(encrypted_token)

        url = (
            "https://api.github.com/repos/"
            + quote(username, safe="")
            + "/"
            + quote(repo_name, safe="")
        )

        repo = _github_api_get(url, access_token)

        if not isinstance(repo, dict):
            raise RuntimeError("github_invalid_repository_response")

        if (
            repo.get("owner", {}).get("login", "").lower() != username.lower()
            or repo.get("private") is not False
            or repo.get("visibility") != "public"
        ):
            handler.send_json(403, {"error": "repository_not_available"})
            return

        safe_details = {
            "id": repo.get("id"),
            "name": repo.get("name"),
            "full_name": repo.get("full_name"),
            "description": repo.get("description"),
            "html_url": repo.get("html_url"),
            "language": repo.get("language"),
            "default_branch": repo.get("default_branch"),
            "visibility": "public",
            "created_at": repo.get("created_at"),
            "updated_at": repo.get("updated_at"),
            "pushed_at": repo.get("pushed_at"),
            "stargazers_count": repo.get("stargazers_count"),
            "watchers_count": repo.get("watchers_count"),
            "forks_count": repo.get("forks_count"),
            "open_issues_count": repo.get("open_issues_count"),
            "topics": repo.get("topics", []),
            "license": (repo.get("license") or {}).get("name"),
        }

        handler.send_json(200, {
            "provider": "github",
            "repository": safe_details,
        })

    except PermissionError:
        handler.send_json(401, {"error": "sign_in_required"})
    except Exception:
        handler.send_json(500, {
            "error": "github_repository_details_failed"
        })


def handle_repository_contents(handler):
    try:
        from urllib.parse import parse_qs, quote

        user_id = _authenticate(handler)
        query = parse_qs(urlsplit(handler.path).query)

        repo_name = query.get("name", [""])[0].strip()
        folder_path = query.get("path", [""])[0].strip("/")

        if (
            not repo_name
            or len(repo_name) > 100
            or not all(c.isalnum() or c in "._-" for c in repo_name)
        ):
            handler.send_json(400, {"error": "invalid_repository_name"})
            return

        if len(folder_path) > 1000 or any(
            part in (".", "..") for part in folder_path.split("/")
        ):
            handler.send_json(400, {"error": "invalid_repository_path"})
            return

        connections = _database_request(
            "GET",
            "plugin_connections",
            params={
                "user_id": "eq." + user_id,
                "provider": "eq.github",
                "select": "provider_username,encrypted_access_token",
                "limit": "1",
            },
        )

        if not connections:
            handler.send_json(404, {"error": "github_not_connected"})
            return

        connection = connections[0]
        username = connection.get("provider_username", "")
        encrypted_token = connection.get("encrypted_access_token", "")

        if not username or not encrypted_token:
            raise RuntimeError("github_connection_invalid")

        access_token = _decrypt_token(encrypted_token)

        base_url = (
            "https://api.github.com/repos/"
            + quote(username, safe="")
            + "/"
            + quote(repo_name, safe="")
        )

        repo = _github_api_get(base_url, access_token)

        if (
            not isinstance(repo, dict)
            or repo.get("owner", {}).get("login", "").lower() != username.lower()
            or repo.get("private") is not False
            or repo.get("visibility") != "public"
        ):
            handler.send_json(403, {"error": "repository_not_available"})
            return

        contents_url = base_url + "/contents"

        if folder_path:
            contents_url += "/" + "/".join(
                quote(part, safe="") for part in folder_path.split("/")
            )

        contents_url += "?ref=" + quote(
            repo.get("default_branch") or "main", safe=""
        )

        items = _github_api_get(contents_url, access_token)

        if not isinstance(items, list):
            handler.send_json(400, {"error": "folder_not_found_or_not_directory"})
            return

        safe_items = []

        for item in items[:100]:
            if not isinstance(item, dict):
                continue

            safe_items.append({
                "name": item.get("name"),
                "path": item.get("path"),
                "type": item.get("type"),
                "size": item.get("size"),
                "html_url": item.get("html_url"),
            })

        handler.send_json(200, {
            "provider": "github",
            "repository": repo.get("full_name"),
            "path": folder_path,
            "default_branch": repo.get("default_branch"),
            "count": len(safe_items),
            "items": safe_items,
        })

    except PermissionError:
        handler.send_json(401, {"error": "sign_in_required"})
    except Exception:
        handler.send_json(500, {
            "error": "github_repository_contents_failed"
        })


def handle_repository_file(handler):
    try:
        from urllib.parse import parse_qs, quote

        user_id = _authenticate(handler)
        query = parse_qs(urlsplit(handler.path).query)

        repo_name = query.get("name", [""])[0].strip()
        file_path = query.get("path", [""])[0].strip("/")

        if (
            not repo_name
            or len(repo_name) > 100
            or not all(c.isalnum() or c in "._-" for c in repo_name)
        ):
            handler.send_json(400, {"error": "invalid_repository_name"})
            return

        if (
            not file_path
            or len(file_path) > 1000
            or any(part in ("", ".", "..") for part in file_path.split("/"))
        ):
            handler.send_json(400, {"error": "invalid_file_path"})
            return

        connections = _database_request(
            "GET",
            "plugin_connections",
            params={
                "user_id": "eq." + user_id,
                "provider": "eq.github",
                "select": "provider_username,encrypted_access_token",
                "limit": "1",
            },
        )

        if not connections:
            handler.send_json(404, {"error": "github_not_connected"})
            return

        connection = connections[0]
        username = connection.get("provider_username", "")
        encrypted_token = connection.get("encrypted_access_token", "")

        if not username or not encrypted_token:
            raise RuntimeError("github_connection_invalid")

        access_token = _decrypt_token(encrypted_token)

        base_url = (
            "https://api.github.com/repos/"
            + quote(username, safe="")
            + "/"
            + quote(repo_name, safe="")
        )

        repo = _github_api_get(base_url, access_token)

        if (
            not isinstance(repo, dict)
            or repo.get("owner", {}).get("login", "").lower() != username.lower()
            or repo.get("private") is not False
            or repo.get("visibility") != "public"
        ):
            handler.send_json(403, {"error": "repository_not_available"})
            return

        encoded_path = "/".join(
            quote(part, safe="") for part in file_path.split("/")
        )

        file_url = (
            base_url
            + "/contents/"
            + encoded_path
            + "?ref="
            + quote(repo.get("default_branch") or "main", safe="")
        )

        file_data = _github_api_get(file_url, access_token)

        if not isinstance(file_data, dict) or file_data.get("type") != "file":
            handler.send_json(400, {"error": "not_a_file"})
            return

        file_size = file_data.get("size", 0)

        if not isinstance(file_size, int) or file_size > 1_000_000:
            handler.send_json(413, {"error": "file_too_large"})
            return

        if file_data.get("encoding") != "base64":
            handler.send_json(415, {"error": "unsupported_file_encoding"})
            return

        encoded_content = file_data.get("content", "")
        raw_content = base64.b64decode(
            encoded_content,
            validate=True
        )

        if len(raw_content) > 1_000_000:
            handler.send_json(413, {"error": "file_too_large"})
            return

        content = raw_content.decode("utf-8")

        handler.send_json(200, {
            "provider": "github",
            "repository": repo.get("full_name"),
            "name": file_data.get("name"),
            "path": file_data.get("path"),
            "size": len(raw_content),
            "encoding": "utf-8",
            "content": content,
            "html_url": file_data.get("html_url"),
        })

    except PermissionError:
        handler.send_json(401, {"error": "sign_in_required"})
    except UnicodeDecodeError:
        handler.send_json(415, {"error": "binary_or_non_utf8_file"})
    except Exception:
        handler.send_json(500, {
            "error": "github_repository_file_failed"
        })
